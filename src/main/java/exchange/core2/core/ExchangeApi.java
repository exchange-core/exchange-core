/*
 * Copyright 2019 Maksim Zheravin
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package exchange.core2.core;

import com.lmax.disruptor.RingBuffer;
import exchange.core2.core.common.BalanceAdjustmentType;
import exchange.core2.core.common.L2MarketData;
import exchange.core2.core.common.OrderAction;
import exchange.core2.core.common.OrderType;
import exchange.core2.core.common.api.*;
import exchange.core2.core.common.api.binary.BinaryDataCommand;
import exchange.core2.core.common.api.reports.ApiReportQuery;
import exchange.core2.core.common.api.reports.ReportQuery;
import exchange.core2.core.common.api.reports.ReportResult;
import exchange.core2.core.common.cmd.CommandResultCode;
import exchange.core2.core.common.cmd.OrderCommand;
import exchange.core2.core.common.cmd.OrderCommandType;
import exchange.core2.core.orderbook.OrderBookEventsHelper;
import exchange.core2.core.pipeline.DisruptorCommandPublisher;
import exchange.core2.core.pipeline.ICommandPublisher;
import exchange.core2.core.pipeline.OrderCommandFrame;
import exchange.core2.core.processors.BinaryCommandsProcessor;
import exchange.core2.core.utils.SerializationUtils;
import net.jpountz.lz4.LZ4Compressor;
import net.openhft.chronicle.bytes.WriteBytesMarshallable;
import net.openhft.chronicle.wire.Wire;
import org.agrona.collections.LongLongConsumer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.LongConsumer;
import java.util.function.LongSupplier;
import java.util.stream.Stream;

public final class ExchangeApi {

    private static final Logger log = LoggerFactory.getLogger(ExchangeApi.class);

    private final ICommandPublisher publisher;
    private final LZ4Compressor lz4Compressor;
    private final AtomicLong localNextSnapshotId = new AtomicLong(1);
    private LongSupplier snapshotIdGenerator = this::nextLocalSnapshotId;
    private LongConsumer snapshotIdObserver = this::observeLocalSnapshotId;

    // promises cache (TODO can be changed to queue)
    private final ConcurrentHashMap<Long, PromiseEntry> promises = new ConcurrentHashMap<>();
    // Invariant: incremented before put, decremented only after a successful remove/replace.
    private final AtomicInteger pendingPromises = new AtomicInteger();
    private volatile Throwable pipelineFailure;

    // a binary frame carries six longs in orderIdLo, price, reserveBidPrice, size, uidHi, uidLo
    public static final int LONGS_PER_MESSAGE = 6;

    private static final class PromiseEntry {
        final Consumer<OrderCommand> consumer;
        final CompletableFuture<?> future;

        PromiseEntry(final Consumer<OrderCommand> consumer, final CompletableFuture<?> future) {
            this.consumer = consumer;
            this.future = future;
        }
    }

    public ExchangeApi(final RingBuffer<OrderCommand> ringBuffer, final LZ4Compressor lz4Compressor) {
        this(new DisruptorCommandPublisher(ringBuffer, false), lz4Compressor);
    }

    public ExchangeApi(final ICommandPublisher publisher, final LZ4Compressor lz4Compressor) {
        this.publisher = Objects.requireNonNull(publisher, "publisher");
        this.lz4Compressor = Objects.requireNonNull(lz4Compressor, "lz4Compressor");
    }

    void configureSnapshotIdGenerator(final LongSupplier generator, final LongConsumer observer) {
        this.snapshotIdGenerator = Objects.requireNonNull(generator, "generator");
        this.snapshotIdObserver = Objects.requireNonNull(observer, "observer");
    }

    private long nextLocalSnapshotId() {
        return localNextSnapshotId.getAndIncrement();
    }

    private void observeLocalSnapshotId(final long snapshotId) {
        if (snapshotId > 0) {
            localNextSnapshotId.updateAndGet(current -> Math.max(current, snapshotId + 1));
        }
    }

    public void processResult(final long seq, final OrderCommand cmd) {
        if (pendingPromises.get() == 0) {
            return;
        }
        final PromiseEntry entry = promises.remove(seq);
        if (entry != null) {
            pendingPromises.decrementAndGet();
            try {
                entry.consumer.accept(cmd);
            } catch (final Throwable ex) {
                if (entry.future == null) {
                    throw ex;
                }
                entry.future.completeExceptionally(ex);
                if (ex instanceof VirtualMachineError) {
                    throw ex;
                }
            }
        }
    }

    /**
     * Completes all currently pending {@link CompletableFuture} promises exceptionally after a fatal pipeline error.
     *
     * @param error fatal pipeline error
     */
    public void failPendingPromises(final Throwable error) {
        final Throwable cause = Objects.requireNonNull(error, "error");
        if (pipelineFailure == null) {
            pipelineFailure = cause;
        }
        final Throwable failure = pipelineFailure;
        for (final Map.Entry<Long, PromiseEntry> mapEntry : promises.entrySet()) {
            final PromiseEntry entry = mapEntry.getValue();
            if (promises.remove(mapEntry.getKey(), entry)) {
                pendingPromises.decrementAndGet();
                if (entry.future != null) {
                    entry.future.completeExceptionally(failure);
                }
            }
        }
    }

    private void registerPromise(final long seq, final Consumer<OrderCommand> consumer, final CompletableFuture<?> future) {
        final PromiseEntry entry = new PromiseEntry(consumer, future);
        pendingPromises.incrementAndGet();
        if (promises.put(seq, entry) != null) {
            pendingPromises.decrementAndGet();
        }
        final Throwable failure = pipelineFailure;
        if (failure != null && promises.remove(seq, entry)) {
            pendingPromises.decrementAndGet();
            if (future != null) {
                future.completeExceptionally(failure);
            }
        }
    }

    private void discardFailedPublication(final long seq, final CompletableFuture<?> future) {
        if (seq >= 0) {
            final PromiseEntry entry = promises.get(seq);
            if (entry != null && entry.future == future && promises.remove(seq, entry)) {
                pendingPromises.decrementAndGet();
            }
        }
    }

    private void registerCallback(final long seq, final Consumer<OrderCommand> callback) {
        if (callback != null) {
            registerPromise(seq, callback, null);
        }
    }

    public void submitCommand(ApiCommand cmd) {
        switch (cmd) {
            case ApiMoveOrder order -> publisher.publish(MOVE_ORDER_TRANSLATOR, order);
            case ApiPlaceOrder order -> publisher.publish(NEW_ORDER_TRANSLATOR, order);
            case ApiCancelOrder order -> publisher.publish(CANCEL_ORDER_TRANSLATOR, order);
            case ApiReduceOrder order -> publisher.publish(REDUCE_ORDER_TRANSLATOR, order);
            case ApiOrderBookRequest request -> publisher.publish(ORDER_BOOK_REQUEST_TRANSLATOR, request);
            case ApiAddUser user -> publisher.publish(ADD_USER_TRANSLATOR, user);
            case ApiAdjustUserBalance adjustment -> publisher.publish(ADJUST_USER_BALANCE_TRANSLATOR, adjustment);
            case ApiResumeUser user -> publisher.publish(RESUME_USER_TRANSLATOR, user);
            case ApiRemoveUser user -> publisher.publish(REMOVE_USER_TRANSLATOR, user);
            case ApiSuspendUser user -> publisher.publish(SUSPEND_USER_TRANSLATOR, user);
            case ApiBinaryDataCommand binary -> publishBinaryData(binary, _ -> {});
            case ApiPersistState persist -> publishPersistCmd(persist, (_, _) -> {});
            case ApiReset reset -> publisher.publish(RESET_TRANSLATOR, reset);
            case ApiNop nop -> publisher.publish(NOP_TRANSLATOR, nop);
            default -> throw new IllegalArgumentException("Unsupported command type: " + cmd.getClass().getSimpleName());
        }
    }

    public CompletableFuture<CommandResultCode> submitCommandAsync(ApiCommand cmd) {
        return switch (cmd) {
            case ApiMoveOrder order -> submitCommandAsync(MOVE_ORDER_TRANSLATOR, order);
            case ApiPlaceOrder order -> submitCommandAsync(NEW_ORDER_TRANSLATOR, order);
            case ApiCancelOrder order -> submitCommandAsync(CANCEL_ORDER_TRANSLATOR, order);
            case ApiReduceOrder order -> submitCommandAsync(REDUCE_ORDER_TRANSLATOR, order);
            case ApiOrderBookRequest request -> submitCommandAsync(ORDER_BOOK_REQUEST_TRANSLATOR, request);
            case ApiAddUser user -> submitCommandAsync(ADD_USER_TRANSLATOR, user);
            case ApiAdjustUserBalance adjustment -> submitCommandAsync(ADJUST_USER_BALANCE_TRANSLATOR, adjustment);
            case ApiResumeUser user -> submitCommandAsync(RESUME_USER_TRANSLATOR, user);
            case ApiRemoveUser user -> submitCommandAsync(REMOVE_USER_TRANSLATOR, user);
            case ApiSuspendUser user -> submitCommandAsync(SUSPEND_USER_TRANSLATOR, user);
            case ApiBinaryDataCommand binary -> binary.hasExplicitTransferId
                    ? submitBinaryCommandAsync(binary.data, binary.transferId, c -> c.resultCode)
                    : submitBinaryDataAsync(binary.data);
            case ApiPersistState persist -> submitPersistCommandAsync(persist);
            case ApiReset reset -> submitCommandAsync(RESET_TRANSLATOR, reset);
            case ApiNop nop -> submitCommandAsync(NOP_TRANSLATOR, nop);
            default -> throw new IllegalArgumentException("Unsupported command type: " + cmd.getClass().getSimpleName());
        };
    }

    /**
     * Submits a command and returns an independent snapshot of its response.
     * The caller can retain the response, including matcher events and market data.
     *
     * @param cmd the command to submit
     * @return a future for the full response
     */
    public CompletableFuture<OrderCommand> submitCommandAsyncFullResponse(ApiCommand cmd) {
        return switch (cmd) {
            case ApiMoveOrder order -> submitCommandAsyncFullResponse(MOVE_ORDER_TRANSLATOR, order);
            case ApiPlaceOrder order -> submitCommandAsyncFullResponse(NEW_ORDER_TRANSLATOR, order);
            case ApiCancelOrder order -> submitCommandAsyncFullResponse(CANCEL_ORDER_TRANSLATOR, order);
            case ApiReduceOrder order -> submitCommandAsyncFullResponse(REDUCE_ORDER_TRANSLATOR, order);
            case ApiOrderBookRequest request -> submitCommandAsyncFullResponse(ORDER_BOOK_REQUEST_TRANSLATOR, request);
            case ApiAddUser user -> submitCommandAsyncFullResponse(ADD_USER_TRANSLATOR, user);
            case ApiAdjustUserBalance adjustment -> submitCommandAsyncFullResponse(ADJUST_USER_BALANCE_TRANSLATOR, adjustment);
            case ApiResumeUser user -> submitCommandAsyncFullResponse(RESUME_USER_TRANSLATOR, user);
            case ApiRemoveUser user -> submitCommandAsyncFullResponse(REMOVE_USER_TRANSLATOR, user);
            case ApiSuspendUser user -> submitCommandAsyncFullResponse(SUSPEND_USER_TRANSLATOR, user);
            case ApiReset reset -> submitCommandAsyncFullResponse(RESET_TRANSLATOR, reset);
            case ApiNop nop -> submitCommandAsyncFullResponse(NOP_TRANSLATOR, nop);
            default -> throw new IllegalArgumentException("Unsupported command type: " + cmd.getClass().getSimpleName());
        };
    }


    public void submitCommandsSync(List<? extends ApiCommand> cmd) {
        if (cmd.isEmpty()) {
            return;
        }

        cmd.subList(0, cmd.size() - 1).forEach(this::submitCommand);
        submitCommandAsync(cmd.getLast()).join();
    }

    /**
     * Publishes commands on the calling thread in encounter order, even for parallel streams,
     * then waits for the trailing NOP.
     */
    public void submitCommandsSync(Stream<? extends ApiCommand> stream) {
        stream.sequential().forEachOrdered(this::submitCommand);
        submitCommandAsync(ApiNop.builder().build()).join();
    }

    /**
     * Encodes orders into the format of {@link #submitEncodedOrders}, {@link OrderCommandFrame#PAYLOAD_LONGS} longs
     * per order.
     *
     * @param orders place, move, cancel or reduce commands
     * @return encoded orders, in the order of {@code orders}
     * @throws IllegalArgumentException if a command is not an order
     */
    public static long[] encodeOrders(final List<? extends ApiCommand> orders) {
        final long[] frames = new long[Math.multiplyExact(orders.size(), OrderCommandFrame.PAYLOAD_LONGS)];
        final OrderCommand cmd = new OrderCommand();
        int offset = 0;
        for (final ApiCommand order : orders) {
            cmd.resetForReuse();
            switch (order) {
                case ApiPlaceOrder place -> NEW_ORDER_TRANSLATOR.accept(cmd, place);
                case ApiMoveOrder move -> MOVE_ORDER_TRANSLATOR.accept(cmd, move);
                case ApiCancelOrder cancel -> CANCEL_ORDER_TRANSLATOR.accept(cmd, cancel);
                case ApiReduceOrder reduce -> REDUCE_ORDER_TRANSLATOR.accept(cmd, reduce);
                default -> throw new IllegalArgumentException("Not an order: " + order.getClass().getSimpleName());
            }
            OrderCommandFrame.encode(cmd, frames, offset);
            offset += OrderCommandFrame.PAYLOAD_LONGS;
        }
        return frames;
    }

    /**
     * Submits encoded orders (place, move, cancel or reduce) without waiting for their results, as
     * {@link #submitCommand} does. This is the cheapest way into the pipeline for a writer that has orders in binary
     * form (a gateway, an FPGA): the Revelator pipeline copies the frames into its ring without decoding them.
     *
     * @param frames orders in the format of {@link OrderCommandFrame}, see {@link #encodeOrders}
     * @param offset index of the first long of the first order
     * @param count  number of orders, from 1 to the ring size
     * @see ICommandPublisher#publishEncodedOrders
     */
    public void submitEncodedOrders(final long[] frames, final int offset, final int count) {
        publisher.publishEncodedOrders(frames, offset, count);
    }

    private <T extends ApiCommand> CompletableFuture<CommandResultCode> submitCommandAsync(BiConsumer<OrderCommand, T> translator, final T apiCommand) {
        return submitCommandAsync(translator, apiCommand, c -> c.resultCode);
    }

    private <T extends ApiCommand> CompletableFuture<OrderCommand> submitCommandAsyncFullResponse(BiConsumer<OrderCommand, T> translator, final T apiCommand) {
        return submitCommandAsync(translator, apiCommand, OrderCommand::copy);
    }

    private <T extends ApiCommand, R> CompletableFuture<R> submitCommandAsync(final BiConsumer<OrderCommand, T> translator,
                                                                              final T apiCommand,
                                                                              final Function<OrderCommand, R> responseTranslator) {
        final CompletableFuture<R> future = new CompletableFuture<>();
        final long[] registeredSeq = {-1L};
        try {
            publisher.publish((cmd, seq) -> {
                translator.accept(cmd, apiCommand);
                registeredSeq[0] = seq;
                registerPromise(seq, orderCommand -> future.complete(responseTranslator.apply(orderCommand)), future);
            });
        } catch (final Throwable ex) {
            discardFailedPublication(registeredSeq[0], future);
            throw ex;
        }

        return future;
    }

    private CompletableFuture<CommandResultCode> submitPersistCommandAsync(final ApiPersistState apiCommand) {

        final CompletableFuture<CommandResultCode> future1 = new CompletableFuture<>();
        final CompletableFuture<CommandResultCode> future2 = new CompletableFuture<>();
        final long[] registered = {-1L, -1L};
        try {
            publishPersistCmd(apiCommand, (seq1, seq2) -> {
                registered[0] = seq1;
                registered[1] = seq2;
                registerPromise(seq1, cmd -> future1.complete(cmd.resultCode), future1);
                registerPromise(seq2, cmd -> future2.complete(cmd.resultCode), future2);
            });
        } catch (final Throwable ex) {
            discardFailedPublication(registered[0], future1);
            discardFailedPublication(registered[1], future2);
            throw ex;
        }

        return future1.thenCombineAsync(future2, CommandResultCode::mergeToFirstFailed);
    }

    public CompletableFuture<CommandResultCode> submitBinaryDataAsync(final BinaryDataCommand data) {

        final CompletableFuture<CommandResultCode> future = new CompletableFuture<>();
        final long[] registeredSeq = {-1L};
        try {
            publishBinaryData(
                    OrderCommandType.BINARY_DATA_COMMAND,
                    data,
                    data.getBinaryCommandTypeCode(),
                    (int) System.nanoTime(), // Frames are grouped by transfer ID, futures by sequence.
                    seq -> {
                        registeredSeq[0] = seq;
                        registerPromise(seq, orderCommand -> future.complete(orderCommand.resultCode), future);
                    });
        } catch (final Throwable ex) {
            discardFailedPublication(registeredSeq[0], future);
            throw ex;
        }

        return future;
    }

    public <R> CompletableFuture<R> submitBinaryCommandAsync(
            final BinaryDataCommand data,
            final int transferId,
            final Function<OrderCommand, R> translator) {

        final CompletableFuture<R> future = new CompletableFuture<>();
        final long[] registeredSeq = {-1L};
        try {
            publishBinaryData(
                    ApiBinaryDataCommand.builder().data(data).transferId(transferId).build(),
                    seq -> {
                        registeredSeq[0] = seq;
                        registerPromise(seq, orderCommand -> future.complete(translator.apply(orderCommand)), future);
                    });
        } catch (final Throwable ex) {
            discardFailedPublication(registeredSeq[0], future);
            throw ex;
        }

        return future;
    }

    public <R> CompletableFuture<R> submitQueryAsync(
            final ReportQuery<?> data,
            final int transferId,
            final Function<OrderCommand, R> translator) {

        final CompletableFuture<R> future = new CompletableFuture<>();
        final long[] registeredSeq = {-1L};
        try {
            publishQuery(
                    ApiReportQuery.builder().query(data).transferId(transferId).build(),
                    seq -> {
                        registeredSeq[0] = seq;
                        registerPromise(seq, orderCommand -> future.complete(translator.apply(orderCommand)), future);
                    });
        } catch (final Throwable ex) {
            discardFailedPublication(registeredSeq[0], future);
            throw ex;
        }

        return future;
    }

    public <Q extends ReportQuery<R>, R extends ReportResult> CompletableFuture<R> processReport(final Q query, final int transferId) {
        return submitQueryAsync(
                query,
                transferId,
                cmd -> {
                    if (cmd.resultCode != CommandResultCode.SUCCESS) {
                        throw new IllegalStateException("Report query failed: " + cmd.resultCode);
                    }
                    // The Chronicle buffers are owned by the results thread.
                    return query.createResult(
                            OrderBookEventsHelper.deserializeEvents(cmd).values().stream().map(Wire::bytes));
                });
    }

    public void publishBinaryData(final ApiBinaryDataCommand apiCmd, final LongConsumer endSeqConsumer) {

        publishBinaryData(
                OrderCommandType.BINARY_DATA_COMMAND,
                apiCmd.data,
                apiCmd.data.getBinaryCommandTypeCode(),
                apiCmd.transferId,
                endSeqConsumer);
    }

    public void publishQuery(final ApiReportQuery apiCmd, final LongConsumer endSeqConsumer) {
        publishBinaryData(
                OrderCommandType.BINARY_DATA_QUERY,
                apiCmd.query,
                apiCmd.query.getReportTypeCode(),
                apiCmd.transferId,
                endSeqConsumer);
    }

    private void publishBinaryData(final OrderCommandType cmdType,
                                   final WriteBytesMarshallable data,
                                   final int dataTypeCode,
                                   final int transferId,
                                   final LongConsumer endSeqConsumer) {

        final net.openhft.chronicle.bytes.NativeBytes<Void> serializedBytes =
                BinaryCommandsProcessor.serializeObject(data, dataTypeCode);

        final long[] longsArrayData;
        try {
            longsArrayData = SerializationUtils.bytesToLongArrayLz4(lz4Compressor, serializedBytes, LONGS_PER_MESSAGE);
        } finally {
            serializedBytes.releaseLast();
        }

        final int totalNumMessagesToClaim = longsArrayData.length / LONGS_PER_MESSAGE;

//        log.debug("longsArrayData[{}] n={}", longsArrayData.length, totalNumMessagesToClaim);

        // max fragment size is quarter of ring buffer
        final int batchSize = Math.max(1, publisher.getBufferSize() / 4);

        int offset = 0;
        boolean isLastFragment = false;
        int fragmentSize = batchSize;

        do {

            if (offset + batchSize >= totalNumMessagesToClaim) {
                fragmentSize = totalNumMessagesToClaim - offset;
                isLastFragment = true;
            }

            publishBinaryMessageFragment(cmdType, transferId, endSeqConsumer, longsArrayData, fragmentSize, offset, isLastFragment);

            offset += batchSize;

        } while (!isLastFragment);

    }

    private void publishBinaryMessageFragment(OrderCommandType cmdType,
                                              int transferId,
                                              LongConsumer endSeqConsumer,
                                              long[] longsArrayData,
                                              int fragmentSize,
                                              int offset,
                                              boolean isLastFragment) {

        final int basePtr = offset * LONGS_PER_MESSAGE;
        publisher.publishBatch(
                fragmentSize,
                (cmd, seq, idx) -> {
                    final int ptr = basePtr + idx * LONGS_PER_MESSAGE;
                    cmd.command = cmdType;
                    cmd.userCookie = transferId;
                    cmd.symbol = (isLastFragment && idx == fragmentSize - 1) ? -1 : 0;

                    cmd.orderIdLo = longsArrayData[ptr];
                    cmd.price = longsArrayData[ptr + 1];
                    cmd.reserveBidPrice = longsArrayData[ptr + 2];
                    cmd.size = longsArrayData[ptr + 3];
                    cmd.uidHi = longsArrayData[ptr + 4];
                    cmd.uidLo = longsArrayData[ptr + 5];

                    cmd.timestamp = 0L;
                    cmd.resultCode = CommandResultCode.NEW;
                },
                isLastFragment ? (lowSeq, highSeq) -> endSeqConsumer.accept(highSeq) : null);
    }

    private void publishPersistCmd(final ApiPersistState api,
                                   final LongLongConsumer seqConsumer) {

        final long previousDumpId = api.dumpId;
        final boolean generated = previousDumpId == 0;
        long chosenDumpId = previousDumpId;
        if (generated) {
            try {
                chosenDumpId = snapshotIdGenerator.getAsLong();
            } catch (UnsupportedOperationException ex) {
                chosenDumpId = nextLocalSnapshotId();
            }
        }
        final long dumpId = chosenDumpId;
        observeLocalSnapshotId(dumpId);
        snapshotIdObserver.accept(dumpId);
        if (generated) {
            api.dumpId = dumpId;
        }
        try {
            publisher.publishBatch(
                    2,
                    (cmd, seq, idx) -> {
                        // idx 0: ignored by risk handlers, processed by matching engine
                        // idx 1: sequential command makes risk handler create snapshot
                        cmd.command = idx == 0 ? OrderCommandType.PERSIST_STATE_MATCHING : OrderCommandType.PERSIST_STATE_RISK;
                        cmd.orderIdLo = dumpId;
                        cmd.symbol = -1;
                        cmd.uidHi = 0;
                        cmd.uidLo = 0;
                        cmd.price = 0;
                        cmd.timestamp = 0L;
                        cmd.resultCode = CommandResultCode.NEW;
                    },
                    seqConsumer);
        } catch (RuntimeException ex) {
            if (generated) {
                api.dumpId = previousDumpId;
            }
            throw ex;
        }
    }


    private static final BiConsumer<OrderCommand, ApiPlaceOrder> NEW_ORDER_TRANSLATOR = (cmd, api) -> {
        cmd.command = OrderCommandType.PLACE_ORDER;
        cmd.price = api.price;
        cmd.reserveBidPrice = api.reservePrice;
        cmd.size = api.size;
        cmd.setOrderId(api.orderId);
        cmd.timestamp = 0L;
        cmd.action = api.action;
        cmd.orderType = api.orderType;
        cmd.symbol = api.symbol;
        cmd.setUid(api.uid);
        cmd.userCookie = api.userCookie;
        cmd.orderTakerFee = api.orderTakerFee;
        cmd.orderMakerFee = api.orderMakerFee;
        cmd.expireAt = api.expireAt;
        cmd.resultCode = CommandResultCode.NEW;
    };

    private static final BiConsumer<OrderCommand, ApiMoveOrder> MOVE_ORDER_TRANSLATOR = (cmd, api) -> {
        cmd.command = OrderCommandType.MOVE_ORDER;
        cmd.price = api.newPrice;
        cmd.setOrderId(api.orderId);
        cmd.symbol = api.symbol;
        cmd.setUid(api.uid);
        cmd.timestamp = 0L;
        cmd.resultCode = CommandResultCode.NEW;
    };

    private static final BiConsumer<OrderCommand, ApiCancelOrder> CANCEL_ORDER_TRANSLATOR = (cmd, api) -> {
        cmd.command = OrderCommandType.CANCEL_ORDER;
        cmd.setOrderId(api.orderId);
        cmd.symbol = api.symbol;
        cmd.setUid(api.uid);
        cmd.timestamp = 0L;
        cmd.resultCode = CommandResultCode.NEW;
    };

    private static final BiConsumer<OrderCommand, ApiReduceOrder> REDUCE_ORDER_TRANSLATOR = (cmd, api) -> {
        cmd.command = OrderCommandType.REDUCE_ORDER;
        cmd.setOrderId(api.orderId);
        cmd.symbol = api.symbol;
        cmd.setUid(api.uid);
        cmd.size = api.reduceSize;
        cmd.timestamp = 0L;
        cmd.resultCode = CommandResultCode.NEW;
    };

    private static final BiConsumer<OrderCommand, ApiOrderBookRequest> ORDER_BOOK_REQUEST_TRANSLATOR = (cmd, api) -> {
        cmd.command = OrderCommandType.ORDER_BOOK_REQUEST;
        cmd.symbol = api.symbol;
        cmd.size = api.size;
        cmd.timestamp = 0L;
        cmd.resultCode = CommandResultCode.NEW;
    };

    private static final BiConsumer<OrderCommand, ApiAddUser> ADD_USER_TRANSLATOR = (cmd, api) -> {
        cmd.command = OrderCommandType.ADD_USER;
        cmd.setUid(api.uid);
        cmd.timestamp = 0L;
        cmd.resultCode = CommandResultCode.NEW;
    };

    private static final BiConsumer<OrderCommand, ApiSuspendUser> SUSPEND_USER_TRANSLATOR = (cmd, api) -> {
        cmd.command = OrderCommandType.SUSPEND_USER;
        cmd.setUid(api.uid);
        cmd.timestamp = 0L;
        cmd.resultCode = CommandResultCode.NEW;
    };

    private static final BiConsumer<OrderCommand, ApiRemoveUser> REMOVE_USER_TRANSLATOR = (cmd, api) -> {
        cmd.command = OrderCommandType.REMOVE_USER;
        cmd.setUid(api.uid);
        cmd.timestamp = 0L;
        cmd.resultCode = CommandResultCode.NEW;
    };

    private static final BiConsumer<OrderCommand, ApiResumeUser> RESUME_USER_TRANSLATOR = (cmd, api) -> {
        cmd.command = OrderCommandType.RESUME_USER;
        cmd.setUid(api.uid);
        cmd.timestamp = 0L;
        cmd.resultCode = CommandResultCode.NEW;
    };

    private static final BiConsumer<OrderCommand, ApiAdjustUserBalance> ADJUST_USER_BALANCE_TRANSLATOR = (cmd, api) -> {
        cmd.command = OrderCommandType.BALANCE_ADJUSTMENT;
        cmd.orderIdLo = api.transactionId;
        cmd.symbol = api.currency;
        cmd.setUid(api.uid);
        cmd.price = api.amount;
        cmd.orderType = OrderType.of(api.adjustmentType.getCode());
        cmd.timestamp = 0L;
        cmd.resultCode = CommandResultCode.NEW;
    };

    private static final BiConsumer<OrderCommand, ApiReset> RESET_TRANSLATOR = (cmd, api) -> {
        cmd.command = OrderCommandType.RESET;
        cmd.timestamp = 0L;
        cmd.resultCode = CommandResultCode.NEW;
    };

    private static final BiConsumer<OrderCommand, ApiNop> NOP_TRANSLATOR = (cmd, api) -> {
        cmd.command = OrderCommandType.NOP;
        cmd.timestamp = 0L;
        cmd.resultCode = CommandResultCode.NEW;
    };

    // Replay usually needs one scratch command per thread. An ICommandPublisher can re-enter the API
    // before translating the outer payload, so that payload stays reserved until publish returns.
    private static final class ReplayCommand extends OrderCommand {
        boolean publishing;
    }

    private static final ThreadLocal<ReplayCommand> REPLAY_STAGING_CMD = ThreadLocal.withInitial(ReplayCommand::new);

    private static ReplayCommand prepareReplay(final OrderCommandType type, final int serviceFlags,
                                                final long eventsGroup, final long timestampNs) {
        final ReplayCommand cached = REPLAY_STAGING_CMD.get();
        final ReplayCommand src = cached.publishing ? new ReplayCommand() : cached;
        src.resetForReuse();
        src.command = type;
        src.serviceFlags = serviceFlags;
        src.eventsGroup = eventsGroup;
        src.timestamp = timestampNs;
        return src;
    }

    private void publishReplay(final ReplayCommand src) {
        src.publishing = true;
        try {
            publisher.publish((cmd, payload) -> {
                payload.writeTo(cmd);
                cmd.resultCode = CommandResultCode.NEW;
            }, src);
        } finally {
            src.publishing = false;
        }
    }

    public void binaryData(int serviceFlags, long eventsGroup, long timestampNs, byte lastFlag, long word0, long word1, long word2, long word3, long word4, long word5) {
        final ReplayCommand src = prepareReplay(OrderCommandType.BINARY_DATA_COMMAND, serviceFlags, eventsGroup, timestampNs);
        src.symbol = lastFlag;
        src.orderIdLo = word0;
        src.price = word1;
        src.reserveBidPrice = word2;
        src.size = word3;
        src.uidHi = word4;
        src.uidLo = word5;
        publishReplay(src);
    }

    public void createUser(UUID userId, Consumer<OrderCommand> callback) {
        publisher.publish((cmd, seq) -> {
            cmd.command = OrderCommandType.ADD_USER;
            cmd.orderIdHi = -1;
            cmd.orderIdLo = -1;
            cmd.symbol = -1;
            cmd.setUid(userId);
            cmd.timestamp = 0L;
            cmd.resultCode = CommandResultCode.NEW;

            registerCallback(seq, callback);
        });
    }

    public void suspendUser(UUID userId, Consumer<OrderCommand> callback) {
        publisher.publish((cmd, seq) -> {
            cmd.command = OrderCommandType.SUSPEND_USER;
            cmd.orderIdHi = -1;
            cmd.orderIdLo = -1;
            cmd.symbol = -1;
            cmd.setUid(userId);
            cmd.timestamp = 0L;
            cmd.resultCode = CommandResultCode.NEW;

            registerCallback(seq, callback);
        });
    }

    public void removeUser(UUID userId, Consumer<OrderCommand> callback) {
        publisher.publish((cmd, seq) -> {
            cmd.command = OrderCommandType.REMOVE_USER;
            cmd.orderIdHi = -1;
            cmd.orderIdLo = -1;
            cmd.symbol = -1;
            cmd.setUid(userId);
            cmd.timestamp = 0L;
            cmd.resultCode = CommandResultCode.NEW;

            registerCallback(seq, callback);
        });
    }

    public void resumeUser(UUID userId, Consumer<OrderCommand> callback) {
        publisher.publish((cmd, seq) -> {
            cmd.command = OrderCommandType.RESUME_USER;
            cmd.orderIdHi = -1;
            cmd.orderIdLo = -1;
            cmd.symbol = -1;
            cmd.setUid(userId);
            cmd.timestamp = 0L;
            cmd.resultCode = CommandResultCode.NEW;

            registerCallback(seq, callback);
        });
    }

    private void publishUserCommand(OrderCommandType type, int serviceFlags, long eventsGroup, long timestampNs, long uidHi, long uidLo) {
        final ReplayCommand src = prepareReplay(type, serviceFlags, eventsGroup, timestampNs);
        src.orderIdHi = -1;
        src.orderIdLo = -1;
        src.symbol = -1;
        src.uidHi = uidHi;
        src.uidLo = uidLo;
        publishReplay(src);
    }

    public void createUser(int serviceFlags, long eventsGroup, long timestampNs, long uidHi, long uidLo) {
        publishUserCommand(OrderCommandType.ADD_USER, serviceFlags, eventsGroup, timestampNs, uidHi, uidLo);
    }

    public void suspendUser(int serviceFlags, long eventsGroup, long timestampNs, long uidHi, long uidLo) {
        publishUserCommand(OrderCommandType.SUSPEND_USER, serviceFlags, eventsGroup, timestampNs, uidHi, uidLo);
    }

    public void removeUser(int serviceFlags, long eventsGroup, long timestampNs, long uidHi, long uidLo) {
        publishUserCommand(OrderCommandType.REMOVE_USER, serviceFlags, eventsGroup, timestampNs, uidHi, uidLo);
    }

    public void resumeUser(int serviceFlags, long eventsGroup, long timestampNs, long uidHi, long uidLo) {
        publishUserCommand(OrderCommandType.RESUME_USER, serviceFlags, eventsGroup, timestampNs, uidHi, uidLo);
    }

    public void balanceAdjustment(UUID uid,
                                  long transactionId,
                                  int currency,
                                  long longAmount,
                                  BalanceAdjustmentType adjustmentType,
                                  Consumer<OrderCommand> callback) {

        publisher.publish((cmd, seq) -> {
            cmd.command = OrderCommandType.BALANCE_ADJUSTMENT;
            cmd.orderIdLo = transactionId;
            cmd.symbol = currency;
            cmd.setUid(uid);
            cmd.price = longAmount;
            cmd.orderType = OrderType.of(adjustmentType.getCode());
            cmd.size = 0;
            cmd.timestamp = 0L;
            cmd.resultCode = CommandResultCode.NEW;

            registerCallback(seq, callback);
        });

    }

    public void balanceAdjustment(int serviceFlags,
                                  long eventsGroup,
                                  long timestampNs,
                                  long uidHi, long uidLo,
                                  long transactionId,
                                  int currency,
                                  long longAmount,
                                  BalanceAdjustmentType adjustmentType) {

        final ReplayCommand src = prepareReplay(OrderCommandType.BALANCE_ADJUSTMENT, serviceFlags, eventsGroup, timestampNs);
        src.orderIdLo = transactionId;
        src.symbol = currency;
        src.uidHi = uidHi;
        src.uidLo = uidLo;
        src.price = longAmount;
        src.orderType = OrderType.of(adjustmentType.getCode());
        publishReplay(src);
    }


    public void orderBookRequest(int symbolId, int depth, Consumer<OrderCommand> callback) {

        publisher.publish((cmd, seq) -> {
            cmd.command = OrderCommandType.ORDER_BOOK_REQUEST;
            cmd.orderIdHi = -1;
            cmd.orderIdLo = -1;
            cmd.symbol = symbolId;
            cmd.uidHi = -1;
            cmd.uidLo = -1;
            cmd.size = depth;
            cmd.timestamp = 0L;
            cmd.resultCode = CommandResultCode.NEW;

            registerCallback(seq, callback);
        });

    }

    public CompletableFuture<L2MarketData> requestOrderBookAsync(int symbolId, int depth) {

        final CompletableFuture<L2MarketData> future = new CompletableFuture<>();
        final long[] registeredSeq = {-1L};
        try {
            publisher.publish((cmd, seq) -> {
                cmd.command = OrderCommandType.ORDER_BOOK_REQUEST;
                cmd.orderIdHi = -1;
                cmd.orderIdLo = -1;
                cmd.symbol = symbolId;
                cmd.uidHi = -1;
                cmd.uidLo = -1;
                cmd.size = depth;
                cmd.timestamp = 0L;
                cmd.resultCode = CommandResultCode.NEW;

                registeredSeq[0] = seq;
                registerPromise(seq, cmd1 -> future.complete(cmd1.marketData), future);
            });
        } catch (final Throwable ex) {
            discardFailedPublication(registeredSeq[0], future);
            throw ex;
        }

        return future;
    }

    public long placeNewOrder(UUID orderId, int userCookie, long price, long reservedBidPrice, long size,
                              OrderAction action, OrderType orderType, int symbol, UUID uid,
                              Consumer<OrderCommand> callback) {
        return placeNewOrder(orderId, userCookie, price, reservedBidPrice, size, action, orderType, symbol, uid, -1, -1, callback);
    }

    public long placeNewOrder(
            UUID orderId,
            int userCookie,
            long price,
            long reservedBidPrice,
            long size,
            OrderAction action,
            OrderType orderType,
            int symbol,
            UUID uid,
            long orderTakerFee,
            long orderMakerFee,
            Consumer<OrderCommand> callback) {
        return placeNewOrder(orderId, userCookie, price, reservedBidPrice, size, action, orderType, symbol, uid,
                orderTakerFee, orderMakerFee, 0L, callback);
    }

    /**
     * @param expireAt GTC only: the order expires at this exchange time, nanoseconds since the Unix epoch; 0 - never
     */
    public long placeNewOrder(
            UUID orderId,
            int userCookie,
            long price,
            long reservedBidPrice,
            long size,
            OrderAction action,
            OrderType orderType,
            int symbol,
            UUID uid,
            long orderTakerFee,
            long orderMakerFee,
            long expireAt,
            Consumer<OrderCommand> callback) {

        return publisher.publish((cmd, seq) -> {
            cmd.command = OrderCommandType.PLACE_ORDER;
            cmd.resultCode = CommandResultCode.NEW;

            cmd.price = price;
            cmd.reserveBidPrice = reservedBidPrice;
            cmd.size = size;
            cmd.setOrderId(orderId);
            cmd.timestamp = 0L;
            cmd.action = action;
            cmd.orderType = orderType;
            cmd.symbol = symbol;
            cmd.setUid(uid);
            cmd.orderTakerFee = orderTakerFee;
            cmd.orderMakerFee = orderMakerFee;
            cmd.expireAt = expireAt;
            cmd.userCookie = userCookie;
            registerCallback(seq, callback);
        });
    }


    public void placeNewOrder(int serviceFlags, long eventsGroup, long timestampNs, long orderIdHi, long orderIdLo,
                              int userCookie, long price, long reservedBidPrice, long size,
                              OrderAction action, OrderType orderType, int symbol, long uidHi, long uidLo) {
        placeNewOrder(serviceFlags, eventsGroup, timestampNs, orderIdHi, orderIdLo, userCookie, price, reservedBidPrice,
                size, action, orderType, symbol, uidHi, uidLo, -1, -1);
    }

    public void placeNewOrder(int serviceFlags,
                              long eventsGroup,
                              long timestampNs,
                              long orderIdHi, long orderIdLo,
                              int userCookie,
                              long price,
                              long reservedBidPrice,
                              long size,
                              OrderAction action,
                              OrderType orderType,
                              int symbol,
                              long uidHi, long uidLo,
                              long orderTakerFee,
                              long orderMakerFee) {
        placeNewOrder(serviceFlags, eventsGroup, timestampNs, orderIdHi, orderIdLo, userCookie, price, reservedBidPrice,
                size, action, orderType, symbol, uidHi, uidLo, orderTakerFee, orderMakerFee, 0L);
    }

    public void placeNewOrder(int serviceFlags,
                              long eventsGroup,
                              long timestampNs,
                              long orderIdHi, long orderIdLo,
                              int userCookie,
                              long price,
                              long reservedBidPrice,
                              long size,
                              OrderAction action,
                              OrderType orderType,
                              int symbol,
                              long uidHi, long uidLo,
                              long orderTakerFee,
                              long orderMakerFee,
                              long expireAt) {

        final ReplayCommand src = prepareReplay(OrderCommandType.PLACE_ORDER, serviceFlags, eventsGroup, timestampNs);
        src.price = price;
        src.reserveBidPrice = reservedBidPrice;
        src.size = size;
        src.orderIdHi = orderIdHi;
        src.orderIdLo = orderIdLo;
        src.action = action;
        src.orderType = orderType;
        src.symbol = symbol;
        src.uidHi = uidHi;
        src.uidLo = uidLo;
        src.orderTakerFee = orderTakerFee;
        src.orderMakerFee = orderMakerFee;
        src.expireAt = expireAt;
        src.userCookie = userCookie;
        publishReplay(src);
    }

    public void moveOrder(
            long price,
            UUID orderId,
            int symbol,
            UUID uid,
            Consumer<OrderCommand> callback) {

        publisher.publish((cmd, seq) -> {
            cmd.command = OrderCommandType.MOVE_ORDER;
            cmd.resultCode = CommandResultCode.NEW;

            cmd.price = price;
            cmd.setOrderId(orderId);
            cmd.timestamp = 0L;
            cmd.symbol = symbol;
            cmd.setUid(uid);

            registerCallback(seq, callback);
        });
    }

    public void moveOrder(int serviceFlags,
                          long eventsGroup,
                          long timestampNs,
                          long price,
                          long orderIdHi, long orderIdLo,
                          int symbol,
                          long uidHi, long uidLo) {

        final ReplayCommand src = prepareReplay(OrderCommandType.MOVE_ORDER, serviceFlags, eventsGroup, timestampNs);
        src.price = price;
        src.orderIdHi = orderIdHi;
        src.orderIdLo = orderIdLo;
        src.symbol = symbol;
        src.uidHi = uidHi;
        src.uidLo = uidLo;
        publishReplay(src);
    }

    public void cancelOrder(
            UUID orderId,
            int symbol,
            UUID uid,
            Consumer<OrderCommand> callback) {

        publisher.publish((cmd, seq) -> {
            cmd.command = OrderCommandType.CANCEL_ORDER;
            cmd.resultCode = CommandResultCode.NEW;

            cmd.setOrderId(orderId);
            cmd.timestamp = 0L;
            cmd.symbol = symbol;
            cmd.setUid(uid);

            registerCallback(seq, callback);
        });

    }

    public void cancelOrder(int serviceFlags,
                            long eventsGroup,
                            long timestampNs,
                            long orderIdHi, long orderIdLo,
                            int symbol,
                            long uidHi, long uidLo) {

        final ReplayCommand src = prepareReplay(OrderCommandType.CANCEL_ORDER, serviceFlags, eventsGroup, timestampNs);
        src.orderIdHi = orderIdHi;
        src.orderIdLo = orderIdLo;
        src.symbol = symbol;
        src.uidHi = uidHi;
        src.uidLo = uidLo;
        publishReplay(src);
    }

    public void reduceOrder(
            long reduceSize,
            UUID orderId,
            int symbol,
            UUID uid,
            Consumer<OrderCommand> callback) {

        publisher.publish((cmd, seq) -> {
            cmd.command = OrderCommandType.REDUCE_ORDER;
            cmd.resultCode = CommandResultCode.NEW;

            cmd.size = reduceSize;
            cmd.setOrderId(orderId);
            cmd.timestamp = 0L;
            cmd.symbol = symbol;
            cmd.setUid(uid);

            registerCallback(seq, callback);
        });
    }

    public void reduceOrder(int serviceFlags,
                            long eventsGroup,
                            long timestampNs,
                            long reduceSize,
                            long orderIdHi, long orderIdLo,
                            int symbol,
                            long uidHi, long uidLo) {

        final ReplayCommand src = prepareReplay(OrderCommandType.REDUCE_ORDER, serviceFlags, eventsGroup, timestampNs);
        src.size = reduceSize;
        src.orderIdHi = orderIdHi;
        src.orderIdLo = orderIdLo;
        src.symbol = symbol;
        src.uidHi = uidHi;
        src.uidLo = uidLo;
        publishReplay(src);
    }

    public void groupingControl(long timestampNs, long mode) {
        groupingControl(timestampNs, mode, ignored -> {});
    }

    public void groupingControl(long timestampNs, long mode, LongConsumer beforePublish) {
        publisher.publish((cmd, seq) -> {
            cmd.command = OrderCommandType.GROUPING_CONTROL;
            cmd.resultCode = CommandResultCode.NEW;

            cmd.orderIdLo = mode;
            cmd.timestamp = timestampNs;
            beforePublish.accept(seq);
        });
    }

    public void reset(long timestampNs) {
        final ReplayCommand src = prepareReplay(OrderCommandType.RESET, 0, 0L, timestampNs);
        publishReplay(src);
    }
}
