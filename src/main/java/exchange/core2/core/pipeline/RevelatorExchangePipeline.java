/*
 * Copyright 2019-2026 Maksim Zheravin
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
package exchange.core2.core.pipeline;

import exchange.core2.core.ExchangeApi;
import exchange.core2.core.common.CoreWaitStrategy;
import exchange.core2.core.common.L2MarketData;
import exchange.core2.core.common.MatcherTradeEvent;
import exchange.core2.core.common.cmd.CommandResultCode;
import exchange.core2.core.common.cmd.OrderCommand;
import exchange.core2.core.common.cmd.OrderCommandType;
import exchange.core2.core.common.config.ExchangeConfiguration;
import exchange.core2.core.common.config.PerformanceConfiguration;
import exchange.core2.core.common.config.PublisherThreads;
import exchange.core2.core.common.config.SerializationConfiguration;
import exchange.core2.core.processors.MatchingEngineRouter;
import exchange.core2.core.processors.ResultsHandler;
import exchange.core2.core.processors.RiskEngine;
import exchange.core2.core.processors.Sharding;
import exchange.core2.core.processors.SymbolShardRouter;
import exchange.core2.core.processors.journaling.ISerializationProcessor;
import exchange.core2.revelator.FrameLayout;
import exchange.core2.revelator.Revelator;
import exchange.core2.revelator.RevelatorConfig;
import exchange.core2.revelator.Ring;
import exchange.core2.revelator.WaitStrategy;
import exchange.core2.revelator.buffers.LongColumn;
import exchange.core2.revelator.buffers.ObjectColumn;
import exchange.core2.revelator.fences.AggregatingMinFence;
import exchange.core2.revelator.fences.IFence;
import exchange.core2.revelator.processors.IFlowProcessor;
import exchange.core2.revelator.processors.IFlowProcessorsFactory;
import exchange.core2.revelator.processors.simple.SimpleFlowProcessor;
import exchange.core2.revelator.processors.simple.SimpleOrdinalMessageHandler;
import exchange.core2.revelator.processors.twostep.TwoStepFlowProcessor;
import exchange.core2.revelator.processors.twostep.TwoStepMessageHandler;
import org.agrona.collections.LongLongConsumer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.BiConsumer;
import java.util.function.ObjLongConsumer;

// written by the publisher on every command
abstract class PublisherState extends LhsPad {
    long nextCommandSeq = 0L;
}

abstract class PublisherRhsPad extends PublisherState {
    long p17, p18, p19, p20, p21, p22, p23, p24, p25, p26, p27, p28, p29, p30, p31, p32;
}

// read by the results stage on every command
abstract class ResultsApi extends PublisherRhsPad {
    volatile ExchangeApi api;
}

abstract class ResultsApiRhsPad extends ResultsApi {
    long q17, q18, q19, q20, q21, q22, q23, q24, q25, q26, q27, q28, q29, q30, q31, q32;
}

/**
 * Revelator-backed implementation of {@link IExchangePipeline}.
 * <p>
 * Uses fixed 16-long command frames ({@code CURSOR} + {@code PACKED}), inline {@link CommandGrouper} on a
 * single-producer admission lock, {@link TwoStepFlowProcessor} per risk shard, {@link SimpleFlowProcessor} for
 * optional journaling, matching engine shards, and results. Orders (place, move, cancel, reduce) are decoded once, by
 * the risk shard of their user, into an {@link OrderCommand} per frame ordinal; matching, risk release and results work
 * on that object, as the stages of the Disruptor pipeline share its ring entries. The outputs of the other commands go
 * to dense single-writer columns indexed by {@code frameOrdinal}.
 */
public final class RevelatorExchangePipeline extends ResultsApiRhsPad implements IExchangePipeline {

    private static final Logger log = LoggerFactory.getLogger(RevelatorExchangePipeline.class);

    private static final long MAX_SHUTDOWN_TIMEOUT_NS = Duration.ofDays(365).toNanos();

    // How many commands a stage handles before it lets the next one have them; with no input it does so at once.
    // Measured on a Xeon Gold 6244 with 1 risk and 1 matching engine, saturated. Risk: ME gets work soon after a group
    // boundary; 4 and 1 are slower than 16, 256 is slower too.
    private static final int RISK_RELEASE_EVERY = 16;
    // Matching: this many with groups of 512 and more. On an EPYC 9R05 with 4 matching engines, groups of 512 or 100 us
    // and 25-26M/s offered, 25.1M/s go through with 256 and 23.2M/s with 128.
    private static final int MATCHING_RELEASE_EVERY_MAX = 256;
    // Shorter groups: a quarter of the group. With groups of 256 it is 64: 7.0 MT/s, 6.5 with 256 and 6.1 with 16,
    // probably because results and R2 follow ME too closely then and take its cache lines (measured when ME wrote order
    // results to columns).
    private static final int MATCHING_SHORT_GROUP = 512;

    /** @return commands a matching engine handles before it lets the next stages have them, see above */
    static int matchingReleaseEvery(final int msgsInGroupLimit) {
        return msgsInGroupLimit < MATCHING_SHORT_GROUP ? Math.max(1, msgsInGroupLimit / 4) : MATCHING_RELEASE_EVERY_MAX;
    }

    private final int logicalRingBufferSize;
    private final Revelator revelator;
    private final CommandGrouper commandGrouper;
    // assigns the exchange time before the frame is written, guarded by publishLock. One System.nanoTime() reading per
    // publication serves both the grouper and this clock (CommandClock.read(long)).
    private final CommandClock commandClock;

    // Single-producer ingress state guarded by publishLock (with PublisherThreads.ONE only the caller guards it)
    private final PublishLock publishLock;
    private final OrderCommand stagingCmd = new StageCommand();
    // Allocated only when a before-publication callback submits another command.
    private List<OrderCommand> deferredCommands;
    private volatile boolean acceptingCommands = true;

    public RevelatorExchangePipeline(final ObjLongConsumer<OrderCommand> resultsConsumer,
                                     final List<MatchingEngineRouter> matchingEngines,
                                     final List<RiskEngine> riskEngines,
                                     final ISerializationProcessor serializationProcessor,
                                     final ExchangeConfiguration exchangeConfiguration) {

        final PerformanceConfiguration perfCfg = exchangeConfiguration.getPerformanceCfg();
        final SerializationConfiguration serializationCfg = exchangeConfiguration.getSerializationCfg();

        final int ringBufferSize = perfCfg.getRingBufferSize();
        if (ringBufferSize <= 0 || Integer.bitCount(ringBufferSize) != 1) {
            throw new IllegalArgumentException("ringBufferSize must be a positive power of 2: " + ringBufferSize);
        }
        if (perfCfg.getMsgsInGroupLimit() > ringBufferSize / 4) {
            throw new IllegalArgumentException("msgsInGroupLimit should be less than quarter ringBufferSize");
        }

        final long capacityLongsLong = Math.max(1024L, (long) ringBufferSize * OrderCommandFrame.FRAME_LONGS);
        if (capacityLongsLong > Integer.MAX_VALUE) {
            throw new IllegalArgumentException("ringBufferSize too large for Revelator ring: " + ringBufferSize);
        }
        final int capacityLongs = (int) capacityLongsLong;

        this.logicalRingBufferSize = ringBufferSize;

        final WaitStrategy consumerWaitStrategy = mapWaitStrategy(perfCfg.getWaitStrategy());
        final boolean enableJournaling = serializationCfg.isEnableJournaling();

        final IFence[] afterMe = new IFence[1];
        final IFlowProcessorsFactory factory = (readersFence, config) -> buildGraph(
                readersFence,
                config,
                afterMe,
                perfCfg.getMsgsInGroupLimit(),
                resultsConsumer,
                matchingEngines,
                riskEngines,
                serializationProcessor,
                enableJournaling);

        this.revelator = Revelator.create(
                capacityLongs,
                factory,
                perfCfg.getThreadFactory(),
                Revelator.PublicationMode.CURSOR,
                FrameLayout.packed(),
                consumerWaitStrategy,
                WaitStrategy.BUSY_SPIN);

        // 16-long frames leave no padding at the end of a power-of-two ring: position / 16 is the number of commands
        final IFence afterMeFence = afterMe[0];
        this.commandGrouper = new CommandGrouper(
                perfCfg.getMsgsInGroupLimit(),
                perfCfg.getMaxGroupDurationNs(),
                System::nanoTime,
                () -> afterMeFence.getOpaque() / OrderCommandFrame.FRAME_LONGS);
        this.commandClock = new CommandClock(perfCfg.getEpochNanoClock());
        this.publishLock = new PublishLock(perfCfg.getPublisherThreads() == PublisherThreads.ONE);
    }

    @SuppressWarnings("unchecked")
    private IFlowProcessorsFactory.ProcessorsChain buildGraph(
            final IFence readersFence,
            final RevelatorConfig config,
            final IFence[] afterMe,
            final int msgsInGroupLimit,
            final ObjLongConsumer<OrderCommand> resultsConsumer,
            final List<MatchingEngineRouter> matchingEngines,
            final List<RiskEngine> riskEngines,
            final ISerializationProcessor serializationProcessor,
            final boolean enableJournaling) {

        final int riskCount = riskEngines.size();
        final int meCount = matchingEngines.size();
        final SymbolShardRouter meRouter = new SymbolShardRouter(meCount);

        final int payloadLongs = OrderCommandFrame.PAYLOAD_LONGS;
        final ObjectColumn<CommandResultCode>[] r1ResultCodes = new ObjectColumn[riskCount];
        final ObjectColumn<MatcherTradeEvent>[] r1BinaryEvents = new ObjectColumn[riskCount];
        for (int r = 0; r < riskCount; r++) {
            r1ResultCodes[r] = ObjectColumn.forRing(config, payloadLongs);
            r1BinaryEvents[r] = ObjectColumn.forRing(config, payloadLongs);
        }

        final ObjectColumn<CommandResultCode>[] meResultCodes = new ObjectColumn[meCount];
        final ObjectColumn<MatcherTradeEvent>[] meEvents = new ObjectColumn[meCount];
        final ObjectColumn<L2MarketData>[] meMarketData = new ObjectColumn[meCount];
        final LongColumn[] mePrice = new LongColumn[meCount];
        final LongColumn[] meReserveBidPrice = new LongColumn[meCount];
        for (int m = 0; m < meCount; m++) {
            meResultCodes[m] = ObjectColumn.forRing(config, payloadLongs);
            meEvents[m] = ObjectColumn.forRing(config, payloadLongs);
            meMarketData[m] = ObjectColumn.forRing(config, payloadLongs);
            mePrice[m] = LongColumn.forRing(config, payloadLongs);
            meReserveBidPrice[m] = LongColumn.forRing(config, payloadLongs);
        }

        // One order command per frame ordinal. 16-long frames fill the power-of-two ring exactly, so it holds
        // bufferSize / 16 frames, and the publisher reuses an ordinal only after every R2 shard and E have released it.
        // Plain commands, not padded StageCommand: the array is 2.3 times smaller and measured faster.
        final int ordinals = config.getBufferSize() / OrderCommandFrame.FRAME_LONGS;
        if (Integer.bitCount(ordinals) != 1 || ordinals * OrderCommandFrame.FRAME_LONGS != config.getBufferSize()) {
            throw new IllegalStateException("ring must hold a power-of-two number of frames: " + config.getBufferSize());
        }
        final OrderCommand[] orderCommands = new OrderCommand[ordinals];
        for (int i = 0; i < ordinals; i++) {
            orderCommands[i] = new OrderCommand();
        }

        final List<IFlowProcessor> processors = new ArrayList<>(riskCount + meCount + (enableJournaling ? 2 : 1));

        // 1. Optional Journal processor (J) directly after publisher.
        // Release progress and invoke onBatchEnd() only at the end of each available batch, matching Disruptor's
        // BatchEventProcessor: mid-batch releases call onBatchEnd() and flush the synchronous ("rwd") journal file
        // every 4096 longs (256 frames), breaking group commit.
        final SimpleFlowProcessor journalProcessor;
        if (enableJournaling) {
            journalProcessor = new SimpleFlowProcessor(
                    new JournalHandler(serializationProcessor),
                    readersFence,
                    config,
                    Integer.MAX_VALUE);
            processors.add(journalProcessor);
        } else {
            journalProcessor = null;
        }

        // 2. Risk shards (R1 + R2 on one TwoStepFlowProcessor per shard)
        final int capacityLongs = config.getBufferSize();
        final int maxReleaseEvery = Math.max(1, (capacityLongs >>> 2) / OrderCommandFrame.FRAME_LONGS);
        final int riskReleaseEveryLongs =
                Math.min(RISK_RELEASE_EVERY, maxReleaseEvery) * OrderCommandFrame.FRAME_LONGS;
        final int matchingReleaseEveryLongs =
                Math.min(matchingReleaseEvery(msgsInGroupLimit), maxReleaseEvery) * OrderCommandFrame.FRAME_LONGS;
        final int maxGroupLongs = capacityLongs - (capacityLongs >>> 2);

        final TwoStepFlowProcessor[] riskProcessors = new TwoStepFlowProcessor[riskCount];
        final IFence[] r1Step1Fences = new IFence[riskCount];
        final IFence[] r2ReleasingFences = new IFence[riskCount];

        for (int r = 0; r < riskCount; r++) {
            final RiskTwoStepHandler handler = new RiskTwoStepHandler(
                    r,
                    meRouter,
                    riskEngines.get(r),
                    orderCommands,
                    r1ResultCodes[r],
                    r1BinaryEvents[r],
                    meResultCodes,
                    mePrice,
                    meReserveBidPrice);
            final TwoStepFlowProcessor proc = new TwoStepFlowProcessor(
                    handler,
                    readersFence,
                    null,
                    config,
                    riskReleaseEveryLongs,
                    maxGroupLongs);
            riskProcessors[r] = proc;
            r1Step1Fences[r] = proc.getStep1Fence();
            r2ReleasingFences[r] = proc.getReleasingFence();
            processors.add(proc);
        }

        // 3. Matching Engine shards (ME) after all R1 step-1 fences
        final IFence afterR1Fence = r1Step1Fences.length == 1
                ? r1Step1Fences[0]
                : new AggregatingMinFence(r1Step1Fences);

        final IFence[] meReleasingFences = new IFence[meCount];
        for (int m = 0; m < meCount; m++) {
            final MatchingEngineRouter mer = matchingEngines.get(m);
            final MatchingEngineHandler handler = new MatchingEngineHandler(
                    m,
                    mer,
                    orderCommands,
                    r1ResultCodes,
                    meResultCodes[m],
                    meEvents[m],
                    meMarketData[m],
                    mePrice[m],
                    meReserveBidPrice[m]);
            final SimpleFlowProcessor meProc =
                    new SimpleFlowProcessor(handler, afterR1Fence, config, matchingReleaseEveryLongs);
            meReleasingFences[m] = meProc.getReleasingFence();
            processors.add(meProc);
        }

        // Wire R2 step-2 inbound fence after all ME shards
        final IFence afterMeFence = meReleasingFences.length == 1
                ? meReleasingFences[0]
                : new AggregatingMinFence(meReleasingFences);
        afterMe[0] = afterMeFence;
        for (final TwoStepFlowProcessor proc : riskProcessors) {
            proc.setStep2InboundFence(afterMeFence);
        }

        // 4. Results processor (E) after all ME shards (+ Journal when enabled)
        final IFence resultsInboundFence;
        if (journalProcessor != null) {
            final IFence[] deps = new IFence[meCount + 1];
            System.arraycopy(meReleasingFences, 0, deps, 0, meCount);
            deps[meCount] = journalProcessor.getReleasingFence();
            resultsInboundFence = new AggregatingMinFence(deps);
        } else {
            resultsInboundFence = afterMeFence;
        }

        final SimpleFlowProcessor resultsProcessor = new SimpleFlowProcessor(
                new ResultsStageHandler(
                        resultsConsumer,
                        riskCount,
                        meRouter,
                        orderCommands,
                        r1ResultCodes,
                        r1BinaryEvents,
                        meResultCodes,
                        meEvents,
                        meMarketData,
                        mePrice,
                        meReserveBidPrice),
                resultsInboundFence,
                config);
        processors.add(resultsProcessor);

        // 5. Gating fence covers all R2 releasing fences + E (transitively covering J, R1, ME)
        final IFence[] gatingFences = new IFence[riskCount + 1];
        System.arraycopy(r2ReleasingFences, 0, gatingFences, 0, riskCount);
        gatingFences[riskCount] = resultsProcessor.getReleasingFence();
        final IFence runtimeReleasingFence = new AggregatingMinFence(gatingFences);

        return new IFlowProcessorsFactory.ProcessorsChain(processors, runtimeReleasingFence);
    }

    @Override
    public void attachApi(final ExchangeApi api) {
        this.api = Objects.requireNonNull(api, "api");
        revelator.terminationFuture().whenComplete((_, err) -> {
            if (err != null) {
                final Throwable cause = (err instanceof CompletionException && err.getCause() != null)
                        ? err.getCause()
                        : err;
                api.failPendingPromises(cause);
            }
        });
    }

    @Override
    public int getBufferSize() {
        return logicalRingBufferSize;
    }

    @Override
    public long publish(final ObjLongConsumer<OrderCommand> translator) {
        return publishSingle(translator, null, null);
    }

    @Override
    public <T> long publish(final BiConsumer<OrderCommand, T> translator, final T arg) {
        return publishSingle(null, translator, arg);
    }

    private <T> long publishSingle(final ObjLongConsumer<OrderCommand> sequenced,
                                   final BiConsumer<OrderCommand, T> translator, final T arg) {
        publishLock.lock();
        try {
            ensureAccepting();
            final long seq = nextCommandSeq;
            if (publishLock.holdCount() > 1) {
                stageNested(1, (cmd, s, _) -> translate(cmd, s, sequenced, translator, arg), null);
                return seq;
            }
            nextCommandSeq = seq + 1L;
            boolean writing = false;
            try {
                stagingCmd.resetForReuse();
                translate(stagingCmd, seq, sequenced, translator, arg);
                writing = true;
                final long nowNs = System.nanoTime();
                revelator.publish(appendFrame(stagingCmd, nowNs, commandClock.read(nowNs)));
                if (deferredCommands != null) {
                    publishDeferred();
                }
            } catch (final Throwable ex) {
                cancelPublication(seq, seq + 1, writing, ex);
                throw ex;
            }
            return seq;
        } finally {
            publishLock.unlock();
        }
    }

    private static <T> void translate(final OrderCommand cmd, final long seq,
                                      final ObjLongConsumer<OrderCommand> sequenced,
                                      final BiConsumer<OrderCommand, T> translator, final T arg) {
        if (sequenced != null) {
            sequenced.accept(cmd, seq);
        } else {
            translator.accept(cmd, arg);
        }
    }

    @Override
    public void publishBatch(final int count,
                             final BatchTranslator translator,
                             final LongLongConsumer beforePublish) {
        if (count <= 0) {
            throw new IllegalArgumentException("count must be positive: " + count);
        }
        publishLock.lock();
        try {
            ensureAccepting();
            if (publishLock.holdCount() > 1) {
                stageNested(count, translator, beforePublish);
            } else {
                publishBatchLocked(count, translator, beforePublish);
            }
        } finally {
            publishLock.unlock();
        }
    }

    private void publishBatchLocked(final int count,
                                    final BatchTranslator translator,
                                    final LongLongConsumer beforePublish) {
        final long lowSeq = nextCommandSeq;
        final long endSeq = lowSeq + count;
        nextCommandSeq = endSeq;
        boolean writing = false;
        try {
            if (beforePublish != null) {
                beforePublish.accept(lowSeq, endSeq - 1);
            }
            final long nowNs = System.nanoTime();
            final long clockNs = commandClock.read(nowNs);
            long lastEnd = -1L;
            for (int i = 0; i < count; i++) {
                final long seq = lowSeq + i;
                stagingCmd.resetForReuse();
                translator.translate(stagingCmd, seq, i);
                writing = true;
                lastEnd = appendFrame(stagingCmd, nowNs, clockNs);
            }
            revelator.publish(lastEnd);
            if (deferredCommands != null) {
                publishDeferred();
            }
        } catch (final Throwable ex) {
            cancelPublication(lowSeq, endSeq, writing, ex);
            throw ex;
        }
    }

    /**
     * Copies the encoded orders into the ring as they are: the first long gets the service flags, the frame header the
     * time and the events group. No {@link OrderCommand} is filled or encoded.
     */
    @Override
    public void publishEncodedOrders(final long[] frames, final int offset, final int count) {
        OrderCommandFrame.checkEncodedOrders(frames, offset, count, logicalRingBufferSize);
        publishLock.lock();
        try {
            ensureAccepting();
            if (publishLock.holdCount() > 1) {
                stageNested(count, decoder(frames, offset), null);
            } else if (!commandGrouper.isGroupingEnabled()) {
                // a journal is replayed: commands keep their own groups, an encoded order has none
                publishBatchLocked(count, decoder(frames, offset), null);
            } else {
                copyEncodedOrders(frames, offset, count);
            }
        } finally {
            publishLock.unlock();
        }
    }

    private static BatchTranslator decoder(final long[] frames, final int offset) {
        return (cmd, seq, i) -> OrderCommandFrame.decode(frames, offset + i * OrderCommandFrame.PAYLOAD_LONGS, cmd);
    }

    private void copyEncodedOrders(final long[] frames, final int offset, final int count) {
        final long lowSeq = nextCommandSeq;
        final long endSeq = lowSeq + count;
        nextCommandSeq = endSeq;
        try {
            final long nowNs = System.nanoTime();
            final long clockNs = commandClock.read(nowNs);
            // the grouper reads only the command type of an order
            final OrderCommand cmd = stagingCmd;
            long lastEnd = -1L;
            for (int i = 0, src = offset; i < count; i++, src += OrderCommandFrame.PAYLOAD_LONGS) {
                final long meta = frames[src];
                cmd.command = OrderCommandFrame.commandType(meta);
                commandGrouper.group(cmd, nowNs);
                commandClock.stamp(cmd, clockNs, true);
                final long payload = revelator.claimSingleMessage(
                        OrderCommandFrame.PAYLOAD_LONGS, cmd.timestamp, cmd.eventsGroup, OrderCommandFrame.MSG_TYPE);
                revelator.writeLongData(payload, 0, OrderCommandFrame.withServiceFlags(meta, cmd.serviceFlags));
                revelator.writeLongData(payload, 1, frames, src + 1, OrderCommandFrame.PAYLOAD_LONGS - 1);
                lastEnd = payload + OrderCommandFrame.PAYLOAD_LONGS;
            }
            revelator.publish(lastEnd);
        } catch (final Throwable ex) {
            cancelPublication(lowSeq, endSeq, true, ex);
            throw ex;
        }
    }

    private long appendFrame(final OrderCommand cmd, final long nowNs, final long clockNs) {
        commandGrouper.group(cmd, nowNs);
        // after group(): a GROUPING_CONTROL command applies to itself, as in GroupingProcessor
        commandClock.stamp(cmd, clockNs, commandGrouper.isGroupingEnabled());
        // the header carries the time and the events group (Revelator checks that it fits into 56 bits)
        final long payload = revelator.claimSingleMessage(
                OrderCommandFrame.PAYLOAD_LONGS, cmd.timestamp, cmd.eventsGroup, OrderCommandFrame.MSG_TYPE);
        OrderCommandFrame.encode(revelator, payload, cmd);
        return payload + OrderCommandFrame.PAYLOAD_LONGS;
    }

    // The outer command owns the earlier ordinal even while its translator is still on the stack.
    // Run nested callbacks synchronously, but defer their ring writes until the outer publication is complete.
    private void stageNested(final int count, final BatchTranslator translator, final LongLongConsumer beforePublish) {
        if (deferredCommands == null) {
            deferredCommands = new ArrayList<>();
        }
        final int start = deferredCommands.size();
        final long lowSeq = nextCommandSeq;
        final long endSeq = lowSeq + count;
        nextCommandSeq = endSeq;
        try {
            for (int i = 0; i < count; i++) {
                final OrderCommand cmd = new OrderCommand();
                cmd.resetForReuse();
                deferredCommands.add(cmd);
            }
            if (beforePublish != null) {
                beforePublish.accept(lowSeq, endSeq - 1);
            }
            for (int i = 0; i < count; i++) {
                translator.translate(deferredCommands.get(start + i), lowSeq + i, i);
            }
        } catch (final Throwable ex) {
            deferredCommands.subList(start, deferredCommands.size()).clear();
            cancelPublication(lowSeq, endSeq, false, ex);
            throw ex;
        }
    }

    private void publishDeferred() {
        final long nowNs = System.nanoTime();
        final long clockNs = commandClock.read(nowNs);
        for (final OrderCommand cmd : deferredCommands) {
            revelator.publish(appendFrame(cmd, nowNs, clockNs));
        }
        deferredCommands = null;
    }

    private void cancelPublication(final long lowSeq, final long endSeq, final boolean writing, final Throwable failure) {
        // A partially written batch or already returned nested sequences cannot be rolled back independently.
        if ((writing || nextCommandSeq != endSeq) && revelator.state() == Revelator.State.RUNNING) {
            revelator.abort(failure);
        }
        nextCommandSeq = lowSeq;
        if (publishLock.holdCount() == 1) {
            deferredCommands = null;
        }
    }

    private void ensureAccepting() {
        if (!acceptingCommands) {
            throw new IllegalStateException("Exchange pipeline is not accepting commands");
        }
    }

    @Override
    public void start() {
        log.debug("Starting revelator...");
        revelator.start();
    }

    @Override
    public void shutdown(final long timeout, final TimeUnit timeUnit) {
        final long timeoutNs = timeout < 0
                ? MAX_SHUTDOWN_TIMEOUT_NS
                : Math.min(Math.max(1L, timeUnit.toNanos(timeout)), MAX_SHUTDOWN_TIMEOUT_NS);
        final long deadline = System.nanoTime() + timeoutNs;
        acceptingCommands = false;

        try {
            // Let the admitted producer finish its last publication before sending the stop frame.
            if (!publishLock.tryLock(timeoutNs)) {
                throw new TimeoutException("publisher did not finish before the shutdown deadline");
            }
            final CompletableFuture<Void> stopped;
            try {
                final long remaining = deadline - System.nanoTime();
                if (remaining <= 0) {
                    throw new TimeoutException("shutdown deadline elapsed before drain");
                }
                stopped = revelator.stopAsync(Duration.ofNanos(remaining));
            } finally {
                publishLock.unlock();
            }
            stopped.get(Math.max(0L, deadline - System.nanoTime()), TimeUnit.NANOSECONDS);
            log.info("Revelator stopped");
        } catch (final TimeoutException ex) {
            revelator.abort(ex);
            throw new IllegalStateException("Timed out stopping revelator", ex);
        } catch (final InterruptedException ex) {
            Thread.currentThread().interrupt();
            revelator.abort(ex);
            throw new IllegalStateException("Interrupted while stopping revelator", ex);
        } catch (final ExecutionException ex) {
            final Throwable cause = ex.getCause() != null ? ex.getCause() : ex;
            revelator.abort(cause);
            throw new IllegalStateException("Could not stop revelator gracefully. Not all events may be executed.", cause);
        }
    }

    private static WaitStrategy mapWaitStrategy(final CoreWaitStrategy coreWaitStrategy) {
        if (coreWaitStrategy == null) {
            return WaitStrategy.BUSY_SPIN;
        }
        return switch (coreWaitStrategy) {
            case BUSY_SPIN, SECOND_STEP_NO_WAIT -> WaitStrategy.BUSY_SPIN;
            case YIELDING -> WaitStrategy.YIELDING;
            case BLOCKING -> WaitStrategy.BLOCKING;
        };
    }

    private static CommandResultCode mergeR1BinaryCommandResult(
            final ObjectColumn<CommandResultCode>[] r1ResultCodes,
            final long frameOrdinal) {
        for (final ObjectColumn<CommandResultCode> col : r1ResultCodes) {
            final CommandResultCode code = col.get(frameOrdinal);
            if (code != null && code != CommandResultCode.NEW && code != CommandResultCode.VALID_FOR_MATCHING_ENGINE) {
                return code;
            }
        }
        return CommandResultCode.VALID_FOR_MATCHING_ENGINE;
    }

    private static CommandResultCode mergeMeBinaryCommandResult(
            final ObjectColumn<CommandResultCode>[] meResultCodes,
            final long frameOrdinal) {
        for (final ObjectColumn<CommandResultCode> col : meResultCodes) {
            final CommandResultCode code = col.get(frameOrdinal);
            if (code != null && code != CommandResultCode.NEW && code != CommandResultCode.VALID_FOR_MATCHING_ENGINE) {
                return code;
            }
        }
        return CommandResultCode.VALID_FOR_MATCHING_ENGINE;
    }

    private static CommandResultCode mergePersistResult(
            final ObjectColumn<CommandResultCode>[] resultCodes,
            final long frameOrdinal,
            final CommandResultCode expectedSuccess) {
        for (final ObjectColumn<CommandResultCode> col : resultCodes) {
            final CommandResultCode code = col.get(frameOrdinal);
            if (code != null && code != expectedSuccess) {
                return code;
            }
        }
        return expectedSuccess;
    }

    private static MatcherTradeEvent collectAndClearBinaryEvents(
            final ObjectColumn<MatcherTradeEvent>[] r1BinaryEvents,
            final ObjectColumn<MatcherTradeEvent>[] meEvents,
            final long frameOrdinal) {
        MatcherTradeEvent head = null;
        MatcherTradeEvent tail = null;
        for (final ObjectColumn<MatcherTradeEvent> col : r1BinaryEvents) {
            final MatcherTradeEvent chain = col.getAndClear(frameOrdinal);
            if (chain != null) {
                if (head == null) {
                    head = chain;
                } else {
                    tail.nextEvent = chain;
                }
                tail = chain;
                while (tail.nextEvent != null) {
                    tail = tail.nextEvent;
                }
            }
        }
        for (final ObjectColumn<MatcherTradeEvent> col : meEvents) {
            final MatcherTradeEvent chain = col.getAndClear(frameOrdinal);
            if (chain != null) {
                if (head == null) {
                    head = chain;
                } else {
                    tail.nextEvent = chain;
                }
                tail = chain;
                while (tail.nextEvent != null) {
                    tail = tail.nextEvent;
                }
            }
        }
        return head;
    }

    // ---- Stage handlers ----

    // written by the journal thread on every command
    private abstract static class JournalState extends LhsPad {
        long nextOrdinal;
        boolean pending;
    }

    private abstract static class JournalRhsPad extends JournalState {
        long p17, p18, p19, p20, p21, p22, p23, p24, p25, p26, p27, p28, p29, p30, p31, p32;
    }

    private static final class JournalHandler extends JournalRhsPad implements SimpleOrdinalMessageHandler {

        private final ISerializationProcessor serializationProcessor;
        private final OrderCommand cmd = new StageCommand();

        JournalHandler(final ISerializationProcessor serializationProcessor) {
            this.serializationProcessor = serializationProcessor;
        }

        @Override
        public void handleMessage(final Ring buffer,
                                  final int index,
                                  final int msgSize,
                                  final long timestamp,
                                  final long globalOffset,
                                  final long correlationId,
                                  final byte msgType,
                                  final long frameOrdinal) {
            // Revelator reports the batch end separately. Keep its last command until we know its eob flag.
            if (pending) {
                write(nextOrdinal - 1, false);
            }
            OrderCommandFrame.decodeInto(buffer, index, timestamp, correlationId, cmd);
            nextOrdinal = frameOrdinal + 1;
            pending = true;
        }

        @Override
        public void onBatchEnd() {
            if (pending) {
                write(nextOrdinal - 1, true);
                pending = false;
            }
        }

        @Override
        public void onShutdown() {
            cmd.resetForReuse();
            cmd.command = OrderCommandType.SHUTDOWN_SIGNAL;
            write(nextOrdinal, true);
        }

        private void write(final long ordinal, final boolean endOfBatch) {
            try {
                serializationProcessor.writeToJournal(cmd, ordinal, endOfBatch);
            } catch (final IOException ex) {
                throw new UncheckedIOException("Failed to write command to journal at seq=" + ordinal, ex);
            }
        }
    }

    private static final class RiskTwoStepHandler implements TwoStepMessageHandler {

        private final int shardId;
        private final SymbolShardRouter meRouter;
        private final RiskEngine riskEngine;
        private final OrderCommand[] orderCommands;
        private final int orderCommandsMask;
        private final ObjectColumn<CommandResultCode> r1Result;
        private final ObjectColumn<MatcherTradeEvent> r1BinaryEvents;
        private final ObjectColumn<CommandResultCode>[] meResultCodes;
        private final LongColumn[] mePrice;
        private final LongColumn[] meReserveBidPrice;

        private final OrderCommand r1Cmd = new StageCommand();
        private final OrderCommand r2Cmd = new StageCommand();
        private long currentGroup = 0L;

        RiskTwoStepHandler(final int shardId,
                           final SymbolShardRouter meRouter,
                           final RiskEngine riskEngine,
                           final OrderCommand[] orderCommands,
                           final ObjectColumn<CommandResultCode> r1Result,
                           final ObjectColumn<MatcherTradeEvent> r1BinaryEvents,
                           final ObjectColumn<CommandResultCode>[] meResultCodes,
                           final LongColumn[] mePrice,
                           final LongColumn[] meReserveBidPrice) {
            this.shardId = shardId;
            this.meRouter = meRouter;
            this.riskEngine = riskEngine;
            this.orderCommands = orderCommands;
            this.orderCommandsMask = orderCommands.length - 1;
            this.r1Result = r1Result;
            this.r1BinaryEvents = r1BinaryEvents;
            this.meResultCodes = meResultCodes;
            this.mePrice = mePrice;
            this.meReserveBidPrice = meReserveBidPrice;
        }

        @Override
        public boolean isStep2Boundary(final Ring buffer,
                                       final int index,
                                       final int msgSize,
                                       final long timestamp,
                                       final long globalOffset,
                                       final long correlationId,
                                       final byte msgType,
                                       final long frameOrdinal) {
            final long eventsGroup = correlationId;
            if (eventsGroup != currentGroup) {
                currentGroup = eventsGroup;
                return true;
            }
            return false;
        }

        @Override
        public boolean handleStep1(final Ring buffer,
                                   final int index,
                                   final int msgSize,
                                   final long timestamp,
                                   final long globalOffset,
                                   final long correlationId,
                                   final byte msgType,
                                   final long frameOrdinal) {
            final OrderCommandType cmdType = OrderCommandFrame.readCommandType(buffer, index);
            switch (cmdType) {
                // Orders: the shard of the user decodes the frame into the shared command of its ordinal, the only
                // decoding ME, R2 and E get. ME waits for every R1 shard, so it sees what any of them wrote.
                case PLACE_ORDER -> {
                    if (!riskEngine.uidForThisHandler(
                            OrderCommandFrame.readUidHi(buffer, index),
                            OrderCommandFrame.readUidLo(buffer, index))) {
                        return false;
                    }
                    final OrderCommand cmd = orderCommands[(int) frameOrdinal & orderCommandsMask];
                    OrderCommandFrame.decodeInto(buffer, index, timestamp, correlationId, cmd);
                    return riskEngine.preProcessCommand(frameOrdinal, cmd);
                }
                case MOVE_ORDER, CANCEL_ORDER, REDUCE_ORDER -> {
                    if (riskEngine.uidForThisHandler(
                            OrderCommandFrame.readUidHi(buffer, index),
                            OrderCommandFrame.readUidLo(buffer, index))) {
                        OrderCommandFrame.decodeInto(buffer, index, timestamp, correlationId,
                                orderCommands[(int) frameOrdinal & orderCommandsMask]);
                    }
                    return false;
                }
                case ORDER_BOOK_REQUEST, NOP, GROUPING_CONTROL -> {
                    return false;
                }
                case ADD_USER, BALANCE_ADJUSTMENT, SUSPEND_USER, RESUME_USER, REMOVE_USER -> {
                    if (!riskEngine.uidForThisHandler(
                            OrderCommandFrame.readUidHi(buffer, index),
                            OrderCommandFrame.readUidLo(buffer, index))) {
                        return false;
                    }
                    OrderCommandFrame.decodeInto(buffer, index, timestamp, correlationId, r1Cmd);
                    final boolean forced = riskEngine.preProcessCommand(frameOrdinal, r1Cmd);
                    r1Result.set(frameOrdinal, r1Cmd.resultCode);
                    return forced;
                }
                case BINARY_DATA_COMMAND -> {
                    OrderCommandFrame.decodeInto(buffer, index, timestamp, correlationId, r1Cmd);
                    final boolean forced = riskEngine.preProcessCommand(frameOrdinal, r1Cmd);
                    if (r1Cmd.symbol == -1) {
                        r1Result.set(frameOrdinal, r1Cmd.resultCode);
                    }
                    return forced;
                }
                case BINARY_DATA_QUERY -> {
                    OrderCommandFrame.decodeInto(buffer, index, timestamp, correlationId, r1Cmd);
                    final boolean forced = riskEngine.preProcessCommand(frameOrdinal, r1Cmd);
                    if (r1Cmd.symbol == -1) {
                        r1BinaryEvents.set(frameOrdinal, r1Cmd.matcherEvent);
                    }
                    return forced;
                }
                case PERSIST_STATE_RISK -> {
                    OrderCommandFrame.decodeInto(buffer, index, timestamp, correlationId, r1Cmd);
                    final boolean forced = riskEngine.preProcessCommand(frameOrdinal, r1Cmd);
                    r1Result.set(frameOrdinal, r1Cmd.resultCode);
                    return forced;
                }
                case PERSIST_STATE_MATCHING, RESET -> {
                    OrderCommandFrame.decodeInto(buffer, index, timestamp, correlationId, r1Cmd);
                    final boolean forced = riskEngine.preProcessCommand(frameOrdinal, r1Cmd);
                    if (shardId == 0) {
                        r1Result.set(frameOrdinal, r1Cmd.resultCode);
                    }
                    return forced;
                }
                default -> {
                    OrderCommandFrame.decodeInto(buffer, index, timestamp, correlationId, r1Cmd);
                    return riskEngine.preProcessCommand(frameOrdinal, r1Cmd);
                }
            }
        }

        @Override
        public void handleStep2(final Ring buffer,
                                final int index,
                                final int msgSize,
                                final long timestamp,
                                final long globalOffset,
                                final long correlationId,
                                final byte msgType,
                                final long frameOrdinal) {
            final OrderCommandType cmdType = OrderCommandFrame.readCommandType(buffer, index);
            switch (cmdType) {
                case PLACE_ORDER, CANCEL_ORDER, MOVE_ORDER, REDUCE_ORDER -> {
                    // every shard: trades settle makers of all users; E reads the same command concurrently
                    final OrderCommand cmd = orderCommands[(int) frameOrdinal & orderCommandsMask];
                    if (cmd.matcherEvent != null || cmd.marketData != null) {
                        riskEngine.handlerRiskRelease(frameOrdinal, cmd);
                    }
                }
                case ORDER_BOOK_REQUEST -> {
                    final int m = meRouter.shardOf(OrderCommandFrame.readSymbol(buffer, index));
                    final CommandResultCode res = meResultCodes[m].get(frameOrdinal);
                    if (res != CommandResultCode.SUCCESS) {
                        return;
                    }
                    OrderCommandFrame.decodeInto(buffer, index, timestamp, correlationId, r2Cmd);
                    r2Cmd.resultCode = res;
                    r2Cmd.price = mePrice[m].get(frameOrdinal);
                    r2Cmd.reserveBidPrice = meReserveBidPrice[m].get(frameOrdinal);
                    riskEngine.handlerRiskRelease(frameOrdinal, r2Cmd);
                }
                case BINARY_DATA_COMMAND -> {
                    if (OrderCommandFrame.readSymbol(buffer, index) == -1) {
                        OrderCommandFrame.decodeInto(buffer, index, timestamp, correlationId, r2Cmd);
                        r2Cmd.resultCode = mergeMeBinaryCommandResult(meResultCodes, frameOrdinal);
                        riskEngine.handlerRiskRelease(frameOrdinal, r2Cmd);
                    }
                }
                default -> {
                    // Nothing for R2 to release
                }
            }
        }
    }

    private static final class MatchingEngineHandler implements SimpleOrdinalMessageHandler {

        private final int shardId;
        private final long symbolOwnerMask;
        private final long symbolFastModC;
        private final long symbolFastModLimit;
        private final long symbolShardOffset;
        private final MatchingEngineRouter mer;
        private final OrderCommand[] orderCommands;
        private final int orderCommandsMask;
        private final ObjectColumn<CommandResultCode>[] r1ResultCodes;
        private final ObjectColumn<CommandResultCode> meResult;
        private final ObjectColumn<MatcherTradeEvent> meEv;
        private final ObjectColumn<L2MarketData> meMd;
        private final LongColumn mePr;
        private final LongColumn meResBid;

        private final OrderCommand meCmd = new StageCommand();

        MatchingEngineHandler(final int shardId,
                              final MatchingEngineRouter mer,
                              final OrderCommand[] orderCommands,
                              final ObjectColumn<CommandResultCode>[] r1ResultCodes,
                              final ObjectColumn<CommandResultCode> meResult,
                              final ObjectColumn<MatcherTradeEvent> meEv,
                              final ObjectColumn<L2MarketData> meMd,
                              final LongColumn mePr,
                              final LongColumn meResBid) {
            this.shardId = shardId;
            this.symbolOwnerMask = mer.getSymbolOwnerMask();
            this.symbolFastModC = mer.getSymbolFastModC();
            this.symbolFastModLimit = this.symbolFastModC - 1L;
            this.symbolShardOffset = mer.getSymbolShardOffset();
            this.mer = mer;
            this.orderCommands = orderCommands;
            this.orderCommandsMask = orderCommands.length - 1;
            this.r1ResultCodes = r1ResultCodes;
            this.meResult = meResult;
            this.meEv = meEv;
            this.meMd = meMd;
            this.mePr = mePr;
            this.meResBid = meResBid;
        }

        @Override
        public void handleMessage(final Ring buffer,
                                  final int index,
                                  final int msgSize,
                                  final long timestamp,
                                  final long globalOffset,
                                  final long correlationId,
                                  final byte msgType,
                                  final long frameOrdinal) {
            final OrderCommandType cmdType = OrderCommandFrame.readCommandType(buffer, index);
            switch (cmdType) {
                case PLACE_ORDER, CANCEL_ORDER, MOVE_ORDER, REDUCE_ORDER -> {
                    // decoded by R1 (with its risk check result for PLACE); results stay in the command for R2 and E
                    if (symbolOwnerMask == -1L || ownsSymbol(OrderCommandFrame.readSymbol(buffer, index))) {
                        mer.processOrder(frameOrdinal, orderCommands[(int) frameOrdinal & orderCommandsMask]);
                    }
                }
                case ORDER_BOOK_REQUEST -> {
                    if (symbolOwnerMask != -1L && !ownsSymbol(OrderCommandFrame.readSymbol(buffer, index))) {
                        return;
                    }
                    OrderCommandFrame.decodeInto(buffer, index, timestamp, correlationId, meCmd);
                    mer.processOrder(frameOrdinal, meCmd);
                    meResult.set(frameOrdinal, meCmd.resultCode);
                    meMd.set(frameOrdinal, meCmd.marketData);
                    mePr.set(frameOrdinal, meCmd.price);
                    meResBid.set(frameOrdinal, meCmd.reserveBidPrice);
                }
                case BINARY_DATA_COMMAND -> {
                    OrderCommandFrame.decodeInto(buffer, index, timestamp, correlationId, meCmd);
                    if (meCmd.symbol == -1) {
                        meCmd.resultCode = mergeR1BinaryCommandResult(r1ResultCodes, frameOrdinal);
                    }
                    mer.processOrder(frameOrdinal, meCmd);
                    meResult.set(frameOrdinal, meCmd.resultCode);
                }
                case BINARY_DATA_QUERY -> {
                    OrderCommandFrame.decodeInto(buffer, index, timestamp, correlationId, meCmd);
                    mer.processOrder(frameOrdinal, meCmd);
                    if (shardId == 0) {
                        meResult.set(frameOrdinal, meCmd.resultCode);
                    }
                    if (meCmd.symbol == -1) {
                        meEv.set(frameOrdinal, meCmd.matcherEvent);
                    }
                }
                case PERSIST_STATE_MATCHING -> {
                    OrderCommandFrame.decodeInto(buffer, index, timestamp, correlationId, meCmd);
                    mer.processOrder(frameOrdinal, meCmd);
                    meResult.set(frameOrdinal, meCmd.resultCode);
                }
                case RESET -> {
                    OrderCommandFrame.decodeInto(buffer, index, timestamp, correlationId, meCmd);
                    mer.processOrder(frameOrdinal, meCmd);
                    if (shardId == 0) {
                        meResult.set(frameOrdinal, meCmd.resultCode);
                    }
                }
                case NOP -> {
                    if (shardId == 0) {
                        meResult.set(frameOrdinal, CommandResultCode.SUCCESS);
                    }
                }
                default -> {
                    // User management, PERSIST_STATE_RISK, GROUPING_CONTROL: skipped by ME
                }
            }
        }

        private boolean ownsSymbol(final int symbol) {
            final long mask = this.symbolOwnerMask;
            if (mask != 0L) {
                return ((mask >>> symbol) & 1L) != 0L;
            }
            return Long.compareUnsigned((Integer.toUnsignedLong(symbol) + symbolShardOffset) * symbolFastModC, symbolFastModLimit) <= 0;
        }
    }

    private final class ResultsStageHandler implements SimpleOrdinalMessageHandler {

        private final ResultsHandler resultsHandler;
        private final int riskCount;
        private final SymbolShardRouter meRouter;
        private final OrderCommand[] orderCommands;
        private final int orderCommandsMask;
        private final ObjectColumn<CommandResultCode>[] r1ResultCodes;
        private final ObjectColumn<MatcherTradeEvent>[] r1BinaryEvents;
        private final ObjectColumn<CommandResultCode>[] meResultCodes;
        private final ObjectColumn<MatcherTradeEvent>[] meEvents;
        private final ObjectColumn<L2MarketData>[] meMarketData;
        private final LongColumn[] mePrice;
        private final LongColumn[] meReserveBidPrice;

        private final OrderCommand eCmd = new StageCommand();

        ResultsStageHandler(final ObjLongConsumer<OrderCommand> resultsConsumer,
                            final int riskCount,
                            final SymbolShardRouter meRouter,
                            final OrderCommand[] orderCommands,
                            final ObjectColumn<CommandResultCode>[] r1ResultCodes,
                            final ObjectColumn<MatcherTradeEvent>[] r1BinaryEvents,
                            final ObjectColumn<CommandResultCode>[] meResultCodes,
                            final ObjectColumn<MatcherTradeEvent>[] meEvents,
                            final ObjectColumn<L2MarketData>[] meMarketData,
                            final LongColumn[] mePrice,
                            final LongColumn[] meReserveBidPrice) {
            this.resultsHandler = new ResultsHandler(resultsConsumer);
            this.riskCount = riskCount;
            this.meRouter = meRouter;
            this.orderCommands = orderCommands;
            this.orderCommandsMask = orderCommands.length - 1;
            this.r1ResultCodes = r1ResultCodes;
            this.r1BinaryEvents = r1BinaryEvents;
            this.meResultCodes = meResultCodes;
            this.meEvents = meEvents;
            this.meMarketData = meMarketData;
            this.mePrice = mePrice;
            this.meReserveBidPrice = meReserveBidPrice;
        }

        @Override
        public void handleMessage(final Ring buffer,
                                  final int index,
                                  final int msgSize,
                                  final long timestamp,
                                  final long globalOffset,
                                  final long correlationId,
                                  final byte msgType,
                                  final long frameOrdinal) {
            final OrderCommand cmd = switch (OrderCommandFrame.readCommandType(buffer, index)) {
                // R2 shards read the same command concurrently
                case PLACE_ORDER, CANCEL_ORDER, MOVE_ORDER, REDUCE_ORDER ->
                        orderCommands[(int) frameOrdinal & orderCommandsMask];
                default -> decodeWithResults(buffer, index, timestamp, correlationId, frameOrdinal);
            };

            resultsHandler.onEvent(cmd, frameOrdinal, false);
            final ExchangeApi currentApi = api;
            if (currentApi != null) {
                currentApi.processResult(frameOrdinal, cmd);
            }
            IExchangePipeline.releaseLargeResponse(cmd);
        }

        private OrderCommand decodeWithResults(final Ring buffer,
                                               final int index,
                                               final long timestamp,
                                               final long correlationId,
                                               final long frameOrdinal) {
            OrderCommandFrame.decodeInto(buffer, index, timestamp, correlationId, eCmd);
            switch (eCmd.command) {
                case ORDER_BOOK_REQUEST -> {
                    final int m = meRouter.shardOf(eCmd.symbol);
                    eCmd.resultCode = meResultCodes[m].get(frameOrdinal);
                    eCmd.price = mePrice[m].get(frameOrdinal);
                    eCmd.reserveBidPrice = meReserveBidPrice[m].get(frameOrdinal);
                    // R2 reads only best prices on ORDER_BOOK_REQUEST, so E can safely clear the snapshot reference.
                    eCmd.marketData = meMarketData[m].getAndClear(frameOrdinal);
                }
                case ADD_USER, BALANCE_ADJUSTMENT, SUSPEND_USER, RESUME_USER, REMOVE_USER -> {
                    final int r = riskCount == 1 ? 0 : Sharding.uidShardForCount(eCmd.uidHi, eCmd.uidLo, riskCount);
                    eCmd.resultCode = r1ResultCodes[r].get(frameOrdinal);
                }
                case BINARY_DATA_COMMAND -> {
                    eCmd.resultCode = mergeMeBinaryCommandResult(meResultCodes, frameOrdinal);
                }
                case BINARY_DATA_QUERY -> {
                    eCmd.resultCode = meResultCodes[0].get(frameOrdinal);
                    if (eCmd.symbol == -1) {
                        eCmd.matcherEvent = collectAndClearBinaryEvents(r1BinaryEvents, meEvents, frameOrdinal);
                    }
                }
                case PERSIST_STATE_MATCHING -> {
                    eCmd.resultCode = mergePersistResult(meResultCodes, frameOrdinal, CommandResultCode.ACCEPTED);
                }
                case PERSIST_STATE_RISK -> {
                    eCmd.resultCode = mergePersistResult(r1ResultCodes, frameOrdinal, CommandResultCode.SUCCESS);
                }
                case NOP, RESET -> {
                    eCmd.resultCode = meResultCodes[0].get(frameOrdinal);
                }
                case GROUPING_CONTROL -> {
                    eCmd.resultCode = CommandResultCode.SUCCESS;
                }
                default -> {
                    // leave NEW
                }
            }
            return eCmd;
        }
    }
}
