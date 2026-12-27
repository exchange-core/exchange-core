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
package exchange.core2.tests.integration;

import exchange.core2.core.ExchangeApi;
import exchange.core2.core.ExchangeCore;
import exchange.core2.core.common.api.ApiAddUser;
import exchange.core2.core.common.api.ApiAdjustUserBalance;
import exchange.core2.core.common.api.ApiBinaryDataCommand;
import exchange.core2.core.common.api.ApiNop;
import exchange.core2.core.common.api.binary.BatchAddSymbolsCommand;
import exchange.core2.core.common.api.reports.StateHashReportQuery;
import exchange.core2.core.common.cmd.CommandResultCode;
import exchange.core2.core.common.cmd.OrderCommand;
import exchange.core2.core.common.cmd.OrderCommandType;
import exchange.core2.core.common.config.ExchangeConfiguration;
import exchange.core2.core.common.config.PerformanceConfiguration;
import exchange.core2.core.common.config.PipelineType;
import exchange.core2.core.common.config.PublisherThreads;
import exchange.core2.core.common.config.SerializationConfiguration;
import exchange.core2.core.processors.journaling.DummySerializationProcessor;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.ForkJoinPool;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.ObjLongConsumer;

import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Timeout(15)
class RevelatorIngressIntegrationTest {

    private static final int RING_SIZE = 64;
    private static final ApiNop NOP = ApiNop.builder().build();
    private static final ApiAddUser USER = new ApiAddUser(new UUID(0L, 7L));

    private static ExchangeCore start(final PipelineType type, final SerializationConfiguration serialization,
                                      final ObjLongConsumer<OrderCommand> results) {
        return start(type, PublisherThreads.defaultFromSystemProperty(), serialization, results);
    }

    private static ExchangeCore start(final PipelineType type, final PublisherThreads publisherThreads,
                                      final SerializationConfiguration serialization,
                                      final ObjLongConsumer<OrderCommand> results) {
        final var performance = PerformanceConfiguration.baseBuilder()
                .pipelineType(type).publisherThreads(publisherThreads).ringBufferSize(RING_SIZE).msgsInGroupLimit(4).build();
        final var cfg = ExchangeConfiguration.defaultBuilder()
                .performanceCfg(performance).serializationCfg(serialization).build();
        final var core = ExchangeCore.builder().exchangeConfiguration(cfg).resultsConsumer(results).build();
        core.startup();
        return core;
    }

    @Test
    void synchronousBatchKeepsParallelStreamOrderBeforeTheBarrier() throws Exception {
        final List<OrderCommandType> trace = new ArrayList<>();
        final var core = start(PipelineType.REVELATOR, PublisherThreads.ONE, SerializationConfiguration.DEFAULT,
                (cmd, seq) -> trace.add(cmd.command));
        // Split the stream on a single worker so an unordered traversal cannot race the publisher.
        try (var pool = new ForkJoinPool(1)) {
            final var commands = List.of(USER, new ApiAdjustUserBalance(USER.uid, 1, 100, 1));
            pool.submit(() -> core.getApi().submitCommandsSync(commands.parallelStream())).get(3, SECONDS);
            assertEquals(List.of(OrderCommandType.ADD_USER, OrderCommandType.BALANCE_ADJUSTMENT, OrderCommandType.NOP), trace);
        } finally {
            core.shutdown(2, SECONDS);
        }
    }

    @Test
    void nestedSingleAndBatchPublicationsKeepTheirOrdinalAndResponse() throws Exception {
        verifyNestedPublications(PipelineType.DISRUPTOR);
        verifyNestedPublications(PipelineType.DISRUPTOR_SINGLE);
        verifyNestedPublications(PipelineType.REVELATOR);
    }

    private void verifyNestedPublications(PipelineType type) throws Exception {
        final List<OrderCommandType> trace = new ArrayList<>();
        final var core = start(type, SerializationConfiguration.DEFAULT, (c, s) -> trace.add(c.command));
        final ExchangeApi api = core.getApi();
        final var binary = new ApiBinaryDataCommand(5, new BatchAddSymbolsCommand(List.of()));
        final var reply = new AtomicReference<CompletableFuture<OrderCommand>>();
        try {
            api.groupingControl(0, 1, root -> {
                assertEquals(0, root);
                api.publishBinaryData(binary, last -> {
                    assertEquals(1, last);
                    reply.set(api.submitCommandAsyncFullResponse(USER));
                });
            });
            api.publishBinaryData(binary, last -> api.groupingControl(0, 1, seq -> assertEquals(last + 1, seq)));
            assertEquals(CommandResultCode.SUCCESS, api.submitCommandAsync(NOP).get(3, SECONDS));
            final OrderCommand user = reply.get().get(3, SECONDS);
            assertEquals(USER.uid, user.getUid());
            assertEquals(CommandResultCode.SUCCESS, user.resultCode);
            assertEquals(List.of(OrderCommandType.GROUPING_CONTROL, OrderCommandType.BINARY_DATA_COMMAND,
                    OrderCommandType.ADD_USER, OrderCommandType.BINARY_DATA_COMMAND,
                    OrderCommandType.GROUPING_CONTROL, OrderCommandType.NOP), trace);
        } finally {
            core.shutdown(2, SECONDS);
        }
    }

    @Test
    void nestedBurstLargerThanRingBecomesVisibleAfterOuterCallback() throws Exception {
        verifyNestedBurst(PipelineType.REVELATOR);
        verifyNestedBurst(PipelineType.DISRUPTOR_SINGLE);
    }

    private void verifyNestedBurst(PipelineType type) throws Exception {
        final var observed = new CountDownLatch(1);
        final var core = start(type, SerializationConfiguration.DEFAULT, (c, s) -> observed.countDown());
        final List<CompletableFuture<CommandResultCode>> replies = new ArrayList<>();
        try {
            core.getApi().groupingControl(0, 1, seq -> {
                for (int i = 0; i < 2 * RING_SIZE; i++) {
                    replies.add(core.getApi().submitCommandAsync(NOP));
                }
                assertEquals(1, observed.getCount());
                assertFalse(replies.getFirst().isDone());
            });
            for (final var reply : replies) {
                assertEquals(CommandResultCode.SUCCESS, reply.get(3, SECONDS));
            }
        } finally {
            core.shutdown(2, SECONDS);
        }
    }

    @Test
    void callbackFailureWithOutstandingNestedFutureFailsThatFuture() throws Exception {
        final var core = start(PipelineType.REVELATOR, SerializationConfiguration.DEFAULT, (c, s) -> {});
        final ExchangeApi api = core.getApi();
        final var nested = new AtomicReference<CompletableFuture<CommandResultCode>>();
        final var failure = new IllegalArgumentException("callback failed");
        // A failed translation without dependent commands leaves its ordinal available for a retry.
        assertSame(failure, assertThrows(IllegalArgumentException.class,
                () -> api.groupingControl(0, 1, seq -> { throw failure; })));
        assertEquals(CommandResultCode.SUCCESS, api.submitCommandAsync(NOP).get(3, SECONDS));
        assertSame(failure, assertThrows(IllegalArgumentException.class, () ->
                api.groupingControl(0, 1, seq -> {
                    nested.set(api.submitCommandAsync(USER));
                    throw failure;
                })));
        assertSame(failure, assertThrows(ExecutionException.class, () -> nested.get().get(3, SECONDS)).getCause());
        assertThrows(IllegalStateException.class, () -> core.shutdown(2, SECONDS));
    }

    @Test
    void journalCommitsBeforeAcknowledgementAndReceivesShutdown() throws Exception {
        verifyJournal(PipelineType.DISRUPTOR);
        verifyJournal(PipelineType.REVELATOR);
    }

    private void verifyJournal(PipelineType type) throws Exception {
        final class Journal extends DummySerializationProcessor {
            int writes;
            volatile int committed;
            long closedAt = -1;
            boolean contiguous = true;

            @Override
            public void writeToJournal(OrderCommand cmd, long seq, boolean eob) {
                if (cmd.command == OrderCommandType.SHUTDOWN_SIGNAL) {
                    closedAt = seq;
                } else {
                    contiguous &= writes == seq;
                    writes++;
                }
                if (eob) {
                    committed = writes;
                }
            }
        }
        final var journal = new Journal();
        final var serialization = SerializationConfiguration.builder()
                .enableJournaling(true).serializationProcessorFactory(c -> journal).build();
        final var core = start(type, serialization, (c, s) -> {});
        try {
            for (int i = 0; i < RING_SIZE * 2; i++) {
                core.getApi().submitCommand(NOP);
            }
            assertEquals(CommandResultCode.SUCCESS, core.getApi().submitCommandAsync(USER).get(3, SECONDS));
            assertEquals(RING_SIZE * 2 + 1, journal.committed);
        } finally {
            core.shutdown(2, SECONDS);
        }
        assertEquals(journal.committed, journal.closedAt);
        assertTrue(journal.contiguous);
    }

    @Test
    void journalFlushesAvailableBacklogInOneBatch() throws Exception {
        // Default SimpleFlowProcessor releaseEvery is 4096 longs (256 frames of 16 longs).
        // A backlog larger than 256 frames must still flush as one batch rather than splitting mid-batch.
        final int ringSize = 1024;
        final int backlog = 600;
        final var firstFlushEntered = new CountDownLatch(1);
        final var releaseFirstFlush = new CountDownLatch(1);
        final var backlogFlushes = new AtomicInteger();
        final var maxBacklogBatch = new AtomicInteger();
        final var committed = new AtomicInteger();
        final var acknowledgedBeforeCommit = new AtomicBoolean();

        final var journal = new DummySerializationProcessor() {
            int currentBatch;

            @Override
            public void writeToJournal(OrderCommand cmd, long seq, boolean eob) {
                if (cmd.command == OrderCommandType.SHUTDOWN_SIGNAL) {
                    return;
                }
                if (seq == 0) {
                    if (eob) {
                        committed.set(1);
                        firstFlushEntered.countDown();
                        try {
                            if (!releaseFirstFlush.await(5, SECONDS)) {
                                throw new IllegalStateException("timed out waiting for backlog");
                            }
                        } catch (InterruptedException ex) {
                            Thread.currentThread().interrupt();
                            throw new IllegalStateException("interrupted waiting for backlog", ex);
                        }
                    }
                    return;
                }
                currentBatch++;
                if (eob) {
                    backlogFlushes.incrementAndGet();
                    maxBacklogBatch.set(Math.max(maxBacklogBatch.get(), currentBatch));
                    currentBatch = 0;
                    committed.set((int) seq + 1);
                }
            }
        };

        final var performance = PerformanceConfiguration.baseBuilder()
                .pipelineType(PipelineType.REVELATOR)
                .ringBufferSize(ringSize)
                .msgsInGroupLimit(64)
                .build();
        final var serialization = SerializationConfiguration.builder()
                .enableJournaling(true)
                .serializationProcessorFactory(c -> journal)
                .build();
        final var cfg = ExchangeConfiguration.defaultBuilder()
                .performanceCfg(performance)
                .serializationCfg(serialization)
                .build();
        final var core = ExchangeCore.builder()
                .exchangeConfiguration(cfg)
                .resultsConsumer((cmd, seq) -> {
                    if (committed.get() <= seq) {
                        acknowledgedBeforeCommit.set(true);
                    }
                })
                .build();
        core.startup();
        try {
            core.getApi().submitCommand(NOP);
            assertTrue(firstFlushEntered.await(5, SECONDS));

            for (int i = 1; i < backlog; i++) {
                core.getApi().submitCommand(NOP);
            }
            final var last = core.getApi().submitCommandAsync(USER);
            assertFalse(last.isDone());

            releaseFirstFlush.countDown();
            assertEquals(CommandResultCode.SUCCESS, last.get(3, SECONDS));
            assertFalse(acknowledgedBeforeCommit.get());
            assertEquals(1 + backlog, committed.get());
            assertEquals(1, backlogFlushes.get());
            assertEquals(backlog, maxBacklogBatch.get());
        } finally {
            releaseFirstFlush.countDown();
            core.shutdown(2, SECONDS);
        }
    }

    @Test
    void decoderFailureOnlyFailsItsOwnRequest() throws Exception {
        for (PipelineType type : PipelineType.values()) {
            verifyDecoderFailure(type);
        }
    }

    private void verifyDecoderFailure(PipelineType type) throws Exception {
        final var core = start(type, SerializationConfiguration.DEFAULT, (c, s) -> {});
        try {
            final var failure = new IllegalArgumentException("malformed report");
            final var query = core.getApi().submitQueryAsync(new StateHashReportQuery(), 1, c -> { throw failure; });
            assertSame(failure, assertThrows(ExecutionException.class, () -> query.get(3, SECONDS)).getCause());
            assertEquals(CommandResultCode.SUCCESS, core.getApi().submitCommandAsync(USER).get(3, SECONDS));
        } finally {
            core.shutdown(2, SECONDS);
        }
    }

    @Test
    void shutdownDeadlineIncludesPublisherWaitingOnFullRing() throws Exception {
        final var release = new CountDownLatch(1);
        final var consumerEntered = new CountDownLatch(1);
        final var publisherEntered = new CountDownLatch(1);
        // shutdown runs in another thread while a publication waits: needs the lock (PublisherThreads.MANY)
        final var core = start(PipelineType.REVELATOR, PublisherThreads.MANY, SerializationConfiguration.DEFAULT, (c, s) -> {
            consumerEntered.countDown();
            try {
                release.await();
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
            }
        });
        try (var threads = Executors.newFixedThreadPool(2)) {
            try {
                core.getApi().submitCommand(NOP);
                assertTrue(consumerEntered.await(2, SECONDS));
                for (int i = 1; i < RING_SIZE; i++) {
                    core.getApi().submitCommand(NOP);
                }
                final var producer = threads.submit(() ->
                        core.getApi().groupingControl(0, 1, s -> publisherEntered.countDown()));
                assertTrue(publisherEntered.await(2, SECONDS));
                final var stop = threads.submit(() -> core.shutdown(50, MILLISECONDS));
                final var error = assertThrows(ExecutionException.class, () -> stop.get(2, SECONDS));
                assertInstanceOf(TimeoutException.class, error.getCause().getCause());
                assertThrows(ExecutionException.class, () -> producer.get(2, SECONDS));
                assertThrows(IllegalStateException.class, () -> core.getApi().submitCommand(NOP));
            } finally {
                release.countDown();
                core.shutdown(2, SECONDS);
            }
        }
    }
}
