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
import exchange.core2.core.common.BalanceAdjustmentType;
import exchange.core2.core.common.CoreSymbolSpecification;
import exchange.core2.core.common.CoreWaitStrategy;
import exchange.core2.core.common.L2MarketData;
import exchange.core2.core.common.MatcherTradeEvent;
import exchange.core2.core.common.OrderAction;
import exchange.core2.core.common.OrderType;
import exchange.core2.core.common.SymbolType;
import exchange.core2.core.common.api.ApiAddUser;
import exchange.core2.core.common.api.ApiAdjustUserBalance;
import exchange.core2.core.common.api.ApiCancelOrder;
import exchange.core2.core.common.api.ApiCommand;
import exchange.core2.core.common.api.ApiMoveOrder;
import exchange.core2.core.common.api.ApiNop;
import exchange.core2.core.common.api.ApiOrderBookRequest;
import exchange.core2.core.common.api.ApiPersistState;
import exchange.core2.core.common.api.ApiPlaceOrder;
import exchange.core2.core.common.api.ApiReduceOrder;
import exchange.core2.core.common.api.binary.BatchAddAccountsCommand;
import exchange.core2.core.common.api.binary.BatchAddSymbolsCommand;
import exchange.core2.core.common.api.binary.RemoveSymbolCommand;
import exchange.core2.core.common.api.reports.SingleUserReportQuery;
import exchange.core2.core.common.api.reports.SingleUserReportResult;
import exchange.core2.core.common.api.reports.StateHashReportQuery;
import exchange.core2.core.common.api.reports.TotalCurrencyBalanceReportQuery;
import exchange.core2.core.common.api.reports.TotalCurrencyBalanceReportResult;
import exchange.core2.core.common.cmd.CommandResultCode;
import exchange.core2.core.common.cmd.OrderCommand;
import exchange.core2.core.common.config.ExchangeConfiguration;
import exchange.core2.core.common.config.InitialStateConfiguration;
import exchange.core2.core.common.config.PerformanceConfiguration;
import exchange.core2.core.common.config.PipelineType;
import exchange.core2.core.common.config.PublisherThreads;
import exchange.core2.core.common.config.SerializationConfiguration;
import exchange.core2.core.orderbook.IOrderBook;
import exchange.core2.core.orderbook.OrderBookDirectImpl;
import exchange.core2.core.processors.journaling.DiskSerializationProcessor;
import exchange.core2.core.processors.journaling.DiskSerializationProcessorConfiguration;
import exchange.core2.core.processors.journaling.ISerializationProcessor;
import exchange.core2.core.processors.journaling.SnapshotDescriptor;
import exchange.core2.tests.util.ExchangeTestContainer;
import exchange.core2.tests.util.TestConstants;
import net.openhft.chronicle.bytes.BytesIn;
import net.openhft.chronicle.bytes.WriteBytesMarshallable;
import org.eclipse.collections.impl.map.mutable.primitive.IntLongHashMap;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class RevelatorPipelineIntegrationTest {

    private static final int CUR_USD = 100;
    private static final int CUR_BTC = 101;
    private static final int CUR_ETH = 102;

    // Symbols spread across ME shards (ids 40, 41, 42, 43 hit shards 0, 1, 2, 3)
    private static final CoreSymbolSpecification SYM_SPOT_0 = CoreSymbolSpecification.builder()
            .symbolId(40).type(SymbolType.CURRENCY_EXCHANGE_PAIR)
            .baseCurrency(CUR_BTC).quoteCurrency(CUR_USD)
            .baseScaleK(100).quoteScaleK(10).takerFee(5).makerFee(2).build();

    private static final CoreSymbolSpecification SYM_SPOT_1 = CoreSymbolSpecification.builder()
            .symbolId(41).type(SymbolType.CURRENCY_EXCHANGE_PAIR)
            .baseCurrency(CUR_ETH).quoteCurrency(CUR_USD)
            .baseScaleK(100).quoteScaleK(10).takerFee(4).makerFee(1).build();

    private static final CoreSymbolSpecification SYM_FUTURES_2 = CoreSymbolSpecification.builder()
            .symbolId(42).type(SymbolType.FUTURES_CONTRACT)
            .baseCurrency(CUR_BTC).quoteCurrency(CUR_USD)
            .baseScaleK(1).quoteScaleK(1).marginBuy(200).marginSell(250).takerFee(3).makerFee(1).build();

    private static final CoreSymbolSpecification SYM_REMOVABLE_3 = CoreSymbolSpecification.builder()
            .symbolId(43).type(SymbolType.CURRENCY_EXCHANGE_PAIR)
            .baseCurrency(CUR_ETH).quoteCurrency(CUR_USD)
            .baseScaleK(10).quoteScaleK(10).takerFee(2).makerFee(1).build();

    private record DifferentialTrace(
            List<CommandSnapshot> commandSnapshots,
            List<CommandResultCode> binaryResults,
            Map<UUID, SingleUserReportResult> userReports,
            TotalCurrencyBalanceReportResult totalBalances,
            int stateHash) {
    }

    private record CommandSnapshot(
            CommandResultCode resultCode,
            OrderAction action,
            long price,
            long reserveBidPrice,
            long orderTakerFee,
            long orderMakerFee,
            List<String> events,
            L2MarketData marketData) {

        static CommandSnapshot from(final OrderCommand cmd) {
            final List<String> evs = new ArrayList<>();
            for (MatcherTradeEvent e = cmd.matcherEvent; e != null; e = e.nextEvent) {
                evs.add(e.eventType + ":" + e.activeOrderCompleted + ":" + e.matchedOrderIdHi + ":" + e.matchedOrderIdLo
                        + ":" + e.matchedOrderUidHi + ":" + e.matchedOrderUidLo + ":" + e.matchedOrderCompleted
                        + ":" + e.price + ":" + e.size + ":" + e.bidderHoldPrice + ":" + e.getMatchedOrderMakerFee());
            }
            return new CommandSnapshot(
                    cmd.resultCode,
                    cmd.action,
                    cmd.price,
                    cmd.reserveBidPrice,
                    cmd.orderTakerFee,
                    cmd.orderMakerFee,
                    evs,
                    cmd.marketData == null ? null : cmd.marketData.copy());
        }
    }

    @Test
    @Timeout(30)
    void differentialParitySingleShard() throws Exception {
        verifyDifferentialParity(1, 1);
    }

    @Test
    @Timeout(30)
    void differentialParitySharded2Rx4M() throws Exception {
        verifyDifferentialParity(2, 4);
    }

    @Test
    @Timeout(30)
    void differentialParityShardedNonPow2() throws Exception {
        verifyDifferentialParity(3, 5);
        verifyDifferentialParity(6, 3);
        verifyDifferentialParity(3, 9);
    }

    private void verifyDifferentialParity(final int riskShards, final int meShards) throws Exception {
        final DifferentialTrace disruptorTrace = runDifferentialWorkload(PipelineType.DISRUPTOR, riskShards, meShards);
        final DifferentialTrace disruptorSingleTrace = runDifferentialWorkload(PipelineType.DISRUPTOR_SINGLE, riskShards, meShards);
        final DifferentialTrace revelatorTrace = runDifferentialWorkload(PipelineType.REVELATOR, riskShards, meShards);

        assertTracesEqual("DISRUPTOR vs DISRUPTOR_SINGLE (" + riskShards + "Rx" + meShards + "M)",
                disruptorTrace, disruptorSingleTrace);
        assertTracesEqual("DISRUPTOR vs REVELATOR (" + riskShards + "Rx" + meShards + "M)",
                disruptorTrace, revelatorTrace);
    }

    @Test
    @Timeout(30)
    void crossBackendSnapshotAndJournalRecoveryBothDirections(@TempDir final Path tempDir) throws Exception {
        // Direction 1: write snapshot + journal with DISRUPTOR, recover with REVELATOR
        verifyCrossBackendRecovery(tempDir.resolve("d2r"), PipelineType.DISRUPTOR, PipelineType.REVELATOR, 2, 2);

        // Direction 2: write snapshot + journal with REVELATOR, recover with DISRUPTOR
        verifyCrossBackendRecovery(tempDir.resolve("r2d"), PipelineType.REVELATOR, PipelineType.DISRUPTOR, 2, 2);

        // Non-power-of-two shards: 3R x 5M
        verifyCrossBackendRecovery(tempDir.resolve("r2d_3x5"), PipelineType.REVELATOR, PipelineType.DISRUPTOR, 3, 5);
    }

    @Test
    @Timeout(30)
    void smallRingWrapWithOversizedBinaryTransferAndSharding() throws Exception {
        final PerformanceConfiguration perfCfg = PerformanceConfiguration.baseBuilder()
                .pipelineType(PipelineType.REVELATOR)
                .ringBufferSize(32)
                .msgsInGroupLimit(4)
                .matchingEnginesNum(2)
                .riskEnginesNum(2)
                .waitStrategy(CoreWaitStrategy.BLOCKING)
                .orderBookFactory((IOrderBook.ConfiguredOrderBookFactory) OrderBookDirectImpl::new)
                .build();

        try (ExchangeTestContainer container = ExchangeTestContainer.create(perfCfg)) {
            final ExchangeApi api = container.getApi();

            // 200 users -> many binary frames (> ringBufferSize=32), forcing multiple laps during a single transfer
            final Map<UUID, IntLongHashMap> accounts = new HashMap<>();
            final List<UUID> users = new ArrayList<>(200);
            for (int i = 1; i <= 200; i++) {
                final UUID uid = TestConstants.uidOf(10_000L + i);
                users.add(uid);
                final IntLongHashMap balances = new IntLongHashMap();
                balances.put(CUR_USD, 1_000_000L);
                balances.put(CUR_BTC, 50_000L);
                balances.put(CUR_ETH, 50_000L);
                accounts.put(uid, balances);
            }
            assertEquals(CommandResultCode.SUCCESS,
                    api.submitBinaryDataAsync(new BatchAddAccountsCommand(accounts)).get(5, SECONDS));

            assertEquals(CommandResultCode.SUCCESS,
                    api.submitBinaryDataAsync(new BatchAddSymbolsCommand(List.of(SYM_SPOT_0, SYM_SPOT_1))).get(5, SECONDS));

            // Follow immediately with orders spanning > 3 full ring laps
            for (int i = 0; i < 120; i++) {
                final UUID maker = users.get(i % 100);
                final UUID taker = users.get(100 + (i % 100));
                final int sym = (i % 2 == 0) ? SYM_SPOT_0.symbolId : SYM_SPOT_1.symbolId;
                final long baseOrderId = 500_000L + i * 2L;

                assertEquals(CommandResultCode.SUCCESS, api.submitCommandAsync(ApiPlaceOrder.builder()
                        .symbol(sym).uid(maker).orderId(TestConstants.orderIdOf(baseOrderId))
                        .action(OrderAction.ASK).orderType(OrderType.GTC)
                        .price(1000 + (i % 5)).size(2).build()).get(5, SECONDS));

                assertEquals(CommandResultCode.SUCCESS, api.submitCommandAsync(ApiPlaceOrder.builder()
                        .symbol(sym).uid(taker).orderId(TestConstants.orderIdOf(baseOrderId + 1))
                        .action(OrderAction.BID).orderType(OrderType.IOC)
                        .price(1010).reservePrice(1010).size(1).build()).get(5, SECONDS));
            }

            final TotalCurrencyBalanceReportResult totalReport = container.totalBalanceReport();
            assertTrue(totalReport.isGlobalBalancesAllZero());
            assertTrue(container.requestStateHash() != 0);
        }
    }

    @Test
    @Timeout(30)
    void workerFailureFailsPendingFuturesInsteadOfHanging() {
        final CountDownLatch journalFailed = new CountDownLatch(1);
        final AtomicInteger mutatingWrites = new AtomicInteger(0);

        final ISerializationProcessor failingSerializer = new ISerializationProcessor() {
            @Override
            public boolean storeData(long snapshotId, long seq, long timestampNs, SerializedModuleType type, int instanceId, WriteBytesMarshallable obj) {
                return true;
            }

            @Override
            public <T> T loadData(long snapshotId, SerializedModuleType type, int instanceId, Function<BytesIn, T> initFunc) {
                throw new UnsupportedOperationException();
            }

            @Override
            public void writeToJournal(OrderCommand cmd, long dSeq, boolean eob) throws IOException {
                if (cmd.command.isMutate() && mutatingWrites.incrementAndGet() == 2) {
                    journalFailed.countDown();
                    throw new IOException("injected disk failure");
                }
            }

            @Override
            public void enableJournaling(long afterSeq, ExchangeApi api) {
            }

            @Override
            public NavigableMap<Long, SnapshotDescriptor> findAllSnapshotPoints() {
                return new TreeMap<>();
            }

            @Override
            public void replayJournalStep(long snapshotId, long seqFrom, long seqTo, ExchangeApi api) {
            }

            @Override
            public long replayJournalFull(InitialStateConfiguration initialStateConfiguration, ExchangeApi api) {
                return 0L;
            }

            @Override
            public void replayJournalFullAndThenEnableJouraling(InitialStateConfiguration initialStateConfiguration, ExchangeApi exchangeApi) {
                enableJournaling(0L, exchangeApi);
            }

            @Override
            public boolean checkSnapshotExists(long snapshotId, SerializedModuleType type, int instanceId) {
                return false;
            }
        };

        final ExchangeConfiguration cfg = ExchangeConfiguration.defaultBuilder()
                .performanceCfg(PerformanceConfiguration.baseBuilder()
                        .pipelineType(PipelineType.REVELATOR)
                        .ringBufferSize(1024)
                        .msgsInGroupLimit(16)
                        .waitStrategy(CoreWaitStrategy.BLOCKING)
                        .build())
                .serializationCfg(SerializationConfiguration.builder()
                        .enableJournaling(true)
                        .serializationProcessorFactory(c -> failingSerializer)
                        .build())
                .build();

        final ExchangeCore core = ExchangeCore.builder()
                .resultsConsumer((cmd, seq) -> {})
                .exchangeConfiguration(cfg)
                .build();
        core.startup();

        final ExchangeApi api = core.getApi();
        final CompletableFuture<CommandResultCode> first = api.submitCommandAsync(
                ApiAddUser.builder().uid(TestConstants.uidOf(1)).build());
        assertEquals(CommandResultCode.SUCCESS, first.join());

        // Second mutating command crashes J; future MUST fail exceptionally rather than hang
        final CompletableFuture<CommandResultCode> failing = api.submitCommandAsync(
                ApiAddUser.builder().uid(TestConstants.uidOf(2)).build());

        final ExecutionException ex = assertThrows(ExecutionException.class, () -> failing.get(5, SECONDS));
        assertNotNull(ex.getCause());
        assertEquals(0L, journalFailed.getCount());

        // Graceful shutdown reports the runtime failure cleanly
        assertThrows(IllegalStateException.class, () -> core.shutdown(2, SECONDS));
    }

    @Test
    @Timeout(30)
    void rejectsCommandsAfterShutdown() throws Exception {
        verifyRejectsAfterShutdown(PipelineType.REVELATOR);
        verifyRejectsAfterShutdown(PipelineType.DISRUPTOR);
        verifyRejectsAfterShutdown(PipelineType.DISRUPTOR_SINGLE);
    }

    private void verifyRejectsAfterShutdown(final PipelineType pipelineType) throws Exception {
        final ExchangeConfiguration cfg = ExchangeConfiguration.defaultBuilder()
                .performanceCfg(PerformanceConfiguration.baseBuilder()
                        .pipelineType(pipelineType)
                        .ringBufferSize(1024)
                        .msgsInGroupLimit(16)
                        .waitStrategy(CoreWaitStrategy.BLOCKING)
                        .build())
                .build();

        final ExchangeCore core = ExchangeCore.builder()
                .resultsConsumer((cmd, seq) -> {})
                .exchangeConfiguration(cfg)
                .build();
        core.startup();
        final ExchangeApi api = core.getApi();
        assertEquals(CommandResultCode.SUCCESS, api.submitCommandAsync(ApiNop.builder().build()).get(3, SECONDS));
        core.shutdown(5, SECONDS);

        assertThrows(IllegalStateException.class, () -> api.submitCommand(ApiNop.builder().build()));
        assertThrows(IllegalStateException.class, () -> api.submitCommandAsync(ApiNop.builder().build()));
    }

    @Test
    @Timeout(30)
    void concurrentMultiThreadedPublishersOnRevelator() throws Exception {
        final PerformanceConfiguration perfCfg = PerformanceConfiguration.baseBuilder()
                .pipelineType(PipelineType.REVELATOR)
                .publisherThreads(PublisherThreads.MANY)
                .ringBufferSize(1024)
                .msgsInGroupLimit(32)
                .matchingEnginesNum(2)
                .riskEnginesNum(2)
                .waitStrategy(CoreWaitStrategy.BLOCKING)
                .orderBookFactory((IOrderBook.ConfiguredOrderBookFactory) OrderBookDirectImpl::new)
                .build();

        try (ExchangeTestContainer container = ExchangeTestContainer.create(perfCfg)) {
            container.addSymbols(List.of(SYM_SPOT_0, SYM_SPOT_1));
            final ExchangeApi api = container.getApi();

            final int threads = 4;
            final int ordersPerThread = 200;
            final ExecutorService pool = Executors.newFixedThreadPool(threads);
            try {
                final List<CompletableFuture<Void>> workers = new ArrayList<>();
                for (int t = 0; t < threads; t++) {
                    final int threadIdx = t;
                    workers.add(CompletableFuture.runAsync(() -> {
                        try {
                            final UUID uid = TestConstants.uidOf(5000L + threadIdx);
                            assertEquals(CommandResultCode.SUCCESS,
                                    api.submitCommandAsync(ApiAddUser.builder().uid(uid).build()).get(5, SECONDS));
                            assertEquals(CommandResultCode.SUCCESS,
                                    api.submitCommandAsync(ApiAdjustUserBalance.builder()
                                            .uid(uid).currency(CUR_USD).amount(100_000_000L).transactionId(1L).build()).get(5, SECONDS));
                            assertEquals(CommandResultCode.SUCCESS,
                                    api.submitCommandAsync(ApiAdjustUserBalance.builder()
                                            .uid(uid).currency(CUR_BTC).amount(100_000_000L).transactionId(2L).build()).get(5, SECONDS));
                            assertEquals(CommandResultCode.SUCCESS,
                                    api.submitCommandAsync(ApiAdjustUserBalance.builder()
                                            .uid(uid).currency(CUR_ETH).amount(100_000_000L).transactionId(3L).build()).get(5, SECONDS));

                            final List<CompletableFuture<CommandResultCode>> futures = new ArrayList<>(ordersPerThread);
                            for (int i = 0; i < ordersPerThread; i++) {
                                final int sym = (i % 2 == 0) ? SYM_SPOT_0.symbolId : SYM_SPOT_1.symbolId;
                                final OrderAction action = ((threadIdx + i) % 2 == 0) ? OrderAction.BID : OrderAction.ASK;
                                futures.add(api.submitCommandAsync(ApiPlaceOrder.builder()
                                        .symbol(sym)
                                        .uid(uid)
                                        .orderId(TestConstants.orderIdOf(threadIdx * 10_000L + i + 1))
                                        .action(action)
                                        .orderType(OrderType.GTC)
                                        .price(1000 + (i % 10))
                                        .reservePrice(1020)
                                        .size(1)
                                        .build()));
                            }
                            for (final CompletableFuture<CommandResultCode> f : futures) {
                                assertEquals(CommandResultCode.SUCCESS, f.get(5, SECONDS));
                            }
                        } catch (final Exception ex) {
                            throw new RuntimeException(ex);
                        }
                    }, pool));
                }
                for (final CompletableFuture<Void> w : workers) {
                    w.get(15, SECONDS);
                }
            } finally {
                pool.shutdownNow();
                pool.awaitTermination(5, SECONDS);
            }

            assertTrue(container.totalBalanceReport().isGlobalBalancesAllZero());
        }
    }

    private DifferentialTrace runDifferentialWorkload(final PipelineType pipelineType,
                                                      final int riskShards,
                                                      final int meShards) throws Exception {
        final PerformanceConfiguration perfCfg = PerformanceConfiguration.baseBuilder()
                .pipelineType(pipelineType)
                .ringBufferSize(1024)
                .msgsInGroupLimit(16)
                .maxGroupDurationNs(1_000_000)
                .riskEnginesNum(riskShards)
                .matchingEnginesNum(meShards)
                .sendL2ForEveryCmd(true)
                .waitStrategy(CoreWaitStrategy.BLOCKING)
                .orderBookFactory((IOrderBook.ConfiguredOrderBookFactory) OrderBookDirectImpl::new)
                .build();

        try (ExchangeTestContainer container = ExchangeTestContainer.create(perfCfg)) {
            final ExchangeApi api = container.getApi();
            final List<CommandSnapshot> snapshots = new ArrayList<>();
            final List<CommandResultCode> binaryResults = new ArrayList<>();

            // Add 4 symbols across all ME shards
            binaryResults.add(api.submitBinaryDataAsync(
                    new BatchAddSymbolsCommand(List.of(SYM_SPOT_0, SYM_SPOT_1, SYM_FUTURES_2, SYM_REMOVABLE_3))).get(5, SECONDS));

            final List<UUID> users = new ArrayList<>();
            for (int i = 1; i <= 8; i++) {
                users.add(TestConstants.uidOf(1000L + i));
            }

            // Create users and fund balances
            long txId = 1L;
            for (final UUID uid : users) {
                snapshots.add(exec(api, withTs(ApiAddUser.builder().uid(uid).build(), txId)));
                snapshots.add(exec(api, ApiAdjustUserBalance.builder()
                        .uid(uid).currency(CUR_USD).amount(500_000L).transactionId(txId++).adjustmentType(BalanceAdjustmentType.ADJUSTMENT).build()));
                snapshots.add(exec(api, ApiAdjustUserBalance.builder()
                        .uid(uid).currency(CUR_BTC).amount(10_000L).transactionId(txId++).adjustmentType(BalanceAdjustmentType.ADJUSTMENT).build()));
                snapshots.add(exec(api, ApiAdjustUserBalance.builder()
                        .uid(uid).currency(CUR_ETH).amount(10_000L).transactionId(txId++).adjustmentType(BalanceAdjustmentType.ADJUSTMENT).build()));
            }

            // Multi-maker spot fills across risk shards with custom per-order fees
            snapshots.add(exec(api, withTs(ApiPlaceOrder.builder()
                    .symbol(SYM_SPOT_0.symbolId).uid(users.get(0)).orderId(TestConstants.orderIdOf(101))
                    .action(OrderAction.ASK).orderType(OrderType.GTC).price(1000).size(5)
                    .orderTakerFee(7).orderMakerFee(3).userCookie(11).build(), 1001)));
            snapshots.add(exec(api, withTs(ApiPlaceOrder.builder()
                    .symbol(SYM_SPOT_0.symbolId).uid(users.get(1)).orderId(TestConstants.orderIdOf(102))
                    .action(OrderAction.ASK).orderType(OrderType.GTC).price(1010).size(4)
                    .orderTakerFee(6).orderMakerFee(2).userCookie(12).build(), 1002)));
            snapshots.add(exec(api, withTs(ApiPlaceOrder.builder()
                    .symbol(SYM_SPOT_0.symbolId).uid(users.get(2)).orderId(TestConstants.orderIdOf(103))
                    .action(OrderAction.BID).orderType(OrderType.GTC).price(1015).reservePrice(1050).size(7)
                    .orderTakerFee(8).orderMakerFee(4).userCookie(13).build(), 1003)));

            // Immediate withdrawal after trade (requires R2 to settle before R1 checks withdrawal)
            snapshots.add(exec(api, ApiAdjustUserBalance.builder()
                    .uid(users.get(0)).currency(CUR_USD).amount(-40_000L).transactionId(txId++).build()));

            // Resting BID on SYM_SPOT_1, then MOVE (ok + rejected over reserve), REDUCE, CANCEL -> exercises settlement fields
            snapshots.add(exec(api, withTs(ApiPlaceOrder.builder()
                    .symbol(SYM_SPOT_1.symbolId).uid(users.get(3)).orderId(TestConstants.orderIdOf(201))
                    .action(OrderAction.BID).orderType(OrderType.GTC).price(500).reservePrice(550).size(10)
                    .orderTakerFee(9).orderMakerFee(4).build(), 2001)));
            snapshots.add(exec(api, withTs(ApiMoveOrder.builder()
                    .symbol(SYM_SPOT_1.symbolId).uid(users.get(3)).orderId(TestConstants.orderIdOf(201))
                    .newPrice(520).build(), 2002)));
            snapshots.add(exec(api, withTs(ApiMoveOrder.builder()
                    .symbol(SYM_SPOT_1.symbolId).uid(users.get(3)).orderId(TestConstants.orderIdOf(201))
                    .newPrice(600).build(), 2003))); // rejected: > reserveBidPrice
            snapshots.add(exec(api, withTs(ApiReduceOrder.builder()
                    .symbol(SYM_SPOT_1.symbolId).uid(users.get(3)).orderId(TestConstants.orderIdOf(201))
                    .reduceSize(4).build(), 2004)));
            snapshots.add(exec(api, withTs(ApiCancelOrder.builder()
                    .symbol(SYM_SPOT_1.symbolId).uid(users.get(3)).orderId(TestConstants.orderIdOf(201))
                    .build(), 2005)));

            // Futures margin trades + withdrawal margin check (NSF) + ORDER_BOOK_REQUEST (updates lastPriceCache in R2)
            snapshots.add(exec(api, withTs(ApiPlaceOrder.builder()
                    .symbol(SYM_FUTURES_2.symbolId).uid(users.get(4)).orderId(TestConstants.orderIdOf(301))
                    .action(OrderAction.ASK).orderType(OrderType.GTC).price(2000).size(10).build(), 3001)));
            snapshots.add(exec(api, withTs(ApiPlaceOrder.builder()
                    .symbol(SYM_FUTURES_2.symbolId).uid(users.get(5)).orderId(TestConstants.orderIdOf(302))
                    .action(OrderAction.BID).orderType(OrderType.IOC).price(2000).size(5).build(), 3002)));
            snapshots.add(exec(api, withTs(ApiOrderBookRequest.builder()
                    .symbol(SYM_FUTURES_2.symbolId).size(8).build(), 3003)));
            snapshots.add(exec(api, withTs(ApiOrderBookRequest.builder()
                    .symbol(999_999).size(8).build(), 3004))); // non-existent symbol
            // Withdrawal exceeding free margin -> RISK_NSF
            snapshots.add(exec(api, ApiAdjustUserBalance.builder()
                    .uid(users.get(5)).currency(CUR_USD).amount(-499_900L).transactionId(txId++).build()));

            // RemoveSymbolCommand on shard 3 (non-0 ME shard):
            // 1. Place order -> remove fails HAS_ORDERS
            snapshots.add(exec(api, withTs(ApiPlaceOrder.builder()
                    .symbol(SYM_REMOVABLE_3.symbolId).uid(users.get(6)).orderId(TestConstants.orderIdOf(401))
                    .action(OrderAction.ASK).orderType(OrderType.GTC).price(300).size(2).build(), 4001)));
            binaryResults.add(api.submitBinaryDataAsync(new RemoveSymbolCommand(SYM_REMOVABLE_3.symbolId)).get(5, SECONDS));
            // 2. Cancel order -> remove succeeds -> immediate next order gets INVALID_SYMBOL (verifies R2 barrier!)
            snapshots.add(exec(api, withTs(ApiCancelOrder.builder()
                    .symbol(SYM_REMOVABLE_3.symbolId).uid(users.get(6)).orderId(TestConstants.orderIdOf(401))
                    .build(), 4002)));
            binaryResults.add(api.submitBinaryDataAsync(new RemoveSymbolCommand(SYM_REMOVABLE_3.symbolId)).get(5, SECONDS));
            snapshots.add(exec(api, withTs(ApiPlaceOrder.builder()
                    .symbol(SYM_REMOVABLE_3.symbolId).uid(users.get(6)).orderId(TestConstants.orderIdOf(402))
                    .action(OrderAction.ASK).orderType(OrderType.GTC).price(300).size(2).build(), 4003)));
            // 3. Remove futures symbol with open positions -> fails HAS_POSITIONS (R1 shard rejection merge!)
            binaryResults.add(api.submitBinaryDataAsync(new RemoveSymbolCommand(SYM_FUTURES_2.symbolId)).get(5, SECONDS));

            final Map<UUID, SingleUserReportResult> userReports = new HashMap<>();
            int transferId = 100;
            for (final UUID uid : users) {
                userReports.put(uid, api.processReport(new SingleUserReportQuery(uid), transferId++).get(5, SECONDS));
            }
            final TotalCurrencyBalanceReportResult totalBalances =
                    api.processReport(new TotalCurrencyBalanceReportQuery(), transferId++).get(5, SECONDS);
            final int stateHash = api.processReport(new StateHashReportQuery(), transferId++).get(5, SECONDS).getStateHash();

            assertTrue(totalBalances.isGlobalBalancesAllZero());
            return new DifferentialTrace(snapshots, binaryResults, userReports, totalBalances, stateHash);
        }
    }

    private static <T extends ApiCommand> T withTs(final T cmd, final long timestamp) {
        cmd.timestamp = timestamp;
        return cmd;
    }

    private static CommandSnapshot exec(final ExchangeApi api, final ApiCommand cmd) throws Exception {
        final OrderCommand response = api.submitCommandAsyncFullResponse(cmd).get(5, SECONDS);
        return CommandSnapshot.from(response);
    }

    private static void assertTracesEqual(final String label,
                                          final DifferentialTrace expected,
                                          final DifferentialTrace actual) {
        assertEquals(expected.binaryResults(), actual.binaryResults(), label + ": binaryResults mismatch");
        assertEquals(expected.commandSnapshots().size(), actual.commandSnapshots().size(), label + ": command count mismatch");
        for (int i = 0; i < expected.commandSnapshots().size(); i++) {
            final CommandSnapshot e = expected.commandSnapshots().get(i);
            final CommandSnapshot a = actual.commandSnapshots().get(i);
            assertEquals(e.resultCode(), a.resultCode(), label + " cmd[" + i + "] resultCode");
            assertEquals(e.action(), a.action(), label + " cmd[" + i + "] action");
            assertEquals(e.price(), a.price(), label + " cmd[" + i + "] price");
            assertEquals(e.reserveBidPrice(), a.reserveBidPrice(), label + " cmd[" + i + "] reserveBidPrice");
            assertEquals(e.orderTakerFee(), a.orderTakerFee(), label + " cmd[" + i + "] orderTakerFee");
            assertEquals(e.orderMakerFee(), a.orderMakerFee(), label + " cmd[" + i + "] orderMakerFee");
            assertEquals(e.events(), a.events(), label + " cmd[" + i + "] matcher events");
            if (e.marketData() == null) {
                assertNull(a.marketData(), label + " cmd[" + i + "] marketData");
            } else {
                assertNotNull(a.marketData(), label + " cmd[" + i + "] marketData null");
                assertArrayEquals(e.marketData().getAskPricesCopy(), a.marketData().getAskPricesCopy(), label + " cmd[" + i + "] askPrices");
                assertArrayEquals(e.marketData().getAskVolumesCopy(), a.marketData().getAskVolumesCopy(), label + " cmd[" + i + "] askVolumes");
                assertArrayEquals(e.marketData().getBidPricesCopy(), a.marketData().getBidPricesCopy(), label + " cmd[" + i + "] bidPrices");
                assertArrayEquals(e.marketData().getBidVolumesCopy(), a.marketData().getBidVolumesCopy(), label + " cmd[" + i + "] bidVolumes");
            }
        }
        assertEquals(expected.userReports().keySet(), actual.userReports().keySet(), label + ": users");
        for (final UUID uid : expected.userReports().keySet()) {
            final SingleUserReportResult eu = expected.userReports().get(uid);
            final SingleUserReportResult au = actual.userReports().get(uid);
            assertEquals(eu.getAccounts(), au.getAccounts(), label + " user " + uid + " accounts");
            assertEquals(eu.getPositions().keySet(), au.getPositions().keySet(), label + " user " + uid + " position keys");
            eu.getPositions().forEachKeyValue((sym, ep) -> {
                final SingleUserReportResult.Position ap = au.getPositions().get(sym);
                assertNotNull(ap, label + " user " + uid + " position " + sym);
                assertEquals(ep.getQuoteCurrency(), ap.getQuoteCurrency(), label + " pos quoteCurrency");
                assertEquals(ep.getDirection(), ap.getDirection(), label + " pos direction");
                assertEquals(ep.getOpenVolume(), ap.getOpenVolume(), label + " pos openVolume");
                assertEquals(ep.getOpenPriceSum(), ap.getOpenPriceSum(), label + " pos openPriceSum");
                assertEquals(ep.getProfit(), ap.getProfit(), label + " pos profit");
                assertEquals(ep.getPendingSellSize(), ap.getPendingSellSize(), label + " pos pendingSellSize");
                assertEquals(ep.getPendingBuySize(), ap.getPendingBuySize(), label + " pos pendingBuySize");
            });
            assertEquals(eu.getOrders(), au.getOrders(), label + " user " + uid + " orders");
        }
        assertEquals(expected.totalBalances().getAccountBalances(), actual.totalBalances().getAccountBalances(), label + ": total accountBalances");
        assertEquals(expected.totalBalances().getFees(), actual.totalBalances().getFees(), label + ": total fees");
        assertEquals(expected.totalBalances().getAdjustments(), actual.totalBalances().getAdjustments(), label + ": total adjustments");
        assertEquals(expected.stateHash(), actual.stateHash(), label + ": stateHash mismatch");
    }

    private void verifyCrossBackendRecovery(final Path storageDir,
                                            final PipelineType writerBackend,
                                            final PipelineType readerBackend,
                                            final int riskShards,
                                            final int meShards) throws Exception {
        Files.createDirectories(storageDir);
        final String exchangeId = "XREC_" + writerBackend + "_" + readerBackend + "_" + riskShards + "x" + meShards;
        final long snapshotId = 42_000L;
        final SerializationConfiguration serCfg = diskJournalingConfig(storageDir);

        final PerformanceConfiguration writerPerf = PerformanceConfiguration.baseBuilder()
                .pipelineType(writerBackend)
                .ringBufferSize(1024)
                .msgsInGroupLimit(16)
                .riskEnginesNum(riskShards)
                .matchingEnginesNum(meShards)
                .waitStrategy(CoreWaitStrategy.BLOCKING)
                .orderBookFactory((IOrderBook.ConfiguredOrderBookFactory) OrderBookDirectImpl::new)
                .build();

        final PerformanceConfiguration readerPerf = PerformanceConfiguration.baseBuilder()
                .pipelineType(readerBackend)
                .ringBufferSize(1024)
                .msgsInGroupLimit(16)
                .riskEnginesNum(riskShards)
                .matchingEnginesNum(meShards)
                .waitStrategy(CoreWaitStrategy.BLOCKING)
                .orderBookFactory((IOrderBook.ConfiguredOrderBookFactory) OrderBookDirectImpl::new)
                .build();

        final UUID u1 = TestConstants.uidOf(7001);
        final UUID u2 = TestConstants.uidOf(7002);
        final UUID u3 = TestConstants.uidOf(7003);

        final int originalStateHash;
        final TotalCurrencyBalanceReportResult originalTotals;

        try (ExchangeTestContainer writer = ExchangeTestContainer.create(
                writerPerf, InitialStateConfiguration.cleanStartJournaling(exchangeId), serCfg)) {
            final ExchangeApi api = writer.getApi();
            assertEquals(CommandResultCode.SUCCESS, api.submitBinaryDataAsync(
                    new BatchAddSymbolsCommand(List.of(SYM_SPOT_0, SYM_SPOT_1, SYM_REMOVABLE_3))).get(5, SECONDS));
            for (final UUID u : List.of(u1, u2, u3)) {
                assertEquals(CommandResultCode.SUCCESS, api.submitCommandAsync(ApiAddUser.builder().uid(u).build()).get(5, SECONDS));
                assertEquals(CommandResultCode.SUCCESS, api.submitCommandAsync(ApiAdjustUserBalance.builder()
                        .uid(u).currency(CUR_USD).amount(1_000_000L).transactionId(1L).build()).get(5, SECONDS));
                assertEquals(CommandResultCode.SUCCESS, api.submitCommandAsync(ApiAdjustUserBalance.builder()
                        .uid(u).currency(CUR_BTC).amount(10_000L).transactionId(2L).build()).get(5, SECONDS));
            }
            // Pre-snapshot resting order
            assertEquals(CommandResultCode.SUCCESS, api.submitCommandAsync(ApiPlaceOrder.builder()
                    .symbol(SYM_SPOT_0.symbolId).uid(u1).orderId(TestConstants.orderIdOf(9001))
                    .action(OrderAction.ASK).orderType(OrderType.GTC).price(1500).size(5)
                    .orderTakerFee(7).orderMakerFee(2).build()).get(5, SECONDS));

            // Create snapshot
            assertEquals(CommandResultCode.SUCCESS, api.submitCommandAsync(
                    withTs(ApiPersistState.builder().dumpId(snapshotId).build(), 100_000L)).get(5, SECONDS));

            // Post-snapshot journaled commands: trade, move, withdrawal, symbol removal
            assertEquals(CommandResultCode.SUCCESS, api.submitCommandAsync(withTs(ApiPlaceOrder.builder()
                    .symbol(SYM_SPOT_0.symbolId).uid(u2).orderId(TestConstants.orderIdOf(9002))
                    .action(OrderAction.BID).orderType(OrderType.IOC).price(1550).reservePrice(1600).size(3)
                    .orderTakerFee(8).orderMakerFee(3).build(), 100_001L)).get(5, SECONDS));
            assertEquals(CommandResultCode.SUCCESS, api.submitCommandAsync(withTs(ApiMoveOrder.builder()
                    .symbol(SYM_SPOT_0.symbolId).uid(u1).orderId(TestConstants.orderIdOf(9001))
                    .newPrice(1480).build(), 100_002L)).get(5, SECONDS));
            assertEquals(CommandResultCode.SUCCESS, api.submitCommandAsync(withTs(ApiAdjustUserBalance.builder()
                    .uid(u1).currency(CUR_USD).amount(-10_000L).transactionId(3L).build(), 100_003L)).get(5, SECONDS));
            assertEquals(CommandResultCode.SUCCESS, api.submitBinaryDataAsync(
                    new RemoveSymbolCommand(SYM_REMOVABLE_3.symbolId)).get(5, SECONDS));

            originalTotals = writer.totalBalanceReport();
            assertTrue(originalTotals.isGlobalBalancesAllZero());
            originalStateHash = (int) writer.requestStateHash();
        }

        // Recover on the OTHER backend
        final InitialStateConfiguration recoverCfg =
                InitialStateConfiguration.lastKnownStateFromJournal(exchangeId, snapshotId, 0L);

        try (ExchangeTestContainer reader = ExchangeTestContainer.create(readerPerf, recoverCfg, serCfg)) {
            final TotalCurrencyBalanceReportResult restoredTotals = reader.totalBalanceReport();
            assertTrue(restoredTotals.isGlobalBalancesAllZero());
            assertEquals(originalTotals.getAccountBalances(), restoredTotals.getAccountBalances());
            assertEquals(originalTotals.getFees(), restoredTotals.getFees());
            assertEquals(originalStateHash, (int) reader.requestStateHash());

            // Verify continued live journaling after cross-backend recovery works cleanly
            final ExchangeApi api = reader.getApi();
            // Rejected without holding funds (R1 sees missing symbol spec, ME returns MATCHING_INVALID_ORDER_BOOK_ID)
            assertEquals(CommandResultCode.MATCHING_INVALID_ORDER_BOOK_ID, api.submitCommandAsync(ApiPlaceOrder.builder()
                    .symbol(SYM_REMOVABLE_3.symbolId).uid(u3).orderId(TestConstants.orderIdOf(9999))
                    .action(OrderAction.ASK).orderType(OrderType.GTC).price(100).size(1).build()).get(5, SECONDS));
            assertTrue(reader.totalBalanceReport().isGlobalBalancesAllZero());
            assertEquals(CommandResultCode.SUCCESS, api.submitCommandAsync(ApiPlaceOrder.builder()
                    .symbol(SYM_SPOT_0.symbolId).uid(u3).orderId(TestConstants.orderIdOf(9998))
                    .action(OrderAction.BID).orderType(OrderType.IOC).price(1500).reservePrice(1500).size(2).build()).get(5, SECONDS));
            assertTrue(reader.totalBalanceReport().isGlobalBalancesAllZero());
        }
    }

    private static SerializationConfiguration diskJournalingConfig(final Path storageDir) {
        final DiskSerializationProcessorConfiguration diskCfg = DiskSerializationProcessorConfiguration.builder()
                .storageFolder(storageDir.toString())
                .snapshotLz4CompressorFactory(DiskSerializationProcessorConfiguration.LZ4_FAST)
                .journalFileMaxSize(128L * 1024 * 1024)
                .journalBufferSize(64 * 1024)
                .journalBatchCompressThreshold(2048)
                .journalLz4CompressorFactory(DiskSerializationProcessorConfiguration.LZ4_FAST)
                .build();
        return SerializationConfiguration.builder()
                .enableJournaling(true)
                .serializationProcessorFactory(cfg -> new DiskSerializationProcessor(cfg, diskCfg))
                .build();
    }
}
