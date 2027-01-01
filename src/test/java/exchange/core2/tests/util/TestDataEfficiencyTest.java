/*
 * Copyright 2026 Maksim Zheravin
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
package exchange.core2.tests.util;

import exchange.core2.core.ExchangeApi;
import exchange.core2.core.common.BalanceAdjustmentType;
import exchange.core2.core.common.CoreSymbolSpecification;
import exchange.core2.core.common.CoreWaitStrategy;
import exchange.core2.core.common.OrderAction;
import exchange.core2.core.common.OrderType;
import exchange.core2.core.common.api.ApiCancelOrder;
import exchange.core2.core.common.api.ApiCommand;
import exchange.core2.core.common.api.ApiMoveOrder;
import exchange.core2.core.common.api.ApiNop;
import exchange.core2.core.common.api.ApiPlaceOrder;
import exchange.core2.core.common.api.ApiReduceOrder;
import exchange.core2.core.common.cmd.OrderCommand;
import exchange.core2.core.common.config.InitialStateConfiguration;
import exchange.core2.core.common.config.LoggingConfiguration;
import exchange.core2.core.common.config.PerformanceConfiguration;
import exchange.core2.core.common.config.PipelineType;
import exchange.core2.core.common.config.SerializationConfiguration;
import exchange.core2.core.orderbook.OrderBookNaiveImpl;
import org.junit.jupiter.api.Test;

import java.lang.management.ManagementFactory;
import java.util.Arrays;
import java.util.BitSet;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.UnaryOperator;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

class TestDataEfficiencyTest {

    @Test
    void hiccupsGroupCommandsScheduledDuringTheSameStall() {
        final var hiccups = new LatencyTestsModule.HiccupRecorder(100);
        hiccups.record(100, 200);
        hiccups.record(200, 500);
        hiccups.record(300, 510);
        hiccups.record(500, 900);
        assertEquals(2, hiccups.delays.size());
        assertEquals(300, hiccups.delays.get(200));
        assertEquals(400, hiccups.delays.get(500));
    }

    @Test
    void compactAccountsUseAll64BitsAndRejectLargerSets() {
        final var codes = IntStream.rangeClosed(1, 64).boxed().toList();
        final var compact = UserCurrencyAccountsGenerator.generateUsersCompact(2_000, codes);
        assertEquals(UserCurrencyAccountsGenerator.generateUsers(2_000, codes), compact.toBitSetList());
        assertTrue(Arrays.stream(compact.getUserMasks()).anyMatch(mask -> mask < 0));
        assertThrows(IllegalArgumentException.class, () -> UserCurrencyAccountsGenerator.generateUsersCompact(
                100, IntStream.rangeClosed(1, 65).boxed().toList()));
    }

    @Test
    void emptyAccountsHaveOnlyTheReservedUser() {
        final var compact = UserCurrencyAccountsGenerator.generateUsersCompact(0, List.of(1, 2));
        assertEquals(0, compact.numUsers());
        assertEquals(List.of(new BitSet()), compact.toBitSetList());
        assertEquals(compact.toBitSetList(), UserCurrencyAccountsGenerator.generateUsers(0, List.of(1, 2)));
        assertThrows(IllegalArgumentException.class, () -> UserCurrencyAccountsGenerator.generateUsersCompact(-1, List.of(1)));
    }

    @Test
    void emptyPrefillAndLegacyAccountAccessWorkAcrossSymbols() {
        final var data = ExchangeTestContainer.prepareTestDataAsync(TestDataParameters.singlePairMarginBuilder()
                .numSymbols(3).totalTransactionsNumber(100).targetOrderBookOrdersTotal(0).build(), 1);
        final var result = data.getGenResult().join();
        assertEquals(List.of(), result.getApiCommandsFill().join());
        assertEquals(100, result.getApiCommandsBenchmark().join().size());
        assertSame(data.getUsersAccounts(), data.getUsersAccounts());
    }

    @Test
    void uniformBenchmarksGenerateExactlyTheRequestedCommands() {
        assertUniformBenchmarkCounts(10, 2, 2, 2, 2, 1, 1);
        assertUniformBenchmarkCounts(15, 3, 3, 3, 2, 2, 2);
        assertUniformBenchmarkCounts(18, 3, 3, 3, 3, 3, 3);
        assertUniformBenchmarkCounts(2, 1, 1, 0, 0, 0, 0);
        assertUniformBenchmarkCounts(0, 0, 0, 0, 0, 0, 0);
    }

    private static void assertUniformBenchmarkCounts(int requested, int... perSymbol) {
        final var data = ExchangeTestContainer.prepareTestDataAsync(TestDataParameters.singlePairMarginBuilder()
                .numSymbols(perSymbol.length).uniformSymbols(true)
                .totalTransactionsNumber(requested).targetOrderBookOrdersTotal(0).build(), 1);
        final var result = data.getGenResult().join();

        assertEquals(requested, result.getApiCommandsBenchmark().join().size());
        assertEquals(requested, result.getBenchmarkCommandsSize());
        assertArrayEquals(perSymbol, data.getCoreSymbolSpecifications().join().stream()
                .mapToInt(spec -> result.getGenResults().get(spec.symbolId).getCommandsBenchmark().size())
                .toArray());
    }

    @Test
    void compactUserAccountsMatchesBitSetGenerationExactly() {
        final List<BitSet> legacy = UserCurrencyAccountsGenerator.generateUsers(20_000, TestConstants.ALL_CURRENCIES);
        final UserCurrencyAccountsGenerator.CompactUserAccounts compact =
                UserCurrencyAccountsGenerator.generateUsersCompact(20_000, TestConstants.ALL_CURRENCIES);

        assertEquals(legacy.size(), compact.size());
        assertEquals(legacy, compact.toBitSetList());

        final List<CoreSymbolSpecification> symbols = ExchangeTestContainer.generateRandomSymbols(
                50, TestConstants.ALL_CURRENCIES, ExchangeTestContainer.AllowedSymbolTypes.BOTH);

        for (final CoreSymbolSpecification spec : symbols) {
            final int[] legacyUids = UserCurrencyAccountsGenerator.createUserListForSymbol(legacy, spec, 5_000);
            final int[] compactUids = compact.createUserListForSymbol(spec, 5_000);
            assertArrayEquals(legacyUids, compactUids, "UID list mismatch for symbol " + spec.symbolId);
        }
    }

    @Test
    void avalancheBidConsumesRestingAsks() {
        final var session = avalancheSession(0, 100, 40);
        final var order = TestOrdersGenerator.generateRandomInstantApiOrder(session, new OrderCommand());

        assertEquals(OrderAction.BID, order.action);
        assertEquals(OrderType.IOC, order.orderType);
        assertEquals(67, order.size);
        assertEquals(33, session.lastTotalVolumeAsk);
        assertEquals(40, session.lastTotalVolumeBid);
    }

    @Test
    void avalancheAskConsumesRestingBids() {
        final var session = avalancheSession(4096, 100, 40);
        final var order = TestOrdersGenerator.generateRandomInstantApiOrder(session, new OrderCommand());

        assertEquals(OrderAction.ASK, order.action);
        assertEquals(OrderType.IOC, order.orderType);
        assertEquals(9, order.size);
        assertEquals(100, session.lastTotalVolumeAsk);
        assertEquals(31, session.lastTotalVolumeBid);
    }

    @Test
    void avalancheBidCanOvershootAnEmptyAskSideByOneLot() {
        final var session = avalancheSession(0, 0, 40);
        final var order = TestOrdersGenerator.generateRandomInstantApiOrder(session, new OrderCommand());

        assertEquals(OrderAction.BID, order.action);
        assertEquals(1, order.size);
        assertEquals(0, session.lastTotalVolumeAsk);
        assertEquals(40, session.lastTotalVolumeBid);
    }

    private static TestOrdersGeneratorSession avalancheSession(final int seed, final long asks, final long bids) {
        final var book = new OrderBookNaiveImpl(TestConstants.SYMBOLSPEC_EUR_USD, LoggingConfiguration.DEFAULT);
        final var session = new TestOrdersGeneratorSession(book, 1, 0, true, 1, _ -> TestConstants.UID_1,
                TestConstants.SYMBOL_MARGIN, false, 0);
        session.lastTotalVolumeAsk = asks;
        session.lastTotalVolumeBid = bids;
        session.rand.setSeed(seed);
        return session;
    }

    @Test
    void multiSymbolDirectApiGenerationMatchesLegacyPipelineExactly() {
        assertGenerationMatchesLegacy(1, 2_000, 10_000, 500, TestConstants.CURRENCIES_EXCHANGE,
                ExchangeTestContainer.AllowedSymbolTypes.CURRENCY_EXCHANGE_PAIR, false);
        assertGenerationMatchesLegacy(10, 5_000, 20_000, 1_000, TestConstants.ALL_CURRENCIES,
                ExchangeTestContainer.AllowedSymbolTypes.BOTH, false);
        assertGenerationMatchesLegacy(3, 2_000, 5_000, 400, TestConstants.CURRENCIES_FUTURES,
                ExchangeTestContainer.AllowedSymbolTypes.FUTURES_CONTRACT, true);
    }

    private static void assertGenerationMatchesLegacy(
            final int numSymbols,
            final int numAccounts,
            final int totalTransactions,
            final int targetOrderBookOrders,
            final java.util.Set<Integer> currencies,
            final ExchangeTestContainer.AllowedSymbolTypes symbolTypes,
            final boolean avalancheIoc) {

        final int seed = 1;
        final List<CoreSymbolSpecification> specs = ExchangeTestContainer.generateRandomSymbols(numSymbols, currencies, symbolTypes);
        final List<BitSet> legacyUsers = UserCurrencyAccountsGenerator.generateUsers(numAccounts, currencies);
        final UserCurrencyAccountsGenerator.CompactUserAccounts compactUsers =
                UserCurrencyAccountsGenerator.generateUsersCompact(numAccounts, currencies);

        // Legacy reference: generateCommands -> RandomCollectionsMerger -> convertToApiCommand
        final double[] distribution = TestOrdersGenerator.createWeightedDistribution(specs.size(), seed);
        final Map<Integer, TestOrdersGenerator.GenResult> legacyResults = new HashMap<>();
        int quotaLeft = totalTransactions;
        for (int i = specs.size() - 1; i >= 0; i--) {
            final CoreSymbolSpecification spec = specs.get(i);
            final int obTarget = (int) (targetOrderBookOrders * distribution[i] + 0.5);
            final int cmdsNum = (i != 0) ? (int) (totalTransactions * distribution[i] + 0.5) : Math.max(quotaLeft, 1);
            quotaLeft -= cmdsNum;
            final int[] uids = UserCurrencyAccountsGenerator.createUserListForSymbol(legacyUsers, spec, cmdsNum);
            final UnaryOperator<Integer> uidMapper = idx -> uids[idx];
            legacyResults.put(spec.symbolId, TestOrdersGenerator.generateCommands(
                    cmdsNum, obTarget, uids.length, uidMapper, spec.symbolId, false, avalancheIoc, ignored -> {}, seed));
        }

        final List<List<OrderCommand>> legacyFillLists = legacyResults.values().stream()
                .map(TestOrdersGenerator.GenResult::getCommandsFill)
                .toList();
        final List<List<OrderCommand>> legacyBenchLists = legacyResults.values().stream()
                .map(TestOrdersGenerator.GenResult::getCommandsBenchmark)
                .toList();
        final List<ApiCommand> expectedFill = TestOrdersGenerator.convertToApiCommand(
                RandomCollectionsMerger.mergeCollections(legacyFillLists, seed));
        final List<ApiCommand> expectedBench = TestOrdersGenerator.convertToApiCommand(
                RandomCollectionsMerger.mergeCollections(legacyBenchLists, seed));

        // New optimized path
        final TestOrdersGenerator.MultiSymbolGenResult actual = TestOrdersGenerator.generateMultipleSymbols(
                TestOrdersGeneratorConfig.builder()
                        .coreSymbolSpecifications(specs)
                        .totalTransactionsNumber(totalTransactions)
                        .compactUsersAccounts(compactUsers)
                        .targetOrderBookOrdersTotal(targetOrderBookOrders)
                        .seed(seed)
                        .preFillMode(TestOrdersGeneratorConfig.PreFillMode.ORDERS_NUMBER)
                        .avalancheIOC(avalancheIoc)
                        .build());

        assertEquals(expectedFill, actual.getApiCommandsFill().join());
        assertEquals(expectedBench, actual.getApiCommandsBenchmark().join());
        assertEquals(expectedBench.size(), actual.getBenchmarkCommandsSize());

        for (final CoreSymbolSpecification spec : specs) {
            final TestOrdersGenerator.GenResult exp = legacyResults.get(spec.symbolId);
            final TestOrdersGenerator.GenResult act = actual.getGenResults().get(spec.symbolId);
            assertEquals(exp.getFinalOrderbookHash(), act.getFinalOrderbookHash());
            assertEquals(exp.getFinalOrderBookSnapshot(), act.getFinalOrderBookSnapshot());
            assertEquals(exp.size(), act.size());
            assertEquals(exp.getCommandsFill().size(), act.getCommandsFill().size());
            assertEquals(TestOrdersGenerator.convertToApiCommand(exp), TestOrdersGenerator.convertToApiCommand(act));
            assertSame(act.getCommandsBenchmark(), act.getCommandsBenchmark());
        }
    }

    @Test
    void submitCommandAllocatesZeroBytesOnCallingThread() {
        for (final PipelineType pipelineType : PipelineType.values()) {
            assertSubmitCommandZeroAlloc(pipelineType);
        }
    }

    private static void assertSubmitCommandZeroAlloc(final PipelineType pipelineType) {
        final java.lang.management.ThreadMXBean rawBean = ManagementFactory.getThreadMXBean();
        assumeTrue(rawBean instanceof com.sun.management.ThreadMXBean, "Thread allocation counters unavailable");
        final var hotspot = (com.sun.management.ThreadMXBean) rawBean;
        assumeTrue(hotspot.isThreadAllocatedMemorySupported() && hotspot.isThreadAllocatedMemoryEnabled(),
                "Thread allocation counters disabled");

        final PerformanceConfiguration perfCfg = PerformanceConfiguration.baseBuilder()
                .ringBufferSize(2 * 1024)
                .matchingEnginesNum(1)
                .riskEnginesNum(1)
                .msgsInGroupLimit(256)
                .waitStrategy(CoreWaitStrategy.BUSY_SPIN)
                .pipelineType(pipelineType)
                .build();

        try (ExchangeTestContainer container = ExchangeTestContainer.create(
                perfCfg, InitialStateConfiguration.CLEAN_TEST, SerializationConfiguration.DEFAULT)) {
            container.initBasicSymbols();
            container.initBasicUsers();
            final ExchangeApi api = container.getApi();
            // Reuse command objects so the measurement only covers publishing.
            final ApiCommand[] cmds = new ApiCommand[]{
                    ApiNop.builder().build(),
                    new ApiPlaceOrder(100L, 1L, TestConstants.orderIdOf(1), OrderAction.BID, OrderType.GTC,
                            TestConstants.UID_1, TestConstants.SYMBOL_MARGIN, 0, 100L, -1L, -1L),
                    new ApiMoveOrder(TestConstants.orderIdOf(1), 101L, TestConstants.UID_1, TestConstants.SYMBOL_MARGIN),
                    new ApiCancelOrder(TestConstants.orderIdOf(1), TestConstants.UID_1, TestConstants.SYMBOL_MARGIN),
                    new ApiReduceOrder(TestConstants.orderIdOf(2), TestConstants.UID_1, TestConstants.SYMBOL_MARGIN, 1L)
            };

            // Warm up JIT C2 compilation on the publish path across command types
            for (int i = 0; i < 100_000; i++) {
                api.submitCommand(cmds[i % cmds.length]);
            }
            api.submitCommandAsync(cmds[0]).join();

            final long tid = Thread.currentThread().threadId();
            hotspot.getThreadAllocatedBytes(tid); // prime MXBean call
            final long before = hotspot.getThreadAllocatedBytes(tid);
            final int measured = 200_000;
            for (int i = 0; i < measured; i++) {
                api.submitCommand(cmds[i % cmds.length]);
            }
            final long allocated = hotspot.getThreadAllocatedBytes(tid) - before;
            api.submitCommandAsync(cmds[0]).join();

            // Before this fix Revelator allocated 24 B/cmd (4.8 MB for 200K commands).
            assertTrue(allocated <= 1024L,
                    "Expected ~0 bytes allocated on publisher thread for " + pipelineType
                            + " over " + measured + " commands, got " + allocated + " bytes");

            // Also verify primitive/replay publish methods allocate ~0 bytes on all pipelines.
            final long uidHi = TestConstants.UID_1.getMostSignificantBits();
            final long uidLo = TestConstants.UID_1.getLeastSignificantBits();
            final long absentUidHi = TestConstants.uidHiOf(999_999L);
            final long absentUidLo = TestConstants.uidLoOf(999_999L);
            final long oidHi = TestConstants.orderIdHiOf(10);
            final long oidLo = TestConstants.orderIdLoOf(10);
            for (int i = 0; i < 20_000; i++) {
                api.createUser(0, 0L, 0L, TestConstants.uidHiOf(10_000L + i), TestConstants.uidLoOf(10_000L + i));
                api.removeUser(0, 0L, 0L, absentUidHi, absentUidLo);
                api.balanceAdjustment(0, 0L, 0L, uidHi, uidLo, 100L + i, TestConstants.CURRENECY_USD, 1L, BalanceAdjustmentType.ADJUSTMENT);
                api.placeNewOrder(0, 0L, 0L, oidHi, oidLo, 0, 100L, 100L, 1L, OrderAction.BID, OrderType.GTC,
                        TestConstants.SYMBOL_MARGIN, uidHi, uidLo);
                api.moveOrder(0, 0L, 0L, 101L, oidHi, oidLo, TestConstants.SYMBOL_MARGIN, uidHi, uidLo);
                api.reduceOrder(0, 0L, 0L, 1L, oidHi, oidLo, TestConstants.SYMBOL_MARGIN, uidHi, uidLo);
                api.cancelOrder(0, 0L, 0L, oidHi, oidLo, TestConstants.SYMBOL_MARGIN, uidHi, uidLo);
            }
            api.submitCommandAsync(cmds[0]).join();

            final long beforeReplay = hotspot.getThreadAllocatedBytes(tid);
            final int replayIters = 20_000;
            for (int i = 0; i < replayIters; i++) {
                api.createUser(0, 0L, 0L, TestConstants.uidHiOf(100_000L + i), TestConstants.uidLoOf(100_000L + i));
                api.removeUser(0, 0L, 0L, absentUidHi, absentUidLo);
                api.balanceAdjustment(0, 0L, 0L, uidHi, uidLo, 100_000L + i, TestConstants.CURRENECY_USD, 1L, BalanceAdjustmentType.ADJUSTMENT);
                api.placeNewOrder(0, 0L, 0L, oidHi, oidLo, 0, 100L, 100L, 1L, OrderAction.BID, OrderType.GTC,
                        TestConstants.SYMBOL_MARGIN, uidHi, uidLo);
                api.moveOrder(0, 0L, 0L, 101L, oidHi, oidLo, TestConstants.SYMBOL_MARGIN, uidHi, uidLo);
                api.reduceOrder(0, 0L, 0L, 1L, oidHi, oidLo, TestConstants.SYMBOL_MARGIN, uidHi, uidLo);
                api.cancelOrder(0, 0L, 0L, oidHi, oidLo, TestConstants.SYMBOL_MARGIN, uidHi, uidLo);
            }
            final long replayAllocated = hotspot.getThreadAllocatedBytes(tid) - beforeReplay;
            api.submitCommandAsync(cmds[0]).join();

            assertTrue(replayAllocated <= 1024L,
                    "Expected ~0 bytes allocated on primitive/replay methods for " + pipelineType
                            + " over " + (replayIters * 7) + " commands, got " + replayAllocated + " bytes");
        }
    }

    @Test
    void testConstantsUidAndOrderIdHelpersMatchUuidMethods() {
        for (long n = 1; n <= 10_000; n += 137) {
            final var uid = TestConstants.uidOf(n);
            assertEquals(uid.getMostSignificantBits(), TestConstants.uidHiOf(n));
            assertEquals(uid.getLeastSignificantBits(), TestConstants.uidLoOf(n));

            final var orderId = TestConstants.orderIdOf(n);
            assertEquals(orderId.getMostSignificantBits(), TestConstants.orderIdHiOf(n));
            assertEquals(orderId.getLeastSignificantBits(), TestConstants.orderIdLoOf(n));
            assertEquals(n, TestConstants.orderSeqOf(orderId));
        }
    }
}
