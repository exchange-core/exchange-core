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
package exchange.core2.tests.core;

import exchange.core2.core.ExchangeApi;
import exchange.core2.core.common.BalanceAdjustmentType;
import exchange.core2.core.common.CoreWaitStrategy;
import exchange.core2.core.common.api.ApiAddUser;
import exchange.core2.core.common.api.ApiAdjustUserBalance;
import exchange.core2.core.common.api.reports.SingleUserReportQuery;
import exchange.core2.core.common.api.reports.SingleUserReportResult;
import exchange.core2.core.common.api.reports.TotalCurrencyBalanceReportResult;
import exchange.core2.core.common.cmd.CommandResultCode;
import exchange.core2.core.common.config.ExchangeConfiguration;
import exchange.core2.core.common.config.InitialStateConfiguration;
import exchange.core2.core.common.config.PerformanceConfiguration;
import exchange.core2.core.common.config.PipelineType;
import exchange.core2.core.common.config.SerializationConfiguration;
import exchange.core2.core.orderbook.IOrderBook;
import exchange.core2.core.orderbook.OrderBookDirectImpl;
import exchange.core2.core.processors.MatchingEngineRouter;
import exchange.core2.core.processors.RiskEngine;
import exchange.core2.core.processors.SharedPool;
import exchange.core2.core.processors.Sharding;
import exchange.core2.core.processors.SymbolShardRouter;
import exchange.core2.core.processors.journaling.DiskSerializationProcessor;
import exchange.core2.core.processors.journaling.DiskSerializationProcessorConfiguration;
import exchange.core2.core.processors.journaling.ISerializationProcessor;
import exchange.core2.tests.util.ExchangeTestContainer;
import exchange.core2.tests.util.TestConstants;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.math.BigInteger;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Random;
import java.util.UUID;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ShardingTest {

    private static final int[] SHARD_COUNTS = {1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 12, 16, 17, 32, 63, 64, 65, 100};

    private static final long FIB_INV = inverseOdd(Sharding.UID_FIB_MULT);

    private static long inverseOdd(final long a) {
        long x = a;
        for (int i = 0; i < 5; i++) {
            x *= 2L - a * x;
        }
        return x;
    }

    @Test
    @SuppressWarnings("deprecation")
    void deprecatedUidShardPreservesLegacyContract() {
        // Source-level int mask must still resolve to deprecated uidShard(long, long, long)
        assertEquals(1, RiskEngine.uidShard(0L, 1L, 2 - 1));
        // Hardcoded master shard placement for new UUID(0, 3) with 2 RE shards (shardMask = 1L)
        assertEquals(0, RiskEngine.uidShard(0L, 3L, 1L));
        assertEquals(0, RiskEngine.uidShardForCount(0L, 3L, 2));

        final Random rnd = new Random(77L);
        for (final int n : new int[]{1, 2, 4, 8, 16, 32, 64}) {
            final long mask = n - 1L;
            for (int i = 0; i < 2_000; i++) {
                final long hi = i < 10 ? 0L : rnd.nextLong();
                final long lo = i < 10 ? i : rnd.nextLong();
                final int legacy = (int) ((((hi ^ lo) * 0x9E3779B97F4A7C15L) >>> 32) & mask);
                assertEquals(legacy, RiskEngine.uidShard(hi, lo, mask));
                assertEquals(legacy, RiskEngine.uidShardForCount(hi, lo, n));
            }
        }
    }

    @Test
    void restoresLegacyMasterSnapshotWithTwoRiskShards(@TempDir final Path tempDir) throws Exception {
        // Cross-version regression test: place new UUID(0, 3) with balance 100 directly in RE shard 0
        // (its exact shard under master's power-of-two formula (((0 ^ 3) * FIB) >>> 32) & 1 == 0),
        // bypassing RiskEngine routing during snapshot write, then restore and verify full operations.
        final UUID uid = new UUID(0L, 3L);
        final int currency = 100;
        final int legacyShard = 0;
        final String exchangeId = "LEGACY_SNAP_2RE";
        final long snapshotId = 1_000L;

        final Path storageDir = tempDir.resolve("snap");
        Files.createDirectories(storageDir);

        final DiskSerializationProcessorConfiguration diskCfg = DiskSerializationProcessorConfiguration.builder()
                .storageFolder(storageDir.toString())
                .snapshotLz4CompressorFactory(DiskSerializationProcessorConfiguration.LZ4_FAST)
                .journalFileMaxSize(128L * 1024 * 1024)
                .journalBufferSize(64 * 1024)
                .journalBatchCompressThreshold(2048)
                .journalLz4CompressorFactory(DiskSerializationProcessorConfiguration.LZ4_FAST)
                .build();
        final SerializationConfiguration serCfg = SerializationConfiguration.builder()
                .enableJournaling(false)
                .serializationProcessorFactory(cfg -> new DiskSerializationProcessor(cfg, diskCfg))
                .build();
        final PerformanceConfiguration writePerf = PerformanceConfiguration.baseBuilder()
                .matchingEnginesNum(1)
                .riskEnginesNum(2)
                .waitStrategy(CoreWaitStrategy.BLOCKING)
                .orderBookFactory((IOrderBook.ConfiguredOrderBookFactory) OrderBookDirectImpl::new)
                .build();
        final ExchangeConfiguration writeCfg = ExchangeConfiguration.defaultBuilder()
                .initStateCfg(InitialStateConfiguration.cleanStart(exchangeId))
                .performanceCfg(writePerf)
                .serializationCfg(serCfg)
                .build();

        final DiskSerializationProcessor writer = new DiskSerializationProcessor(writeCfg, diskCfg);
        final SharedPool pool = new SharedPool(64, 16, 1);
        final MatchingEngineRouter me0 = new MatchingEngineRouter(
                0, 1, writer, writePerf.getOrderBookFactory(), pool, writeCfg);
        final RiskEngine re0 = new RiskEngine(0, 2, writer, pool, writeCfg);
        final RiskEngine re1 = new RiskEngine(1, 2, writer, pool, writeCfg);

        // Populate master's owner shard (RE0) directly without invoking uidForThisHandler
        final RiskEngine ownerRe = legacyShard == 0 ? re0 : re1;
        assertTrue(ownerRe.getUserProfileService().addEmptyUserProfile(uid.getMostSignificantBits(), uid.getLeastSignificantBits()));
        assertEquals(CommandResultCode.SUCCESS,
                ownerRe.getUserProfileService().balanceAdjustment(uid.getMostSignificantBits(), uid.getLeastSignificantBits(), currency, 100L, 1L));
        ownerRe.getAdjustments().addToValue(currency, -100L);

        assertTrue(writer.storeData(snapshotId, 1L, 1L, ISerializationProcessor.SerializedModuleType.MATCHING_ENGINE_ROUTER, 0, me0));
        assertTrue(writer.storeData(snapshotId, 1L, 1L, ISerializationProcessor.SerializedModuleType.RISK_ENGINE, 0, re0));
        assertTrue(writer.storeData(snapshotId, 1L, 1L, ISerializationProcessor.SerializedModuleType.RISK_ENGINE, 1, re1));

        for (final PipelineType pipelineType : new PipelineType[]{PipelineType.DISRUPTOR, PipelineType.REVELATOR}) {
            final PerformanceConfiguration readPerf = PerformanceConfiguration.baseBuilder()
                    .pipelineType(pipelineType)
                    .matchingEnginesNum(1)
                    .riskEnginesNum(2)
                    .waitStrategy(CoreWaitStrategy.BLOCKING)
                    .orderBookFactory((IOrderBook.ConfiguredOrderBookFactory) OrderBookDirectImpl::new)
                    .build();
            final InitialStateConfiguration loadCfg = InitialStateConfiguration.fromSnapshotOnly(exchangeId, snapshotId, 0L);

            try (ExchangeTestContainer restored = ExchangeTestContainer.create(readPerf, loadCfg, serCfg)) {
                final ExchangeApi api = restored.getApi();

                final SingleUserReportResult profile = api.processReport(new SingleUserReportQuery(uid), 1).get(5, SECONDS);
                assertEquals(SingleUserReportResult.QueryExecutionStatus.OK, profile.getQueryExecutionStatus(),
                        pipelineType + ": user profile must be found on legacy shard");
                assertEquals(100L, profile.getAccounts().get(currency));

                assertEquals(CommandResultCode.SUCCESS, api.submitCommandAsync(ApiAdjustUserBalance.builder()
                        .uid(uid).currency(currency).amount(-1L).transactionId(2L)
                        .adjustmentType(BalanceAdjustmentType.ADJUSTMENT).build()).get(5, SECONDS));

                assertEquals(CommandResultCode.USER_MGMT_USER_ALREADY_EXISTS, api.submitCommandAsync(
                        ApiAddUser.builder().uid(uid).build()).get(5, SECONDS));

                final TotalCurrencyBalanceReportResult totals = restored.totalBalanceReport();
                assertTrue(totals.isGlobalBalancesAllZero());
                assertEquals(99L, totals.getAccountBalances().get(currency));
            }
        }
    }

    @Test
    void uidIntervalAndShardOfAgreeAtAllBoundaries() {
        final BigInteger two64 = BigInteger.ONE.shiftLeft(64);
        final Random rnd = new Random(42L);

        for (final int n : SHARD_COUNTS) {
            final long[] lo = new long[n];
            final long[] maxOffset = new long[n];
            for (int s = 0; s < n; s++) {
                lo[s] = Sharding.uidLo64(s, n);
                maxOffset[s] = Sharding.uidMaxOffset64(s, n);
            }

            // Exact interval boundaries (uidLo = targetH * FIB_INV => (0 ^ uidLo) * UID_FIB_MULT == targetH)
            final BigInteger bn = BigInteger.valueOf(n);
            final BigInteger bnMinus1 = BigInteger.valueOf(n - 1);
            for (int s = 0; s <= n; s++) {
                final long boundary = two64.multiply(BigInteger.valueOf(s)).add(bnMinus1).divide(bn).longValue();
                for (final long delta : new long[]{-2L, -1L, 0L, 1L, 2L}) {
                    final long targetH = boundary + delta;
                    assertUidPartition(0L, targetH * FIB_INV, n, lo, maxOffset);
                }
            }

            // Special long edge values
            final long[] edges = {0L, 1L, 3L, -1L, Long.MIN_VALUE, Long.MAX_VALUE, 0x1234_5678_9ABC_DEF0L};
            for (final long hi : edges) {
                for (final long loVal : edges) {
                    assertUidPartition(hi, loVal, n, lo, maxOffset);
                }
            }

            // Test and random UUIDs
            for (int i = 0; i < 2_000; i++) {
                final UUID uid = TestConstants.uidOf(i);
                assertUidPartition(uid.getMostSignificantBits(), uid.getLeastSignificantBits(), n, lo, maxOffset);
                assertUidPartition(rnd.nextLong(), rnd.nextLong(), n, lo, maxOffset);
            }
        }
    }

    @Test
    void uidShardingBalanceIsUniform() {
        final int total = 60_000;
        for (final int n : new int[]{2, 3, 4, 5, 6, 7, 8, 9, 12}) {
            final int[] counts = new int[n];
            for (int i = 0; i < total; i++) {
                final UUID uid = TestConstants.uidOf(i);
                counts[RiskEngine.uidShardForCount(uid.getMostSignificantBits(), uid.getLeastSignificantBits(), n)]++;
            }
            final double expected = (double) total / n;
            for (int s = 0; s < n; s++) {
                final double relErr = Math.abs(counts[s] - expected) / expected;
                assertTrue(relErr < 0.05, "n=" + n + " shard=" + s + " count=" + counts[s] + " expected=" + expected);
            }
        }
    }

    @Test
    void symbolPredicateAndRouterAgreeForAllCounts() {
        final Random rnd = new Random(123L);

        for (final int n : SHARD_COUNTS) {
            final long[] masks = new long[n];
            final long[] offsets = new long[n];
            final long fastModC = Sharding.symbolFastModC(n);
            final long fastModLimit = fastModC - 1L;
            for (int s = 0; s < n; s++) {
                masks[s] = Sharding.symbolOwnerMask64(s, n);
                offsets[s] = Sharding.symbolShardOffset(s, n);
                if (n == 1) {
                    assertEquals(-1L, masks[s]);
                } else if (Sharding.usesSymbolBitMask64(n)) {
                    assertNotEquals(0L, masks[s]);
                } else {
                    assertEquals(0L, masks[s]);
                }
            }
            final SymbolShardRouter router = new SymbolShardRouter(n);

            final boolean isPow2 = Integer.bitCount(n) == 1;
            final boolean isExactMod = !Sharding.usesSymbolBitMask64(n) || isPow2;

            // Sequential negative, zero, positive, autogenerated range
            for (int sym = -512; sym <= 512; sym++) {
                assertSymbolPartition(sym, n, masks, offsets, fastModC, fastModLimit, router, isPow2, isExactMod);
            }
            for (int sym = 40_000; sym < 40_512; sym++) {
                assertSymbolPartition(sym, n, masks, offsets, fastModC, fastModLimit, router, isPow2, isExactMod);
            }
            // Edge int values
            for (final int sym : new int[]{
                    Integer.MIN_VALUE, Integer.MIN_VALUE + 1, Integer.MIN_VALUE + 63,
                    Integer.MAX_VALUE - 63, Integer.MAX_VALUE - 1, Integer.MAX_VALUE}) {
                assertSymbolPartition(sym, n, masks, offsets, fastModC, fastModLimit, router, isPow2, isExactMod);
            }
            // Random symbols
            for (int i = 0; i < 2_000; i++) {
                assertSymbolPartition(rnd.nextInt(), n, masks, offsets, fastModC, fastModLimit, router, isPow2, isExactMod);
            }
        }
    }

    @Test
    void rejectsInvalidShardArguments() {
        assertThrows(IllegalArgumentException.class, () -> Sharding.validateCount(0));
        assertThrows(IllegalArgumentException.class, () -> Sharding.validateCount(-1));
        assertThrows(IllegalArgumentException.class, () -> Sharding.validateCount((long) Integer.MAX_VALUE + 1));

        assertThrows(IllegalArgumentException.class, () -> Sharding.uidLo64(0, 0));
        assertThrows(IllegalArgumentException.class, () -> Sharding.uidLo64(-1, 3));
        assertThrows(IllegalArgumentException.class, () -> Sharding.uidLo64(3, 3));

        assertThrows(IllegalArgumentException.class, () -> Sharding.symbolOwnerMask64(0, 0));
        assertThrows(IllegalArgumentException.class, () -> Sharding.symbolOwnerMask64(-1, 3));
        assertThrows(IllegalArgumentException.class, () -> Sharding.symbolOwnerMask64(3, 3));

        assertThrows(IllegalArgumentException.class, () -> new SymbolShardRouter(0));
        assertThrows(IllegalArgumentException.class, () -> new SymbolShardRouter(-2));
    }

    private static void assertUidPartition(final long uidHi,
                                           final long uidLo,
                                           final int n,
                                           final long[] lo,
                                           final long[] maxOffset) {
        final int routed = RiskEngine.uidShardForCount(uidHi, uidLo, n);
        assertTrue(routed >= 0 && routed < n, "routed out of range: " + routed);
        final boolean pow2 = Integer.bitCount(n) == 1;
        final long mask = n - 1L;
        final long h = (uidHi ^ uidLo) * Sharding.UID_FIB_MULT;
        int owners = 0;
        for (int s = 0; s < n; s++) {
            final boolean owns;
            if (n == 1) {
                owns = true;
            } else if (pow2) {
                owns = ((h >>> 32) & mask) == s;
            } else {
                owns = Long.compareUnsigned(h - lo[s], maxOffset[s]) <= 0;
            }
            assertEquals(s == routed, owns,
                    "Mismatch for n=" + n + " s=" + s + " routed=" + routed + " uid=(" + uidHi + "," + uidLo + ")");
            if (owns) {
                owners++;
            }
        }
        assertEquals(1, owners);
    }

    private static void assertSymbolPartition(final int sym,
                                              final int n,
                                              final long[] masks,
                                              final long[] offsets,
                                              final long fastModC,
                                              final long fastModLimit,
                                              final SymbolShardRouter router,
                                              final boolean isPow2,
                                              final boolean isExactMod) {
        final int routed = router.shardOf(sym);
        assertTrue(routed >= 0 && routed < n, "routed out of range: " + routed);
        if (isPow2) {
            assertEquals(sym & (n - 1), routed, "Pow2 mismatch for n=" + n + " sym=" + sym);
        } else if (isExactMod) {
            assertEquals(Integer.remainderUnsigned(sym, n), routed, "FastMod mismatch for n=" + n + " sym=" + sym);
        }
        int owners = 0;
        for (int s = 0; s < n; s++) {
            final long mask = masks[s];
            final boolean owns = (mask != 0L)
                    ? ((mask >>> sym) & 1L) != 0L
                    : Long.compareUnsigned((Integer.toUnsignedLong(sym) + offsets[s]) * fastModC, fastModLimit) <= 0;
            assertEquals(s == routed, owns,
                    "Mismatch for n=" + n + " s=" + s + " routed=" + routed + " sym=" + sym);
            if (owns) {
                owners++;
            }
        }
        assertEquals(1, owners);
    }
}
