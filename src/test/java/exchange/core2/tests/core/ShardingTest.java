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

import exchange.core2.core.processors.RiskEngine;
import exchange.core2.core.processors.Sharding;
import exchange.core2.core.processors.SymbolShardRouter;
import exchange.core2.tests.util.TestConstants;
import org.junit.jupiter.api.Test;

import java.math.BigInteger;
import java.util.Random;
import java.util.UUID;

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
            final long[] edges = {0L, 1L, -1L, Long.MIN_VALUE, Long.MAX_VALUE, 0x1234_5678_9ABC_DEF0L};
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
                counts[RiskEngine.uidShard(uid.getMostSignificantBits(), uid.getLeastSignificantBits(), n)]++;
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
        final int routed = RiskEngine.uidShard(uidHi, uidLo, n);
        assertTrue(routed >= 0 && routed < n, "routed out of range: " + routed);
        final long h = (uidHi ^ uidLo) * Sharding.UID_FIB_MULT;
        int owners = 0;
        for (int s = 0; s < n; s++) {
            final boolean owns = (n == 1) || Long.compareUnsigned(h - lo[s], maxOffset[s]) <= 0;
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
