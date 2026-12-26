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
package exchange.core2.core.processors;

import java.math.BigInteger;

/**
 * Sharding parameter computation and routing math for {@link RiskEngine} (by user UUID)
 * and {@link MatchingEngineRouter} (by symbol id), supporting any shard count {@code >= 1} without integer division.
 * <p>
 * Hot-path stages store the precomputed primitives inline as {@code final} fields to avoid extra indirection
 * and interface type guards.
 */
public final class Sharding {

    /**
     * 64-bit golden-ratio multiplier ({@code floor(2^64 / phi)}) used to mix user UUID halves.
     */
    public static final long UID_FIB_MULT = 0x9E3779B97F4A7C15L;

    private Sharding() {
    }

    /**
     * Validates that {@code numShards} is in {@code [1, Integer.MAX_VALUE]}.
     */
    public static int validateCount(final long numShards) {
        if (numShards < 1 || numShards > Integer.MAX_VALUE) {
            throw new IllegalArgumentException("Invalid number of shards " + numShards + " - must be in [1, Integer.MAX_VALUE]");
        }
        return (int) numShards;
    }

    /**
     * Validates that {@code shardId} is in {@code [0, numShards)}.
     */
    public static void validateShard(final int shardId, final int numShards) {
        if (numShards < 1) {
            throw new IllegalArgumentException("Invalid number of shards " + numShards + " - must be >= 1");
        }
        if (shardId < 0 || shardId >= numShards) {
            throw new IllegalArgumentException("Invalid shardId " + shardId + " for numShards=" + numShards);
        }
    }

    /**
     * Maps a 128-bit user UUID to a risk shard in {@code [0, numShards)}:
     * <ul>
     *     <li>powers of two: {@code (((uidHi ^ uidLo) * UID_FIB_MULT) >>> 32) & (numShards - 1)}
     *         (preserving exact compatibility with existing power-of-two snapshots);</li>
     *     <li>non-powers of two: Lemire's 64-bit fast range {@code Math.unsignedMultiplyHigh(h, numShards)}.</li>
     * </ul>
     */
    public static int uidShardForCount(final long uidHi, final long uidLo, final int numShards) {
        final long h = (uidHi ^ uidLo) * UID_FIB_MULT;
        if (Integer.bitCount(numShards) == 1) {
            return (int) ((h >>> 32) & (numShards - 1));
        }
        return (int) Math.unsignedMultiplyHigh(h, numShards);
    }

    /**
     * Lower unsigned 64-bit hash bound {@code ceil(shardId * 2^64 / numShards)} for non-power-of-two fast range.
     */
    public static long uidLo64(final int shardId, final int numShards) {
        validateShard(shardId, numShards);
        if (numShards == 1) {
            return 0L;
        }
        final BigInteger two64 = BigInteger.ONE.shiftLeft(64);
        final BigInteger n = BigInteger.valueOf(numShards);
        final BigInteger nMinus1 = BigInteger.valueOf(numShards - 1);
        return two64.multiply(BigInteger.valueOf(shardId)).add(nMinus1).divide(n).longValue();
    }

    /**
     * Inclusive unsigned 64-bit interval width {@code hi64 - lo64 - 1} for non-power-of-two fast range.
     */
    public static long uidMaxOffset64(final int shardId, final int numShards) {
        validateShard(shardId, numShards);
        if (numShards == 1) {
            return -1L;
        }
        final BigInteger two64 = BigInteger.ONE.shiftLeft(64);
        final BigInteger n = BigInteger.valueOf(numShards);
        final BigInteger nMinus1 = BigInteger.valueOf(numShards - 1);
        final BigInteger lo = two64.multiply(BigInteger.valueOf(shardId)).add(nMinus1).divide(n);
        final BigInteger hi = two64.multiply(BigInteger.valueOf(shardId + 1L)).add(nMinus1).divide(n);
        return hi.subtract(lo).subtract(BigInteger.ONE).longValue();
    }

    /**
     * Returns whether {@code numShards} uses the 64-bit owner-mask fast path for symbol sharding:
     * all counts in {@code [2, 8]} (zero imbalance for 2/4/8, {@code <= 10.9%} bucket spread for 3/5/6/7)
     * plus powers of two up to 64 (zero imbalance).
     */
    public static boolean usesSymbolBitMask64(final int numShards) {
        return (numShards >= 2 && numShards <= 8)
                || (numShards <= 64 && Integer.bitCount(numShards) == 1);
    }

    /**
     * Precomputed 64-bit symbol owner mask for {@code shardId}:
     * <ul>
     *     <li>{@code -1L} when {@code numShards == 1} (owns all symbols);</li>
     *     <li>non-zero bitmask when {@link #usesSymbolBitMask64(int)} is true, tested via
     *         {@code ((mask >>> symbol) & 1L) != 0L};</li>
     *     <li>{@code 0L} when Lemire 32-bit {@code fastmod} must be used.</li>
     * </ul>
     */
    public static long symbolOwnerMask64(final int shardId, final int numShards) {
        validateShard(shardId, numShards);
        if (numShards == 1) {
            return -1L;
        }
        if (!usesSymbolBitMask64(numShards)) {
            return 0L;
        }
        long mask = 0L;
        for (int i = 0; i < 64; i++) {
            if (i % numShards == shardId) {
                mask |= (1L << i);
            }
        }
        return mask;
    }

    /**
     * Lemire 32-bit fastmod reciprocal {@code ceil(2^64 / numShards)} (wraps to {@code 0L} for {@code numShards == 1}).
     */
    public static long symbolFastModC(final int numShards) {
        if (numShards < 1) {
            throw new IllegalArgumentException("Invalid number of shards " + numShards + " - must be >= 1");
        }
        return Long.divideUnsigned(-1L, numShards) + 1L;
    }

    /**
     * Additive offset {@code (numShards - shardId) % numShards} used to test {@code unsigned(symbol) % numShards == shardId}
     * via a divisibility check on {@code Integer.toUnsignedLong(symbol) + offset}.
     */
    public static long symbolShardOffset(final int shardId, final int numShards) {
        validateShard(shardId, numShards);
        return shardId == 0 ? 0L : (numShards - shardId);
    }
}
