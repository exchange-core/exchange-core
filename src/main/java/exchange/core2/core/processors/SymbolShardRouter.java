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

/**
 * Maps a symbol id to its owning {@link MatchingEngineRouter} shard index in {@code [0, numShards)}.
 * Always agrees with {@link MatchingEngineRouter#symbolForThisHandler(int)}.
 */
public final class SymbolShardRouter {

    private final int numShards;
    private final byte[] table64;
    private final long fastModC;

    public SymbolShardRouter(final int numShards) {
        Sharding.validateCount(numShards);
        this.numShards = numShards;
        if (numShards == 1) {
            this.table64 = null;
            this.fastModC = 0L;
        } else if (Sharding.usesSymbolBitMask64(numShards)) {
            final byte[] table = new byte[64];
            for (int i = 0; i < 64; i++) {
                table[i] = (byte) (i % numShards);
            }
            this.table64 = table;
            this.fastModC = 0L;
        } else {
            this.table64 = null;
            this.fastModC = Sharding.symbolFastModC(numShards);
        }
    }

    public int shardOf(final int symbol) {
        if (numShards == 1) {
            return 0;
        }
        if (table64 != null) {
            return table64[symbol & 63];
        }
        return (int) Math.unsignedMultiplyHigh(fastModC * Integer.toUnsignedLong(symbol), numShards);
    }
}
