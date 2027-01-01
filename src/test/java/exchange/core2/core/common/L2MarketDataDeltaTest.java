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
package exchange.core2.core.common;

import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.stream.LongStream;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

final class L2MarketDataDeltaTest {

    private static final int ROWS = 100;

    @Test
    void keepsEveryRowWhenBothSidesOutgrowTheInlineBuffer() {
        final L2MarketDataDelta delta = new L2MarketDataDelta(new L2MarketDataDelta.OverflowPool());
        assertTrue(delta.isEmpty());
        fill(delta);
        assertFalse(delta.isEmpty());
        assertRows(delta);
    }

    @Test
    void copyDoesNotShareStorageWithTheReusedBuffer() {
        final L2MarketDataDelta delta = new L2MarketDataDelta(new L2MarketDataDelta.OverflowPool());
        fill(delta);
        delta.previousUpdateSeq = 7;
        final L2MarketDataDelta copy = delta.copy();

        Arrays.fill(delta.askPrices, -1);
        Arrays.fill(delta.bidVolumes, -1);
        delta.releaseOverflow();
        delta.resetRows();

        assertRows(copy);
        assertEquals(7, copy.previousUpdateSeq);
    }

    @Test
    void releasedBlocksAreReusedByAnotherBuffer() {
        final L2MarketDataDelta.OverflowPool pool = new L2MarketDataDelta.OverflowPool();
        final L2MarketDataDelta first = new L2MarketDataDelta(pool);
        final long[] inline = first.askPrices;
        first.append(OrderAction.ASK, 1, 1, 1);
        assertSame(inline, first.askPrices);
        for (int i = 0; i < ROWS; i++) {
            first.append(OrderAction.ASK, i, 1, 1);
        }
        final long[] overflow = first.askPrices;
        assertNotSame(inline, overflow);
        first.releaseOverflow();
        assertSame(inline, first.askPrices);

        final L2MarketDataDelta second = new L2MarketDataDelta(pool);
        for (int i = 0; i < ROWS; i++) {
            second.append(OrderAction.ASK, i, 1, 1);
        }
        assertSame(overflow, second.askPrices);
    }

    private static void fill(L2MarketDataDelta delta) {
        for (int i = 0; i < ROWS; i++) {
            delta.append(OrderAction.ASK, 1_000 + i, 2_000 + i, 3_000 + i);
            delta.append(OrderAction.BID, 4_000 + i, 5_000 + i, 6_000 + i);
        }
    }

    private static void assertRows(L2MarketDataDelta delta) {
        assertColumn(1_000, delta.askSize, delta.askPrices);
        assertColumn(2_000, delta.askSize, delta.askVolumes);
        assertColumn(3_000, delta.askSize, delta.askOrders);
        assertColumn(4_000, delta.bidSize, delta.bidPrices);
        assertColumn(5_000, delta.bidSize, delta.bidVolumes);
        assertColumn(6_000, delta.bidSize, delta.bidOrders);
    }

    private static void assertColumn(long first, int size, long[] column) {
        assertEquals(ROWS, size);
        assertArrayEquals(LongStream.range(first, first + ROWS).toArray(), Arrays.copyOf(column, size));
    }
}
