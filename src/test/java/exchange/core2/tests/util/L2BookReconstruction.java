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
package exchange.core2.tests.util;

import exchange.core2.core.common.L2MarketData;
import exchange.core2.core.common.L2MarketDataDelta;

import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** A consumer-side view of the book, built from absolute L2 updates. */
public final class L2BookReconstruction {

    private final Map<Long, Level> asks;
    private final Map<Long, Level> bids;

    public L2BookReconstruction() {
        this.asks = new HashMap<>();
        this.bids = new HashMap<>();
    }

    public L2BookReconstruction(L2MarketData snapshot) {
        this.asks = snapshotRows(snapshot.askSize, snapshot.askPrices, snapshot.askVolumes, snapshot.askOrders);
        this.bids = snapshotRows(snapshot.bidSize, snapshot.bidPrices, snapshot.bidVolumes, snapshot.bidOrders);
    }

    private record Level(long volume, long orders) {
    }

    public void applyAndCheck(L2MarketDataDelta delta, L2MarketData snapshot, String context) {
        apply(asks, delta.askSize, delta.askPrices, delta.askVolumes, delta.askOrders, context);
        apply(bids, delta.bidSize, delta.bidPrices, delta.bidVolumes, delta.bidOrders, context);
        assertMatches(snapshot, context);
    }

    public void assertMatches(L2MarketData snapshot, String context) {
        assertEquals(snapshotRows(snapshot.askSize, snapshot.askPrices, snapshot.askVolumes, snapshot.askOrders), asks, context);
        assertEquals(snapshotRows(snapshot.bidSize, snapshot.bidPrices, snapshot.bidVolumes, snapshot.bidOrders), bids, context);
    }

    private static void apply(Map<Long, Level> book, int size, long[] prices, long[] volumes, long[] orders,
                              String context) {
        final Set<Long> touched = new HashSet<>();
        for (int i = 0; i < size; i++) {
            assertTrue(touched.add(prices[i]), context);
            if (orders[i] == 0) {
                assertEquals(0, volumes[i], context);
                assertNotNull(book.remove(prices[i]), context);
            } else {
                final Level level = new Level(volumes[i], orders[i]);
                assertNotEquals(level, book.put(prices[i], level), context);
            }
        }
    }

    private static Map<Long, Level> snapshotRows(int size, long[] prices, long[] volumes, long[] orders) {
        final Map<Long, Level> rows = new HashMap<>();
        for (int i = 0; i < size; i++) {
            rows.put(prices[i], new Level(volumes[i], orders[i]));
        }
        return rows;
    }
}
