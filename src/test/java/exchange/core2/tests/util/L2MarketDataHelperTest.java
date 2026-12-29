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
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class L2MarketDataHelperTest {

    @Test
    void ignoresStaleLevelsBeyondActiveSizes() {
        final var data = new L2MarketData(2, 2);
        data.askSize = 1;
        data.askPrices[0] = 100;
        data.askPrices[1] = 110;
        data.askOrders[0] = data.askOrders[1] = 1;
        data.askVolumes[0] = data.askVolumes[1] = 1;
        data.bidSize = 0;
        data.bidPrices[0] = 90;
        data.bidPrices[1] = 80;
        data.bidOrders[0] = data.bidOrders[1] = 1;
        data.bidVolumes[0] = data.bidVolumes[1] = 1;

        final var helper = new L2MarketDataHelper(data);
        final var rebuilt = helper.build();

        assertEquals(data, rebuilt);
        assertArrayEquals(new long[]{100}, rebuilt.askPrices);
        assertArrayEquals(new long[]{1}, rebuilt.askVolumes);
        assertArrayEquals(new long[]{1}, rebuilt.askOrders);
        assertArrayEquals(new long[0], rebuilt.bidPrices);
        assertArrayEquals(new long[0], rebuilt.bidVolumes);
        assertArrayEquals(new long[0], rebuilt.bidOrders);
        assertEquals(100, helper.aggregateBuyBudget(1));
        assertThrows(IllegalArgumentException.class, () -> helper.aggregateBuyBudget(2));
        assertThrows(IllegalArgumentException.class, () -> helper.aggregateSellExpectation(1));
    }

    @Test
    void handlesEmptySnapshotWithNullBackingArrays() {
        final var data = new L2MarketData(null, null, null, null, null, null);
        final var helper = new L2MarketDataHelper(data);
        final var rebuilt = helper.build();

        assertEquals(data, rebuilt);
        assertEquals(0, rebuilt.askSize);
        assertEquals(0, rebuilt.bidSize);
        assertArrayEquals(new long[0], rebuilt.askPrices);
        assertArrayEquals(new long[0], rebuilt.askVolumes);
        assertArrayEquals(new long[0], rebuilt.askOrders);
        assertArrayEquals(new long[0], rebuilt.bidPrices);
        assertArrayEquals(new long[0], rebuilt.bidVolumes);
        assertArrayEquals(new long[0], rebuilt.bidOrders);
        assertThrows(IllegalArgumentException.class, () -> helper.aggregateBuyBudget(1));
        assertThrows(IllegalArgumentException.class, () -> helper.aggregateSellExpectation(1));
    }
}
