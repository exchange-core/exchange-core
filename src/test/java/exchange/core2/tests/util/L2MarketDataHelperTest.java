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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class L2MarketDataHelperTest {

    @Test
    void rebuildsOnlyTheActiveLevels() {
        final L2MarketData data = new L2MarketData(2, 2);
        data.askSize = 1;
        data.bidSize = 0;
        data.askPrices[0] = 100;
        data.askPrices[1] = 110;
        data.askOrders[0] = data.askOrders[1] = 1;
        data.askVolumes[0] = data.askVolumes[1] = 1;

        final L2MarketDataHelper helper = new L2MarketDataHelper(data);
        final L2MarketData rebuilt = helper.build();

        assertEquals(data, rebuilt);
        assertEquals(1, rebuilt.askSize);
        assertEquals(0, rebuilt.bidSize);
        assertEquals(100, helper.aggregateBuyBudget(1));
        assertThrows(IllegalArgumentException.class, () -> helper.aggregateBuyBudget(2));
    }

    @Test
    void handlesEmptySidesWithoutBackingArrays() {
        final L2MarketData data = new L2MarketData(null, null, null, null, null, null);
        final L2MarketDataHelper helper = new L2MarketDataHelper(data);

        assertEquals(data, helper.build());
        assertThrows(IllegalArgumentException.class, () -> helper.aggregateBuyBudget(1));
        assertThrows(IllegalArgumentException.class, () -> helper.aggregateSellExpectation(1));
    }
}
