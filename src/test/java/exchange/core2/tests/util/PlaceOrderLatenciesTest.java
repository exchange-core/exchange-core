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

import exchange.core2.core.common.OrderType;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class PlaceOrderLatenciesTest {

    @Test
    void eachPlacementFallsIntoExactlyOneBucket() {
        final PlaceOrderLatencies latencies = new PlaceOrderLatencies();

        latencies.record(OrderType.GTC, 100);
        latencies.record(OrderType.IOC, 200);
        latencies.record(OrderType.FOK_BUDGET, 300);

        assertEquals(1, latencies.gtc.getTotalCount());
        assertEquals(1, latencies.ioc.getTotalCount());
        assertEquals(1, latencies.fokBudget.getTotalCount());
        assertTrue(latencies.gtc.valuesAreEquivalent(100, latencies.gtc.getMaxValue()));
        assertTrue(latencies.ioc.valuesAreEquivalent(200, latencies.ioc.getMaxValue()));
        assertTrue(latencies.fokBudget.valuesAreEquivalent(300, latencies.fokBudget.getMaxValue()));
    }

    @Test
    void otherImmediateTypesStayInTheIocBucket() {
        final PlaceOrderLatencies latencies = new PlaceOrderLatencies();

        latencies.record(OrderType.IOC_BUDGET, 10);
        latencies.record(OrderType.FOK, 20);

        assertEquals(2, latencies.ioc.getTotalCount());
        assertEquals(0, latencies.fokBudget.getTotalCount());
    }

    @Test
    void reportResetsEveryBucketIncludingEmptyOnes() {
        final PlaceOrderLatencies latencies = new PlaceOrderLatencies();
        latencies.record(OrderType.GTC, 100);
        latencies.record(OrderType.FOK_BUDGET, 300);

        latencies.reportAndReset();

        assertEquals(0, latencies.gtc.getTotalCount());
        assertEquals(0, latencies.ioc.getTotalCount());
        assertEquals(0, latencies.fokBudget.getTotalCount());
        assertEquals(0, latencies.gtc.getMaxValue());
        assertEquals(0, latencies.ioc.getMaxValue());
        assertEquals(0, latencies.fokBudget.getMaxValue());
    }
}
