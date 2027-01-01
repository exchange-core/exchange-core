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
import org.HdrHistogram.Histogram;

/**
 * Latencies of placed orders by order type. A placement falls into exactly one bucket: GTC, FOK_BUDGET, or IOC for every
 * other immediate order type.
 */
final class PlaceOrderLatencies {

    final Histogram gtc = new Histogram(Integer.MAX_VALUE, 2);
    final Histogram ioc = new Histogram(Integer.MAX_VALUE, 2);
    final Histogram fokBudget = new Histogram(Integer.MAX_VALUE, 2);

    void record(final OrderType orderType, final long latencyNs) {
        histogramFor(orderType).recordValue(latencyNs);
    }

    private Histogram histogramFor(final OrderType orderType) {
        return switch (orderType) {
            case GTC -> gtc;
            case FOK_BUDGET -> fokBudget;
            default -> ioc;
        };
    }

    /** Reports the buckets that have samples and resets all of them; an empty bucket is not shown as a zero latency. */
    void reportAndReset() {
        report("Place GTC", gtc);
        report("Place IOC", ioc);
        report("Place FOK_BUDGET", fokBudget);
    }

    private static void report(final String label, final Histogram histogram) {
        if (histogram.getTotalCount() == 0) {
            LatencyTestsModule.log.info("  {} no samples", label);
        } else {
            LatencyTestsModule.reportAndReset(label, histogram);
        }
        histogram.reset();
    }
}
