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
package exchange.core2.core.common.api.reports;

import net.openhft.chronicle.bytes.Bytes;
import net.openhft.chronicle.bytes.BytesIn;
import org.eclipse.collections.impl.map.mutable.primitive.IntLongHashMap;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class TotalCurrencyBalanceReportResultTest {

    private static final int CURRENCY = 840;
    private static final int SYMBOL = 11;

    private static IntLongHashMap map(final int key, final long value) {
        final IntLongHashMap map = new IntLongHashMap();
        map.put(key, value);
        return map;
    }

    private static TotalCurrencyBalanceReportResult riskA() {
        return new TotalCurrencyBalanceReportResult(
                map(CURRENCY, 400),
                map(CURRENCY, 2),
                map(CURRENCY, -1_000),
                map(CURRENCY, 20),
                null,
                map(SYMBOL, 5),
                null);
    }

    private static TotalCurrencyBalanceReportResult riskB() {
        return new TotalCurrencyBalanceReportResult(
                map(CURRENCY, 500),
                map(CURRENCY, 3),
                null,
                null,
                null,
                null,
                map(SYMBOL, 5));
    }

    private static TotalCurrencyBalanceReportResult matching() {
        return TotalCurrencyBalanceReportResult.ofOrderBalances(map(CURRENCY, 75));
    }

    private static Bytes<?> serialize(final TotalCurrencyBalanceReportResult result) {
        final Bytes<?> bytes = Bytes.allocateElasticOnHeap();
        result.writeMarshallable(bytes);
        return bytes;
    }

    @Test
    void mergePartialReportsInAnyOrder() {
        final List<List<TotalCurrencyBalanceReportResult>> orders = List.of(
                List.of(matching(), riskA(), riskB()),
                List.of(riskA(), matching(), riskB()),
                List.of(riskA(), riskB(), matching()));

        for (final List<TotalCurrencyBalanceReportResult> order : orders) {
            final List<Bytes<?>> buffers = order.stream()
                    .map(TotalCurrencyBalanceReportResultTest::serialize)
                    .toList();
            try {
                for (final Bytes<?> buffer : buffers) {
                    buffer.readPosition(0);
                    buffer.singleThreadedCheckReset();
                }
                final TotalCurrencyBalanceReportResult merged = TotalCurrencyBalanceReportResult.merge(
                        buffers.stream().map(buffer -> (BytesIn) buffer));

                assertEquals(map(CURRENCY, 900), merged.getAccountBalances());
                assertEquals(map(CURRENCY, 5), merged.getFees());
                assertEquals(map(CURRENCY, -1_000), merged.getAdjustments());
                assertEquals(map(CURRENCY, 20), merged.getSuspends());
                assertEquals(map(CURRENCY, 75), merged.getOrdersBalances());
                assertEquals(map(SYMBOL, 5), merged.getOpenInterestLong());
                assertEquals(map(SYMBOL, 5), merged.getOpenInterestShort());
                assertEquals(map(CURRENCY, 995), merged.getClientsBalancesSum());
                assertEquals(map(CURRENCY, 0), merged.getGlobalBalancesSum());
                assertTrue(merged.isGlobalBalancesAllZero());
            } finally {
                for (final Bytes<?> buffer : buffers) {
                    buffer.releaseLast();
                }
            }
        }
    }

    @Test
    void mergeEmptyStreamDerivedBalances() {
        final TotalCurrencyBalanceReportResult merged = TotalCurrencyBalanceReportResult.merge(Stream.empty());

        assertNull(merged.getAccountBalances());
        assertNull(merged.getFees());
        assertNull(merged.getAdjustments());
        assertNull(merged.getSuspends());
        assertNull(merged.getOrdersBalances());
        assertNull(merged.getOpenInterestLong());
        assertNull(merged.getOpenInterestShort());
        assertEquals(new IntLongHashMap(), merged.getClientsBalancesSum());
        assertEquals(new IntLongHashMap(), merged.getGlobalBalancesSum());
        assertTrue(merged.isGlobalBalancesAllZero());
    }
}
