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
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.stream.Stream;

import static exchange.core2.core.common.api.reports.StateHashReportResult.SubmoduleType.MATCHING_ORDER_BOOKS;
import static exchange.core2.core.common.api.reports.StateHashReportResult.SubmoduleType.RISK_LAST_PRICE_CACHE;
import static exchange.core2.core.common.api.reports.StateHashReportResult.createKey;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

class StateHashReportResultTest {

    private final StateHashReportQuery query = new StateHashReportQuery();

    @Test
    void emptyReportsHaveIndependentMaps() {
        final var first = query.createResult(Stream.empty()).getHashCodes();
        final var second = query.createResult(Stream.empty()).getHashCodes();
        assertNotSame(first, second);
        first.put(createKey(1, MATCHING_ORDER_BOOKS), 10);
        assertTrue(second.isEmpty());
        assertTrue(query.createResult(Stream.empty()).getHashCodes().isEmpty());
    }

    @Test
    void mergedReportsKeepSortedKeysAndUseTheLastValueForDuplicates() {
        final var books = createKey(1, MATCHING_ORDER_BOOKS);
        final var prices = createKey(2, RISK_LAST_PRICE_CACHE);
        final var first = Bytes.allocateElasticOnHeap();
        final var second = Bytes.allocateElasticOnHeap();
        try {
            new StateHashReportResult(new TreeMap<>(Map.of(books, 10))).writeMarshallable(first);
            new StateHashReportResult(new TreeMap<>(Map.of(prices, 20, books, 30))).writeMarshallable(second);

            for (boolean parallel : new boolean[]{false, true}) {
                first.readPosition(0);
                second.readPosition(0);
                // Each buffer is handed off to exactly one stream reader.
                first.singleThreadedCheckReset();
                second.singleThreadedCheckReset();
                final var parts = Stream.<BytesIn>of(first, second);
                final var merged = query.createResult(parallel ? parts.parallel() : parts).getHashCodes();
                assertEquals(Map.of(books, 30, prices, 20), merged);
                assertEquals(List.of(prices, books), List.copyOf(merged.keySet()));
            }
        } finally {
            first.releaseLast();
            second.releaseLast();
        }
    }
}
