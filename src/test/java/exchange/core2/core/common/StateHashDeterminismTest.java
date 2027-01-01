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

import exchange.core2.core.common.api.reports.StateHashReportResult;
import exchange.core2.core.orderbook.OrderBookDirectImpl.DirectOrder;
import net.openhft.chronicle.bytes.Bytes;
import org.junit.jupiter.api.Test;

import java.util.TreeMap;

import static exchange.core2.core.common.api.reports.StateHashReportResult.SubmoduleType.MATCHING_ORDER_BOOKS;
import static exchange.core2.core.common.api.reports.StateHashReportResult.SubmoduleType.RISK_USER_PROFILE_SERVICE;
import static exchange.core2.core.common.api.reports.StateHashReportResult.createKey;
import static org.junit.jupiter.api.Assertions.assertEquals;

// Fixed values catch enum identity hashes even when both sides of a round trip run in the same JVM.
class StateHashDeterminismTest {

    @Test
    void profileUsesStatusCode() {
        assertEquals(917_979_874, new UserProfile(1L, 2L, UserStatus.ACTIVE).stateHash());
        assertEquals(917_979_875, new UserProfile(1L, 2L, UserStatus.SUSPENDED).stateHash());
    }

    @Test
    void bothOrderBooksUseActionCode() {
        checkOrder(OrderAction.ASK, 57_497_140);
        checkOrder(OrderAction.BID, 945_000_821);
    }

    private static void checkOrder(OrderAction action, int expected) {
        final var order = new Order(1L, 2L, 100L, 5L, 2L, 110L, action, 3L, 4L, -1L, -1L, 1234L);
        assertEquals(expected, order.stateHash());
        final var bytes = Bytes.allocateElasticOnHeap();
        try {
            order.writeMarshallable(bytes);
            assertEquals(expected, new DirectOrder(bytes).stateHash());
        } finally {
            bytes.releaseLast();
        }
    }

    @Test
    void reportUsesShardIdAndSubmoduleCode() {
        final var hashes = new TreeMap<StateHashReportResult.SubmoduleKey, Integer>();
        hashes.put(createKey(0, MATCHING_ORDER_BOOKS), -31);
        hashes.put(createKey(2, RISK_USER_PROFILE_SERVICE), 17);
        assertEquals(3_601_735, new StateHashReportResult(hashes).getStateHash());
    }

    @Test
    void reportHashIsIndependentOfInputMapOrder() {
        final var entries = new TreeMap<StateHashReportResult.SubmoduleKey, Integer>();
        final var orderBooksKey = createKey(0, MATCHING_ORDER_BOOKS);
        final var userProfileKey = createKey(2, RISK_USER_PROFILE_SERVICE);
        entries.put(orderBooksKey, -31);
        entries.put(userProfileKey, 17);

        final var reversed = entries.descendingMap();
        final var naturalReport = new StateHashReportResult(entries);
        final var reversedReport = new StateHashReportResult(reversed);

        assertEquals(naturalReport, reversedReport);
        assertEquals(3_601_735, naturalReport.getStateHash());
        assertEquals(naturalReport.getStateHash(), reversedReport.getStateHash());
        // Verify computing the hash leaves the caller's map order and contents intact
        assertEquals(java.util.List.of(orderBooksKey, userProfileKey), new java.util.ArrayList<>(reversed.keySet()));
        assertEquals(2, reversed.size());
    }
}
