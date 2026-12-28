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

import exchange.core2.core.common.api.binary.BatchAddSymbolsCommand;
import exchange.core2.core.common.api.reports.StateHashReportResult;
import exchange.core2.core.orderbook.OrderBookDirectImpl.DirectOrder;
import exchange.core2.tests.util.TestConstants;
import net.openhft.chronicle.bytes.Bytes;
import org.junit.jupiter.api.Test;

import java.util.HashSet;
import java.util.List;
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
    void equalSymbolSpecificationsAndBatchCommandsHashEqually() {
        final var a = TestConstants.SYMBOLSPEC_EUR_USD;
        final var b = new CoreSymbolSpecification(a.symbolId, a.type, a.baseCurrency, a.quoteCurrency,
                a.baseScaleK, a.quoteScaleK, a.takerFee, a.makerFee, a.marginBuy, a.marginSell);

        assertEquals(a, b);
        assertEquals(a.stateHash(), b.stateHash());
        assertEquals(a.hashCode(), b.hashCode());
        assertEquals(a.stateHash(), a.hashCode());

        final var batchA = new BatchAddSymbolsCommand(a);
        final var batchB = new BatchAddSymbolsCommand(b);
        assertEquals(batchA, batchB);
        assertEquals(batchA.hashCode(), batchB.hashCode());
        assertEquals(1, new HashSet<>(List.of(batchA, batchB)).size());
    }
}
