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

import exchange.core2.core.common.CoreSymbolSpecification;
import exchange.core2.core.common.Order;
import exchange.core2.core.common.OrderAction;
import exchange.core2.core.common.PositionDirection;
import exchange.core2.core.common.SymbolType;
import exchange.core2.core.common.UserStatus;
import org.eclipse.collections.impl.map.mutable.primitive.IntLongHashMap;
import org.eclipse.collections.impl.map.mutable.primitive.IntObjectHashMap;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

class SingleUserReportResultTest {

    private static final UUID UID = new UUID(1L, 2L);

    private static SingleUserReportResult.Position position(long pendingBuySize) {
        return new SingleUserReportResult.Position(
                840, PositionDirection.LONG, 10L, 1_600L, 25L, 0L, pendingBuySize);
    }

    private static SingleUserReportResult report(SingleUserReportResult.Position position) {
        final IntLongHashMap accounts = new IntLongHashMap();
        accounts.put(840, 100_000L);
        final IntObjectHashMap<SingleUserReportResult.Position> positions = new IntObjectHashMap<>();
        positions.put(1, position);
        return SingleUserReportResult.createFromRiskEngineFound(UID, UserStatus.ACTIVE, accounts, positions);
    }

    @Test
    void equalPositionValuesMakeEqualReports() {
        final SingleUserReportResult first = report(position(1L));
        final SingleUserReportResult second = report(position(1L));

        assertNotSame(first.getPositions().get(1), second.getPositions().get(1));
        assertEquals(first, second);
        assertEquals(first.hashCode(), second.hashCode());
    }

    @Test
    void aChangedPositionFieldBreaksReportEquality() {
        assertNotEquals(report(position(1L)), report(position(2L)));
    }

    private static CoreSymbolSpecification spec(int symbolId, SymbolType type) {
        return CoreSymbolSpecification.builder()
                .symbolId(symbolId).type(type).baseCurrency(1).quoteCurrency(2)
                .baseScaleK(10L).quoteScaleK(100L).takerFee(5L).makerFee(2L)
                .build();
    }

    private static Order order(OrderAction action) {
        return Order.builder()
                .orderId(new UUID(0L, 7L)).price(3L).reserveBidPrice(4L).size(6L).filled(1L).action(action)
                .orderTakerFee(-1L).orderMakerFee(-1L)
                .build();
    }

    private static SingleUserReportResult reportWithOrders(int... symbols) {
        final IntObjectHashMap<List<Order>> orders = new IntObjectHashMap<>();
        for (int symbol : symbols) {
            orders.put(symbol, List.of(order(OrderAction.BID), order(OrderAction.ASK)));
        }
        return SingleUserReportResult.createFromMatchingEngine(UID, orders);
    }

    @Test
    void orderHoldsAddUpSpotSymbolsThatReuseAnOrderId() {
        final IntLongHashMap holds = reportWithOrders(1, 2, 3).calculateOrderHolds(
                symbol -> spec(symbol, symbol == 3 ? SymbolType.FUTURES_CONTRACT : SymbolType.CURRENCY_EXCHANGE_PAIR));

        // per spot symbol: ask 5 lots * 10, bid 5 lots * (4 * 100 + symbol taker fee 5)
        assertEquals(IntLongHashMap.newWithKeysValues(1, 100L, 2, 4_050L), holds);
    }

    @Test
    void orderHoldsAreEmptyWithoutOrders() {
        assertEquals(new IntLongHashMap(), reportWithOrders().calculateOrderHolds(symbol -> null));
        assertEquals(new IntLongHashMap(), report(position(1L)).calculateOrderHolds(symbol -> null));
    }

    @Test
    void orderHoldsAreRejectedWhenAnySymbolSpecificationIsMissing() {
        final SingleUserReportResult report = reportWithOrders(1, 2);

        assertThrows(IllegalStateException.class, () -> report.calculateOrderHolds(
                symbol -> symbol == 1 ? spec(symbol, SymbolType.CURRENCY_EXCHANGE_PAIR) : null));
    }
}
