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
package exchange.core2.core.common.api;

import exchange.core2.core.common.OrderAction;
import exchange.core2.core.common.OrderType;
import org.junit.jupiter.api.Test;

import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertTrue;

class ApiPlaceOrderTest {

    private static ApiPlaceOrder order(OrderType orderType, long expireAt) {
        return ApiPlaceOrder.builder()
                .uid(UUID.randomUUID())
                .orderId(UUID.randomUUID())
                .symbol(1)
                .action(OrderAction.BID)
                .orderType(orderType)
                .price(100)
                .reservePrice(100)
                .size(1)
                .expireAt(expireAt)
                .build();
    }

    @Test
    void printsTheActualOrderTypeForEveryValue() {
        for (OrderType orderType : OrderType.values()) {
            final String text = order(orderType, 0L).toString();
            assertTrue(text.contains(" B:" + orderType.name() + ":100:1:"),
                    () -> orderType + " printed as " + text);
        }
    }

    @Test
    void keepsTheOptionalExpiryAfterTheFees() {
        final String text = order(OrderType.GTC, 123L).toString();
        assertTrue(text.endsWith(":orderTakerFee:-1:orderMakerFee:-1:expireAt:123]"), text);
    }
}
