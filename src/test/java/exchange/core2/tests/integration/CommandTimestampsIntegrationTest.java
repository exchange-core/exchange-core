/*
 * Copyright 2026 Maksim Zheravin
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
package exchange.core2.tests.integration;

import exchange.core2.core.ExchangeApi;
import exchange.core2.core.common.Order;
import exchange.core2.core.common.api.ApiPersistState;
import exchange.core2.core.common.api.ApiPlaceOrder;
import exchange.core2.core.common.cmd.OrderCommand;
import exchange.core2.core.common.config.InitialStateConfiguration;
import exchange.core2.core.common.config.PerformanceConfiguration;
import exchange.core2.core.common.config.PipelineType;
import exchange.core2.core.common.config.SerializationConfiguration;
import exchange.core2.tests.util.ExchangeTestContainer;
import org.junit.jupiter.api.DynamicTest;
import org.junit.jupiter.api.TestFactory;

import java.util.Arrays;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Stream;

import static exchange.core2.core.common.OrderAction.ASK;
import static exchange.core2.core.common.OrderType.GTC;
import static exchange.core2.core.common.cmd.CommandResultCode.SUCCESS;
import static exchange.core2.tests.util.TestConstants.CURRENECY_ETH;
import static exchange.core2.tests.util.TestConstants.SYMBOLSPEC_ETH_XBT;
import static exchange.core2.tests.util.TestConstants.SYMBOL_EXCHANGE;
import static exchange.core2.tests.util.TestConstants.UID_1;
import static exchange.core2.tests.util.TestConstants.orderIdOf;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * The exchange time of commands on every pipeline: assigned from the configured clock, never decreasing,
 * stored in resting orders, and reproduced by a journal replay.
 */
final class CommandTimestampsIntegrationTest {

    private static final long T = 1_780_000_000_000_000_000L;

    // a caller's time must be ignored
    private static final long CALLER_TIME = 42L;

    @TestFactory
    Stream<DynamicTest> commandsGetExchangeTime() {
        return Arrays.stream(PipelineType.values())
                .map(type -> DynamicTest.dynamicTest(type.name(), () -> commandsGetExchangeTime(type)));
    }

    @TestFactory
    Stream<DynamicTest> replayKeepsJournaledTime() {
        return Arrays.stream(PipelineType.values())
                .map(type -> DynamicTest.dynamicTest(type.name(), () -> replayKeepsJournaledTime(type)));
    }

    private static void commandsGetExchangeTime(final PipelineType type) throws Exception {
        final AtomicLong wallClock = new AtomicLong(T);

        try (ExchangeTestContainer container = ExchangeTestContainer.create(perfCfg(type, wallClock))) {
            container.addSymbol(SYMBOLSPEC_ETH_XBT);
            container.createUserWithMoney(UID_1, CURRENECY_ETH, 100_000_000);
            final ExchangeApi api = container.getApi();

            wallClock.set(T + 500);
            assertEquals(T + 500, place(api, 1).timestamp);

            // the clock steps back: the time stays
            wallClock.set(T + 100);
            assertEquals(T + 500, place(api, 2).timestamp);

            wallClock.set(T + 900);
            assertEquals(T + 900, place(api, 3).timestamp);

            final Map<UUID, Order> orders = container.getUserProfile(UID_1).fetchIndexedOrders();
            assertEquals(T + 500, orders.get(orderIdOf(1)).timestamp);
            assertEquals(T + 500, orders.get(orderIdOf(2)).timestamp);
            assertEquals(T + 900, orders.get(orderIdOf(3)).timestamp);
        }
    }

    private static void replayKeepsJournaledTime(final PipelineType type) throws Exception {
        final String exchangeId = ExchangeTestContainer.timeBasedExchangeId() + type.ordinal();
        final long stateId = System.currentTimeMillis() * 1000 + type.ordinal();

        final AtomicLong wallClock = new AtomicLong(T);
        try (ExchangeTestContainer container = ExchangeTestContainer.create(
                perfCfg(type, wallClock),
                InitialStateConfiguration.cleanStartJournaling(exchangeId),
                SerializationConfiguration.DISK_JOURNALING)) {

            container.addSymbol(SYMBOLSPEC_ETH_XBT);
            container.createUserWithMoney(UID_1, CURRENECY_ETH, 100_000_000);
            final ExchangeApi api = container.getApi();
            assertEquals(SUCCESS, api.submitCommandAsync(ApiPersistState.builder().dumpId(stateId).build()).get(5, SECONDS));

            wallClock.set(T + 5_000);
            assertEquals(T + 5_000, place(api, 1).timestamp);
            wallClock.set(T + 6_000);
            assertEquals(T + 6_000, place(api, 2).timestamp);
        }

        // the clock of the restarted exchange is behind the journal
        final AtomicLong restartClock = new AtomicLong(T + 2_000);
        try (ExchangeTestContainer restored = ExchangeTestContainer.create(
                perfCfg(type, restartClock),
                InitialStateConfiguration.lastKnownStateFromJournal(exchangeId, stateId, 0L),
                SerializationConfiguration.DISK_JOURNALING)) {

            final Map<UUID, Order> orders = restored.getUserProfile(UID_1).fetchIndexedOrders();
            assertEquals(T + 5_000, orders.get(orderIdOf(1)).timestamp);
            assertEquals(T + 6_000, orders.get(orderIdOf(2)).timestamp);

            assertEquals(T + 6_000, place(restored.getApi(), 3).timestamp);
            restartClock.set(T + 8_000);
            assertEquals(T + 8_000, place(restored.getApi(), 4).timestamp);
        }
    }

    private static OrderCommand place(final ExchangeApi api, final long orderId) throws Exception {
        final ApiPlaceOrder order = ApiPlaceOrder.builder()
                .symbol(SYMBOL_EXCHANGE).uid(UID_1).action(ASK).orderType(GTC)
                .orderId(orderIdOf(orderId)).price(1600 + orderId).size(1)
                .build();
        order.timestamp = CALLER_TIME;
        final OrderCommand result = api.submitCommandAsyncFullResponse(order).get(5, SECONDS);
        assertEquals(SUCCESS, result.resultCode);
        return result;
    }

    private static PerformanceConfiguration perfCfg(final PipelineType type, final AtomicLong clock) {
        return PerformanceConfiguration.baseBuilder()
                .pipelineType(type)
                .epochNanoClock(clock::get)
                .build();
    }
}
