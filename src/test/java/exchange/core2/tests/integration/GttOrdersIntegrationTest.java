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
import exchange.core2.core.common.MatcherEventType;
import exchange.core2.core.common.MatcherTradeEvent;
import exchange.core2.core.common.Order;
import exchange.core2.core.common.OrderAction;
import exchange.core2.core.common.OrderType;
import exchange.core2.core.common.api.ApiMoveOrder;
import exchange.core2.core.common.api.ApiPersistState;
import exchange.core2.core.common.api.ApiPlaceOrder;
import exchange.core2.core.common.api.reports.SingleUserReportResult;
import exchange.core2.core.common.cmd.CommandResultCode;
import exchange.core2.core.common.cmd.OrderCommand;
import exchange.core2.core.common.config.InitialStateConfiguration;
import exchange.core2.core.common.config.PerformanceConfiguration;
import exchange.core2.core.common.config.PipelineType;
import exchange.core2.core.common.config.SerializationConfiguration;
import exchange.core2.core.orderbook.IOrderBook;
import exchange.core2.core.orderbook.OrderBookDirectImpl;
import exchange.core2.tests.util.ExchangeTestContainer;
import org.junit.jupiter.api.DynamicTest;
import org.junit.jupiter.api.TestFactory;

import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Stream;

import static exchange.core2.core.common.MatcherEventType.EXPIRE;
import static exchange.core2.core.common.MatcherEventType.REJECT;
import static exchange.core2.core.common.MatcherEventType.TRADE;
import static exchange.core2.core.common.OrderAction.ASK;
import static exchange.core2.core.common.OrderAction.BID;
import static exchange.core2.core.common.OrderType.GTC;
import static exchange.core2.core.common.OrderType.IOC;
import static exchange.core2.core.common.cmd.CommandResultCode.INVALID_EXPIRE_TIME;
import static exchange.core2.core.common.cmd.CommandResultCode.MATCHING_ORDER_EXPIRED;
import static exchange.core2.core.common.cmd.CommandResultCode.SUCCESS;
import static exchange.core2.tests.util.TestConstants.CURRENECY_ETH;
import static exchange.core2.tests.util.TestConstants.CURRENECY_LTC;
import static exchange.core2.tests.util.TestConstants.CURRENECY_USD;
import static exchange.core2.tests.util.TestConstants.CURRENECY_XBT;
import static exchange.core2.tests.util.TestConstants.SYMBOLSPECFEE_XBT_LTC;
import static exchange.core2.tests.util.TestConstants.SYMBOLSPEC_ETH_XBT;
import static exchange.core2.tests.util.TestConstants.SYMBOLSPEC_EUR_USD;
import static exchange.core2.tests.util.TestConstants.SYMBOL_EXCHANGE;
import static exchange.core2.tests.util.TestConstants.SYMBOL_EXCHANGE_FEE;
import static exchange.core2.tests.util.TestConstants.SYMBOL_MARGIN;
import static exchange.core2.tests.util.TestConstants.UID_1;
import static exchange.core2.tests.util.TestConstants.UID_2;
import static exchange.core2.tests.util.TestConstants.UID_3;
import static exchange.core2.tests.util.TestConstants.UID_4;
import static exchange.core2.tests.util.TestConstants.orderIdOf;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * GTT orders on every pipeline and order book: validation of expireAt, expired resting orders cancelled when matching reaches them or
 * when they are moved, the holds of their owners released, and expireAt kept by snapshots and the journal.
 */
final class GttOrdersIntegrationTest {

    private static final long T = 1_780_000_000_000_000_000L;

    @TestFactory
    Stream<DynamicTest> exchangeMakersExpire() {
        return forAllPipelines(GttOrdersIntegrationTest::exchangeMakersExpire);
    }

    @TestFactory
    Stream<DynamicTest> marginMakerExpires() {
        return forAllPipelines(GttOrdersIntegrationTest::marginMakerExpires);
    }

    @TestFactory
    Stream<DynamicTest> invalidExpireAtIsRejected() {
        return forAllPipelines(GttOrdersIntegrationTest::invalidExpireAtIsRejected);
    }

    @TestFactory
    Stream<DynamicTest> moveOfExpiredOrderCancelsIt() {
        return forAllPipelines(GttOrdersIntegrationTest::moveOfExpiredOrderCancelsIt);
    }

    @TestFactory
    Stream<DynamicTest> recoveryKeepsExpireAt() {
        return forAllPipelines(GttOrdersIntegrationTest::recoveryKeepsExpireAt);
    }

    private static void exchangeMakersExpire(final Setup setup) throws Exception {
        final AtomicLong clock = new AtomicLong(T);
        try (ExchangeTestContainer container = ExchangeTestContainer.create(perfCfg(setup, clock))) {
            container.addSymbol(SYMBOLSPECFEE_XBT_LTC);
            container.createUserWithMoney(UID_1, CURRENECY_XBT, 10_000_000L);
            container.createUserWithMoney(UID_2, CURRENECY_LTC, 10_000_000_000L);
            container.createUserWithMoney(UID_3, CURRENECY_XBT, 5_000_000L);
            container.createUserWithMoney(UID_4, CURRENECY_LTC, 10_000_000_000L);
            container.addMoneyToUser(UID_4, CURRENECY_XBT, 1_000_000L);
            final ExchangeApi api = container.getApi();

            final OrderCommand ask = submit(api, order(SYMBOL_EXCHANGE_FEE, UID_1, 1, ASK, GTC, 10_000, 0, 10)
                    .expireAt(T + 1_000).build(), SUCCESS);
            // the result and the risk engines get expireAt
            assertEquals(T + 1_000, ask.expireAt);
            submit(api, order(SYMBOL_EXCHANGE_FEE, UID_2, 2, BID, GTC, 9_000, 9_500, 10)
                    .orderTakerFee(2_500).orderMakerFee(300).expireAt(T + 1_000).build(), SUCCESS);
            submit(api, order(SYMBOL_EXCHANGE_FEE, UID_3, 3, ASK, GTC, 10_050, 0, 5).build(), SUCCESS);

            assertEquals(T + 1_000, orders(container, UID_1).get(orderIdOf(1)).expireAt);
            assertEquals(T + 1_000, orders(container, UID_2).get(orderIdOf(2)).expireAt);
            assertEquals(0L, orders(container, UID_3).get(orderIdOf(3)).expireAt);

            // expired exactly at expireAt
            clock.set(T + 1_000);
            final OrderCommand buy = submit(api, order(SYMBOL_EXCHANGE_FEE, UID_4, 10, BID, IOC, 10_050, 10_050, 5).build(), SUCCESS);
            assertEquals(List.of(EXPIRE, TRADE), eventTypes(buy));
            final MatcherTradeEvent expiredAsk = buy.matcherEvent;
            assertEquals(orderIdOf(1), expiredAsk.getMatchedOrderId());
            assertEquals(UID_1, expiredAsk.getMatchedOrderUid());
            assertEquals(10L, expiredAsk.size);

            final OrderCommand sell = submit(api, order(SYMBOL_EXCHANGE_FEE, UID_4, 11, ASK, IOC, 9_000, 0, 1).build(), SUCCESS);
            assertEquals(List.of(REJECT, EXPIRE), eventTypes(sell));

            // the holds are back, nothing is left in the book
            assertEquals(10_000_000L, account(container, UID_1, CURRENECY_XBT));
            assertEquals(10_000_000_000L, account(container, UID_2, CURRENECY_LTC));
            assertTrue(orders(container, UID_1).isEmpty());
            assertTrue(orders(container, UID_2).isEmpty());
            assertTrue(orders(container, UID_3).isEmpty());
            assertTrue(container.totalBalanceReport().isGlobalBalancesAllZero());
        }
    }

    private static void marginMakerExpires(final Setup setup) throws Exception {
        final AtomicLong clock = new AtomicLong(T);
        try (ExchangeTestContainer container = ExchangeTestContainer.create(perfCfg(setup, clock))) {
            container.addSymbol(SYMBOLSPEC_EUR_USD);
            container.createUserWithMoney(UID_1, CURRENECY_USD, 1_000_000L);
            container.createUserWithMoney(UID_2, CURRENECY_USD, 1_000_000L);
            final ExchangeApi api = container.getApi();

            submit(api, order(SYMBOL_MARGIN, UID_1, 1, ASK, GTC, 1_000, 0, 10).expireAt(T + 1_000).build(), SUCCESS);
            assertEquals(10L, container.getUserProfile(UID_1).getPositions().get(SYMBOL_MARGIN).getPendingSellSize());

            clock.set(T + 2_000);
            final OrderCommand buy = submit(api, order(SYMBOL_MARGIN, UID_2, 2, BID, IOC, 1_000, 1_000, 1).build(), SUCCESS);
            assertEquals(List.of(REJECT, EXPIRE), eventTypes(buy));

            final SingleUserReportResult maker = container.getUserProfile(UID_1);
            assertTrue(maker.getPositions() == null || maker.getPositions().isEmpty(), () -> "positions: " + maker.getPositions());
            assertTrue(orders(container, UID_1).isEmpty());
            assertEquals(1_000_000L, account(container, UID_1, CURRENECY_USD));
            assertTrue(container.totalBalanceReport().isGlobalBalancesAllZero());
        }
    }

    private static void invalidExpireAtIsRejected(final Setup setup) throws Exception {
        final AtomicLong clock = new AtomicLong(T + 1_000);
        try (ExchangeTestContainer container = ExchangeTestContainer.create(perfCfg(setup, clock))) {
            container.addSymbol(SYMBOLSPEC_ETH_XBT);
            container.createUserWithMoney(UID_1, CURRENECY_ETH, 10_000_000L);
            final ExchangeApi api = container.getApi();

            submit(api, order(SYMBOL_EXCHANGE, UID_1, 1, ASK, GTC, 1_600, 0, 1).expireAt(T + 1_000).build(), INVALID_EXPIRE_TIME);
            submit(api, order(SYMBOL_EXCHANGE, UID_1, 2, ASK, GTC, 1_600, 0, 1).expireAt(T).build(), INVALID_EXPIRE_TIME);
            submit(api, order(SYMBOL_EXCHANGE, UID_1, 3, ASK, IOC, 1_600, 0, 1).expireAt(T + 5_000).build(), INVALID_EXPIRE_TIME);
            assertEquals(10_000_000L, account(container, UID_1, CURRENECY_ETH));
            assertTrue(orders(container, UID_1).isEmpty());

            submit(api, order(SYMBOL_EXCHANGE, UID_1, 4, ASK, GTC, 1_600, 0, 1).expireAt(T + 1_001).build(), SUCCESS);
            assertEquals(T + 1_001, orders(container, UID_1).get(orderIdOf(4)).expireAt);
        }
    }

    private static void moveOfExpiredOrderCancelsIt(final Setup setup) throws Exception {
        final AtomicLong clock = new AtomicLong(T);
        try (ExchangeTestContainer container = ExchangeTestContainer.create(perfCfg(setup, clock))) {
            container.addSymbol(SYMBOLSPECFEE_XBT_LTC);
            container.createUserWithMoney(UID_2, CURRENECY_LTC, 10_000_000_000L);
            final ExchangeApi api = container.getApi();

            submit(api, order(SYMBOL_EXCHANGE_FEE, UID_2, 1, BID, GTC, 9_000, 9_500, 10)
                    .orderTakerFee(2_500).orderMakerFee(300).expireAt(T + 1_000).build(), SUCCESS);
            submit(api, order(SYMBOL_EXCHANGE_FEE, UID_2, 2, BID, GTC, 8_000, 9_500, 3).expireAt(T + 5_000).build(), SUCCESS);

            clock.set(T + 1_000);
            final OrderCommand move = submit(api, new ApiMoveOrder(orderIdOf(1), 9_100, UID_2, SYMBOL_EXCHANGE_FEE), MATCHING_ORDER_EXPIRED);
            assertEquals(List.of(MatcherEventType.REDUCE), eventTypes(move));
            // a live order moves and keeps its expiration
            submit(api, new ApiMoveOrder(orderIdOf(2), 8_100, UID_2, SYMBOL_EXCHANGE_FEE), SUCCESS);

            final Map<UUID, Order> orders = orders(container, UID_2);
            assertNull(orders.get(orderIdOf(1)));
            assertEquals(T + 5_000, orders.get(orderIdOf(2)).expireAt);
            assertEquals(8_100L, orders.get(orderIdOf(2)).price);
            assertTrue(container.totalBalanceReport().isGlobalBalancesAllZero());
        }
    }

    private static void recoveryKeepsExpireAt(final Setup setup) throws Exception {
        final String exchangeId = ExchangeTestContainer.timeBasedExchangeId() + "gtt" + setup.ordinal();
        final long stateId = System.currentTimeMillis() * 1000 + 100 + setup.ordinal();

        final AtomicLong clock = new AtomicLong(T);
        try (ExchangeTestContainer container = ExchangeTestContainer.create(
                perfCfg(setup, clock),
                InitialStateConfiguration.cleanStartJournaling(exchangeId),
                SerializationConfiguration.DISK_JOURNALING)) {

            container.addSymbol(SYMBOLSPEC_ETH_XBT);
            container.createUserWithMoney(UID_1, CURRENECY_ETH, 10_000_000L);
            container.createUserWithMoney(UID_2, CURRENECY_XBT, 1_000_000_000L);
            final ExchangeApi api = container.getApi();

            // order 1 goes into the snapshot, order 2 into the journal
            submit(api, order(SYMBOL_EXCHANGE, UID_1, 1, ASK, GTC, 1_601, 0, 1).expireAt(T + 10_000).build(), SUCCESS);
            assertEquals(SUCCESS, api.submitCommandAsync(ApiPersistState.builder().dumpId(stateId).build()).get(5, SECONDS));
            submit(api, order(SYMBOL_EXCHANGE, UID_1, 2, ASK, GTC, 1_602, 0, 1).expireAt(T + 20_000).build(), SUCCESS);
        }

        final AtomicLong restartClock = new AtomicLong(T + 15_000);
        try (ExchangeTestContainer restored = ExchangeTestContainer.create(
                perfCfg(setup, restartClock),
                InitialStateConfiguration.lastKnownStateFromJournal(exchangeId, stateId, 0L),
                SerializationConfiguration.DISK_JOURNALING)) {

            final Map<UUID, Order> orders = orders(restored, UID_1);
            assertEquals(T + 10_000, orders.get(orderIdOf(1)).expireAt);
            assertEquals(T + 20_000, orders.get(orderIdOf(2)).expireAt);

            final OrderCommand buy = submit(restored.getApi(),
                    order(SYMBOL_EXCHANGE, UID_2, 3, BID, IOC, 1_602, 1_602, 1).build(), SUCCESS);
            assertEquals(List.of(EXPIRE, TRADE), eventTypes(buy));
            assertEquals(orderIdOf(1), buy.matcherEvent.getMatchedOrderId());
            assertTrue(orders(restored, UID_1).isEmpty());
            assertTrue(restored.totalBalanceReport().isGlobalBalancesAllZero());
        }
    }

    // -------------------------------------------------------------------------

    private record Setup(PipelineType type, boolean directOrderBook) {
        int ordinal() {
            return type.ordinal() * 2 + (directOrderBook ? 1 : 0);
        }

        @Override
        public String toString() {
            return type.name() + (directOrderBook ? "/direct" : "/naive");
        }
    }

    @FunctionalInterface
    private interface PipelineTest {
        void run(Setup setup) throws Exception;
    }

    // every pipeline with both order books
    private static Stream<DynamicTest> forAllPipelines(final PipelineTest test) {
        return Arrays.stream(PipelineType.values())
                .flatMap(type -> Stream.of(new Setup(type, false), new Setup(type, true)))
                .map(setup -> DynamicTest.dynamicTest(setup.toString(), () -> test.run(setup)));
    }

    private static ApiPlaceOrder.ApiPlaceOrderBuilder order(final int symbol, final UUID uid, final long orderId,
                                                             final OrderAction action, final OrderType orderType,
                                                             final long price, final long reservePrice, final long size) {
        return ApiPlaceOrder.builder()
                .symbol(symbol).uid(uid).orderId(orderIdOf(orderId))
                .action(action).orderType(orderType)
                .price(price).reservePrice(reservePrice).size(size);
    }

    private static OrderCommand submit(final ExchangeApi api,
                                       final exchange.core2.core.common.api.ApiCommand cmd,
                                       final CommandResultCode expected) throws Exception {
        final OrderCommand result = api.submitCommandAsyncFullResponse(cmd).get(5, SECONDS);
        assertEquals(expected, result.resultCode, () -> "command " + cmd);
        return result;
    }

    private static List<MatcherEventType> eventTypes(final OrderCommand cmd) {
        return MatcherTradeEvent.asList(cmd.matcherEvent).stream().map(e -> e.eventType).toList();
    }

    private static Map<UUID, Order> orders(final ExchangeTestContainer container, final UUID uid) throws Exception {
        return container.getUserProfile(uid).fetchIndexedOrders();
    }

    private static long account(final ExchangeTestContainer container, final UUID uid, final int currency) throws Exception {
        return container.getUserProfile(uid).getAccounts().get(currency);
    }

    private static PerformanceConfiguration perfCfg(final Setup setup, final AtomicLong clock) {
        final PerformanceConfiguration.PerformanceConfigurationBuilder builder = PerformanceConfiguration.baseBuilder()
                .pipelineType(setup.type())
                .epochNanoClock(clock::get);
        if (setup.directOrderBook()) {
            builder.orderBookFactory((IOrderBook.ConfiguredOrderBookFactory) OrderBookDirectImpl::new);
        }
        return builder.build();
    }
}
