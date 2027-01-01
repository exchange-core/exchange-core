/*
 * Copyright 2019 Maksim Zheravin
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
package exchange.core2.core.orderbook;

import exchange.core2.collections.objpool.ObjectsPool;
import exchange.core2.core.common.IOrder;
import exchange.core2.core.common.config.LoggingConfiguration;
import exchange.core2.tests.util.TestConstants;
import net.openhft.chronicle.bytes.Bytes;
import exchange.core2.core.common.CoreSymbolSpecification;
import exchange.core2.core.common.OrderAction;
import exchange.core2.core.common.SymbolType;
import exchange.core2.core.common.config.OrdersProcessingConfiguration;
import exchange.core2.core.utils.CoreArithmeticUtils;
import exchange.core2.core.common.L2MarketData;
import exchange.core2.core.common.Order;
import exchange.core2.core.common.MatcherEventType;
import exchange.core2.core.common.MatcherTradeEvent;
import exchange.core2.core.common.cmd.CommandResultCode;
import exchange.core2.core.common.cmd.OrderCommand;
import exchange.core2.tests.util.L2MarketDataHelper;
import exchange.core2.tests.util.TestOrdersGenerator;
import org.hamcrest.core.Is;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.List;
import java.util.UUID;
import java.util.stream.Stream;

import static exchange.core2.core.common.OrderAction.ASK;
import static exchange.core2.core.common.OrderAction.BID;
import static exchange.core2.core.common.OrderType.*;
import static exchange.core2.core.common.cmd.CommandResultCode.*;
import static exchange.core2.tests.util.TestConstants.orderIdOf;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.is;
import static org.junit.jupiter.api.Assertions.*;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * TODO test reserve price validation for BID orders in exchange mode
 */
public abstract class OrderBookBaseTest {

    IOrderBook orderBook;

    private L2MarketDataHelper expectedState;

    static final long INITIAL_PRICE = 81600L;

    static final long MAX_PRICE = 400000L;

    // lots per level in the large IOC_BUDGET tests, where the average check's products pass a long
    static final long BIG_LEVEL = 5_000_000L;

    static final UUID UID_1 = TestConstants.uidOf(412);
    static final UUID UID_2 = TestConstants.uidOf(413);

    protected abstract IOrderBook createNewOrderBook();

    protected IOrderBook createNewOrderBook(OrdersProcessingConfiguration ordersProcessingConfiguration) {
        return createNewOrderBook();
    }

    protected abstract CoreSymbolSpecification getCoreSymbolSpec();


    @BeforeEach
    public void before() {
        orderBook = createNewOrderBook();
        fillFixture();
    }

    // places the resting orders most tests start from (all of them belong to UID_1) and sets expectedState
    void fillFixture() {
        orderBook.validateInternalState();

        processAndValidate(OrderCommand.newOrder(GTC, TestConstants.orderIdOf(0L), UID_2, INITIAL_PRICE, 0L, 13L, ASK), SUCCESS);
        processAndValidate(OrderCommand.cancel(TestConstants.orderIdOf(0L), UID_2), SUCCESS);

        processAndValidate(OrderCommand.newOrder(GTC, TestConstants.orderIdOf(1L), UID_1, 81600L, 0L, 100L, ASK), SUCCESS);
        processAndValidate(OrderCommand.newOrder(GTC, TestConstants.orderIdOf(2L), UID_1, 81599L, 0L, 50L, ASK), SUCCESS);
        processAndValidate(OrderCommand.newOrder(GTC, TestConstants.orderIdOf(3L), UID_1, 81599L, 0L, 25L, ASK), SUCCESS);
        processAndValidate(OrderCommand.newOrder(GTC, TestConstants.orderIdOf(8L), UID_1, 201000L, 0L, 28L, ASK), SUCCESS);
        processAndValidate(OrderCommand.newOrder(GTC, TestConstants.orderIdOf(9L), UID_1, 201000L, 0L, 32L, ASK), SUCCESS);
        processAndValidate(OrderCommand.newOrder(GTC, TestConstants.orderIdOf(10L), UID_1, 200954L, 0L, 10L, ASK), SUCCESS);

        processAndValidate(OrderCommand.newOrder(GTC, TestConstants.orderIdOf(4L), UID_1, 81593L, 82000L, 40L, BID), SUCCESS);
        processAndValidate(OrderCommand.newOrder(GTC, TestConstants.orderIdOf(5L), UID_1, 81590L, 82000L, 20L, BID), SUCCESS);
        processAndValidate(OrderCommand.newOrder(GTC, TestConstants.orderIdOf(6L), UID_1, 81590L, 82000L, 1L, BID), SUCCESS);
        processAndValidate(OrderCommand.newOrder(GTC, TestConstants.orderIdOf(7L), UID_1, 81200L, 82000L, 20L, BID), SUCCESS);
        processAndValidate(OrderCommand.newOrder(GTC, TestConstants.orderIdOf(11L), UID_1, 10000L, 12000L, 12L, BID), SUCCESS);
        processAndValidate(OrderCommand.newOrder(GTC, TestConstants.orderIdOf(12L), UID_1, 10000L, 12000L, 1L, BID), SUCCESS);
        processAndValidate(OrderCommand.newOrder(GTC, TestConstants.orderIdOf(13L), UID_1, 9136L, 12000L, 2L, BID), SUCCESS);

        expectedState = new L2MarketDataHelper(
                new L2MarketData(
                        new long[]{81599, 81600, 200954, 201000},
                        new long[]{75, 100, 10, 60},
                        new long[]{2, 1, 1, 2},
                        new long[]{81593, 81590, 81200, 10000, 9136},
                        new long[]{40, 21, 20, 13, 2},
                        new long[]{1, 2, 1, 2, 1}
                )
        );

        L2MarketData snapshot = orderBook.getL2MarketDataSnapshot(25);
        assertEquals(expectedState.build(), snapshot);
    }

    @Test
    void negativeSnapshotDepthReturnsTheFullBook() {
        assertEquals(expectedState.build(), orderBook.getL2MarketDataSnapshot(-1));
    }

    /**
     * In the end of each test remove all orders by sending market orders wit proper size.
     * Check order book is empty.
     */
    @AfterEach
    public void after() {
        clearOrderBook();
    }

    void clearOrderBook() {
        orderBook.validateInternalState();
        L2MarketData snapshot = orderBook.getL2MarketDataSnapshot(Integer.MAX_VALUE);

        // match all asks
        long askSum = Arrays.stream(snapshot.askVolumes).sum();
        IOrderBook.processCommand(orderBook, OrderCommand.newOrder(IOC, TestConstants.orderIdOf(100000000000L), TestConstants.uidOf(-1), MAX_PRICE, MAX_PRICE, askSum, BID));

//        log.debug("{}", orderBook.getL2MarketDataSnapshot(Integer.MAX_VALUE).dumpOrderBook());

        orderBook.validateInternalState();

        // match all bids
        long bidSum = Arrays.stream(snapshot.bidVolumes).sum();
        IOrderBook.processCommand(orderBook, OrderCommand.newOrder(IOC, TestConstants.orderIdOf(100000000001L), TestConstants.uidOf(-2), 1, 0, bidSum, ASK));

//        log.debug("{}", orderBook.getL2MarketDataSnapshot(Integer.MAX_VALUE).dumpOrderBook());

        assertThat(orderBook.getL2MarketDataSnapshot(Integer.MAX_VALUE).askSize, is(0));
        assertThat(orderBook.getL2MarketDataSnapshot(Integer.MAX_VALUE).bidSize, is(0));

        orderBook.validateInternalState();
    }


    @Test
    public void userOrderReportKeepsOrderIdOrdering() {
        clearOrderBook();
        for (long id : List.of(91L, 0L, Long.MAX_VALUE, 7L)) {
            processAndValidate(OrderCommand.newOrder(GTC, TestConstants.orderIdOf(id), UID_1, INITIAL_PRICE, 0L, 1L, ASK), SUCCESS);
        }
        processAndValidate(OrderCommand.newOrder(GTC, TestConstants.orderIdOf(2L), UID_2, INITIAL_PRICE, 0L, 1L, ASK), SUCCESS);
        // the report lists orders in UUID order
        assertEquals(Stream.of(91L, 0L, Long.MAX_VALUE, 7L).map(TestConstants::orderIdOf).sorted().toList(),
                orderBook.findUserOrders(UID_1).stream().map(Order::getOrderId).toList());
    }

    @Test
    public void userOrderReportKeepsBidOrderIdOrderingAndPriority() {
        clearOrderBook();
        for (long id : List.of(91L, 0L, Long.MAX_VALUE, 7L)) {
            processAndValidate(OrderCommand.newOrder(GTC, TestConstants.orderIdOf(id), UID_1, INITIAL_PRICE, INITIAL_PRICE + 10L, 1L, BID), SUCCESS);
        }
        // the report lists bids in UUID order, as it does for asks
        assertEquals(Stream.of(91L, 0L, Long.MAX_VALUE, 7L).map(TestConstants::orderIdOf).sorted().toList(),
                orderBook.findUserOrders(UID_1).stream().map(Order::getOrderId).toList());

        // the first bid placed is still the first to trade at that price
        OrderCommand cmd = OrderCommand.newOrder(IOC, TestConstants.orderIdOf(123L), UID_2, INITIAL_PRICE, 0L, 1L, ASK);
        processAndValidate(cmd, SUCCESS);
        List<MatcherTradeEvent> events = cmd.extractEvents();
        assertThat(events.size(), is(1));
        checkEventTrade(events.get(0), 91L, INITIAL_PRICE, 1L);
    }

    @Test
    public void shouldInitializeWithoutErrors() {

    }

    // ------------------------ TESTS WITHOUT MATCHING -----------------------

    /**
     * Just place few GTC orders
     */
    @Test
    public void shouldAddGtcOrders() {

        IOrderBook.processCommand(orderBook, OrderCommand.newOrder(GTC, TestConstants.orderIdOf(93), UID_1, 81598, 0, 1, ASK));
        expectedState.insertAsk(0, 81598, 1);

        IOrderBook.processCommand(orderBook, OrderCommand.newOrder(GTC, TestConstants.orderIdOf(94), UID_1, 81594, MAX_PRICE, 9_000_000_000L, BID));
        expectedState.insertBid(0, 81594, 9_000_000_000L);

        L2MarketData snapshot = orderBook.getL2MarketDataSnapshot(25);
        assertEquals(expectedState.build(), snapshot);
        orderBook.validateInternalState();

        IOrderBook.processCommand(orderBook, OrderCommand.newOrder(GTC, TestConstants.orderIdOf(95), UID_1, 130000, 0, 13_000_000_000L, ASK));
        expectedState.insertAsk(3, 130000, 13_000_000_000L);

        IOrderBook.processCommand(orderBook, OrderCommand.newOrder(GTC, TestConstants.orderIdOf(96), UID_1, 1000, MAX_PRICE, 4, BID));
        expectedState.insertBid(6, 1000, 4);

        snapshot = orderBook.getL2MarketDataSnapshot(25);
        assertEquals(expectedState.build(), snapshot);
        orderBook.validateInternalState();

        //        log.debug("{}", dumpOrderBook(snapshot));
    }

    /**
     * Ignore order with duplicate orderId
     */
    @Test
    public void shouldIgnoredDuplicateOrder() {
        OrderCommand orderCommand = OrderCommand.newOrder(GTC, TestConstants.orderIdOf(1), UID_1, 81600, 0, 100, ASK);
        processAndValidate(orderCommand, SUCCESS);
        List<MatcherTradeEvent> events = orderCommand.extractEvents();
        assertThat(events.size(), is(1));
        checkEventRejection(events.get(0), 100L, 81600L, null);
        assertEquals(expectedState.build(), orderBook.getL2MarketDataSnapshot(25));
        // the resting order keeps its id: it can still be cancelled
        processAndValidate(OrderCommand.cancel(TestConstants.orderIdOf(1), UID_1), SUCCESS);
        assertEquals(expectedState.removeAsk(1).build(), orderBook.getL2MarketDataSnapshot(25));
    }

    /**
     * Order with duplicate orderId still matches, the rest is rejected instead of placed
     */
    @Test
    public void shouldMatchDuplicateOrderAndRejectRest() {
        // id of the resting ask 81600 (size 100), matches both asks at 81599 (75 in total)
        OrderCommand cmd = OrderCommand.newOrder(GTC, TestConstants.orderIdOf(1), UID_2, 81599, 82000, 100, BID);
        processAndValidate(cmd, SUCCESS);
        List<MatcherTradeEvent> events = cmd.extractEvents();
        assertThat(events.size(), is(3));
        checkEventRejection(events.get(0), 25L, 81599L, 82000L);
        checkEventTrade(events.get(1), 2L, 81599, 50L);
        checkEventTrade(events.get(2), 3L, 81599, 25L);
        assertEquals(expectedState.removeAsk(0).build(), orderBook.getL2MarketDataSnapshot(25));
    }

    /**
     * Remove existing order
     */
    @Test
    public void shouldRemoveBidOrder() {

        // remove bid order
        OrderCommand cmd = OrderCommand.cancel(TestConstants.orderIdOf(5), UID_1);
        processAndValidate(cmd, SUCCESS);

        expectedState.setBidVolume(1, 1).decrementBidOrdersNum(1);
        assertEquals(expectedState.build(), orderBook.getL2MarketDataSnapshot(25));

        assertThat(cmd.action, is(BID));

        List<MatcherTradeEvent> events = cmd.extractEvents();
        assertThat(events.size(), is(1));
        checkEventReduce(events.get(0), 20L, 81590, true, null);
    }

    @Test
    public void shouldRemoveAskOrder() {
        // remove ask order
        OrderCommand cmd = OrderCommand.cancel(TestConstants.orderIdOf(2), UID_1);
        processAndValidate(cmd, SUCCESS);

        expectedState.setAskVolume(0, 25).decrementAskOrdersNum(0);
        assertEquals(expectedState.build(), orderBook.getL2MarketDataSnapshot(25));

        assertThat(cmd.action, is(ASK));

        List<MatcherTradeEvent> events = cmd.extractEvents();
        assertThat(events.size(), is(1));
        checkEventReduce(events.get(0), 50L, 81599L, true, null);
    }

    @Test
    public void shouldReduceBidOrder() {

        // reduce bid order
        OrderCommand cmd = OrderCommand.reduce(TestConstants.orderIdOf(5), UID_1, 3);
        processAndValidate(cmd, SUCCESS);

        expectedState.decrementBidVolume(1, 3);
        assertEquals(expectedState.build(), orderBook.getL2MarketDataSnapshot());

        assertThat(cmd.action, is(BID));

        List<MatcherTradeEvent> events = cmd.extractEvents();
        assertThat(events.size(), is(1));
        checkEventReduce(events.get(0), 3L, 81590L, false, null);
    }

    @Test
    public void shouldReduceAskOrder() {
        // reduce ask order - will effectively remove order
        OrderCommand cmd = OrderCommand.reduce(TestConstants.orderIdOf(1), UID_1, 300);
        processAndValidate(cmd, SUCCESS);

        expectedState.removeAsk(1);
        assertEquals(expectedState.build(), orderBook.getL2MarketDataSnapshot());

        assertThat(cmd.action, is(ASK));

        List<MatcherTradeEvent> events = cmd.extractEvents();
        assertThat(events.size(), is(1));
        checkEventReduce(events.get(0), 100L, 81600L, true, null);
    }

    /**
     * When cancelling an order, order book implementation should also remove a bucket if no orders left for specified price
     */
    @Test
    public void shouldRemoveOrderAndEmptyBucket() {
        OrderCommand cmdCancel2 = OrderCommand.cancel(TestConstants.orderIdOf(2), UID_1);
        processAndValidate(cmdCancel2, SUCCESS);

        assertThat(cmdCancel2.action, is(ASK));

        List<MatcherTradeEvent> events = cmdCancel2.extractEvents();
        assertThat(events.size(), is(1));
        checkEventReduce(events.get(0), 50L, 81599L, true, null);

        //log.debug("{}", orderBook.getL2MarketDataSnapshot(10).dumpOrderBook());

        OrderCommand cmdCancel3 = OrderCommand.cancel(TestConstants.orderIdOf(3), UID_1);
        processAndValidate(cmdCancel3, SUCCESS);

        assertThat(cmdCancel3.action, is(ASK));

        assertEquals(expectedState.removeAsk(0).build(), orderBook.getL2MarketDataSnapshot());

        events = cmdCancel3.extractEvents();
        assertThat(events.size(), is(1));
        checkEventReduce(events.get(0), 25L, 81599L, true, null);
    }

    @Test
    public void shouldReturnErrorWhenDeletingUnknownOrder() {

        OrderCommand cmd = OrderCommand.cancel(TestConstants.orderIdOf(5291), UID_1);
        processAndValidate(cmd, MATCHING_UNKNOWN_ORDER_ID);

        assertEquals(expectedState.build(), orderBook.getL2MarketDataSnapshot());

        List<MatcherTradeEvent> events = cmd.extractEvents();
        assertThat(events.size(), is(0));
    }

    @Test
    public void shouldReturnErrorWhenDeletingOtherUserOrder() {
        OrderCommand cmd = OrderCommand.cancel(TestConstants.orderIdOf(3), UID_2);
        processAndValidate(cmd, MATCHING_UNKNOWN_ORDER_ID);
        assertNull(cmd.matcherEvent);

        assertEquals(expectedState.build(), orderBook.getL2MarketDataSnapshot());
    }

    @Test
    public void shouldReturnErrorWhenUpdatingOtherUserOrder() {
        OrderCommand cmd = OrderCommand.update(TestConstants.orderIdOf(2), UID_2, 100);
        processAndValidate(cmd, MATCHING_UNKNOWN_ORDER_ID);
        assertNull(cmd.matcherEvent);

        cmd = OrderCommand.update(TestConstants.orderIdOf(8), UID_2, 100);
        processAndValidate(cmd, MATCHING_UNKNOWN_ORDER_ID);
        assertNull(cmd.matcherEvent);

        assertEquals(expectedState.build(), orderBook.getL2MarketDataSnapshot());
    }

    @Test
    public void shouldReturnErrorWhenUpdatingUnknownOrder() {

        OrderCommand cmd = OrderCommand.update(TestConstants.orderIdOf(2433), UID_1, 300);
        processAndValidate(cmd, MATCHING_UNKNOWN_ORDER_ID);

        L2MarketData snapshot = orderBook.getL2MarketDataSnapshot(10);
        //        log.debug("{}", dumpOrderBook(snapshot));

        assertEquals(expectedState.build(), snapshot);

        List<MatcherTradeEvent> events = cmd.extractEvents();
        assertThat(events.size(), is(0));
    }

    @Test
    public void shouldReturnErrorWhenReducingUnknownOrder() {

        OrderCommand cmd = OrderCommand.reduce(TestConstants.orderIdOf(3), UID_2, 1);
        processAndValidate(cmd, MATCHING_UNKNOWN_ORDER_ID);
        assertNull(cmd.matcherEvent);

        assertEquals(expectedState.build(), orderBook.getL2MarketDataSnapshot());
    }

    @Test
    public void shouldReturnErrorWhenReducingByZeroOrNegativeSize() {

        OrderCommand cmd = OrderCommand.reduce(TestConstants.orderIdOf(4), UID_1, 0);
        processAndValidate(cmd, MATCHING_REDUCE_FAILED_WRONG_SIZE);
        assertNull(cmd.matcherEvent);

        cmd = OrderCommand.reduce(TestConstants.orderIdOf(8), UID_1, -1);
        processAndValidate(cmd, MATCHING_REDUCE_FAILED_WRONG_SIZE);
        assertNull(cmd.matcherEvent);

        cmd = OrderCommand.reduce(TestConstants.orderIdOf(8), UID_1, Long.MIN_VALUE);
        processAndValidate(cmd, MATCHING_REDUCE_FAILED_WRONG_SIZE);
        assertNull(cmd.matcherEvent);

        assertEquals(expectedState.build(), orderBook.getL2MarketDataSnapshot());
    }

    @Test
    public void shouldReturnErrorWhenReducingOtherUserOrder() {

        OrderCommand cmd = OrderCommand.reduce(TestConstants.orderIdOf(8), UID_2, 3);
        processAndValidate(cmd, MATCHING_UNKNOWN_ORDER_ID);
        assertNull(cmd.matcherEvent);

        assertEquals(expectedState.build(), orderBook.getL2MarketDataSnapshot());
    }

    @Test
    public void shouldMoveOrderExistingBucket() {
        OrderCommand cmd = OrderCommand.update(TestConstants.orderIdOf(7), UID_1, 81590);
        processAndValidate(cmd, SUCCESS);

        L2MarketData snapshot = orderBook.getL2MarketDataSnapshot(10);

        // moved
        L2MarketData expected = expectedState.setBidVolume(1, 41).incrementBidOrdersNum(1).removeBid(2).build();
        assertEquals(expected, snapshot);

        List<MatcherTradeEvent> events = cmd.extractEvents();
        assertThat(events.size(), is(0));
    }

    @Test
    public void shouldMoveOrderNewBucket() {
        OrderCommand cmd = OrderCommand.update(TestConstants.orderIdOf(7), UID_1, 81594);
        processAndValidate(cmd, SUCCESS);

        L2MarketData snapshot = orderBook.getL2MarketDataSnapshot(10);

        // moved
        L2MarketData expected = expectedState.removeBid(2).insertBid(0, 81594, 20).build();
        assertEquals(expected, snapshot);

        List<MatcherTradeEvent> events = cmd.extractEvents();
        assertThat(events.size(), is(0));
    }

    @Test
    public void shouldMoveSamePriceToBackAndValidateZeroPrice() {
        clearOrderBook();

        final long price = 100L;
        processAndValidate(OrderCommand.newOrder(GTC, TestConstants.orderIdOf(4001L), UID_1, price, 0L, 1L, ASK), SUCCESS);
        processAndValidate(OrderCommand.newOrder(GTC, TestConstants.orderIdOf(4002L), UID_1, price, 0L, 1L, ASK), SUCCESS);

        // moving to the same price removes and reinserts the order, so it loses FIFO priority
        processAndValidate(OrderCommand.update(TestConstants.orderIdOf(4001L), UID_1, price), SUCCESS);

        final OrderCommand iocBid = OrderCommand.newOrder(IOC, TestConstants.orderIdOf(4003L), UID_2, price, MAX_PRICE, 1L, BID);
        processAndValidate(iocBid, SUCCESS);
        final List<MatcherTradeEvent> events = iocBid.extractEvents();
        assertThat(events.size(), is(1));
        checkEventTrade(events.get(0), 4002L, price, 1L);
        assertNotNull(orderById(4001L));
        assertNull(orderById(4002L));

        // a zero price is validated and acted on, not treated as "keep the current price"
        final CoreSymbolSpecification spec = getCoreSymbolSpec();
        final IOrder remainingAsk = orderById(4001L);
        final boolean feeRejectsZeroAsk = spec.type == SymbolType.CURRENCY_EXCHANGE_PAIR
                && CoreArithmeticUtils.bidHoldFee(remainingAsk.getOrderTakerFee(), remainingAsk.getOrderMakerFee(), spec) > 0L;

        final OrderCommand zeroMove = OrderCommand.update(TestConstants.orderIdOf(4001L), UID_1, 0L);
        processAndValidate(zeroMove, feeRejectsZeroAsk ? RISK_ASK_PRICE_LOWER_THAN_FEE : SUCCESS);
        assertThat(zeroMove.extractEvents().size(), is(0));

        final L2MarketData snapshot = orderBook.getL2MarketDataSnapshot(10);
        assertThat(snapshot.askSize, is(1));
        assertThat(snapshot.askVolumes[0], is(1L));
        if (feeRejectsZeroAsk) {
            assertThat(orderById(4001L).getPrice(), is(price));
            assertThat(snapshot.askPrices[0], is(price));
        } else {
            assertThat(orderById(4001L).getPrice(), is(0L));
            assertThat(snapshot.askPrices[0], is(0L));
        }
    }

    @Test
    public void shouldPreserveSettlementFieldsWhenMoveRejectedByReservePrice() {
        assumeTrue(getCoreSymbolSpec().type == SymbolType.CURRENCY_EXCHANGE_PAIR,
                "reserve price validation applies to exchange symbols");

        clearOrderBook();
        final OrderCommand bid = OrderCommand.newOrder(GTC, TestConstants.orderIdOf(1L), UID_1, 100L, 110L, 1L, BID);
        bid.orderTakerFee = 7L;
        bid.orderMakerFee = 3L;
        processAndValidate(bid, SUCCESS);
        processAndValidate(OrderCommand.newOrder(GTC, TestConstants.orderIdOf(2L), UID_2, 111L, 0L, 1L, ASK), SUCCESS);

        final L2MarketData before = orderBook.getL2MarketDataSnapshot();
        final OrderCommand move = OrderCommand.update(TestConstants.orderIdOf(1L), UID_1, 111L);
        processAndValidate(move, MATCHING_MOVE_FAILED_PRICE_OVER_RISK_LIMIT);

        assertNull(move.matcherEvent);
        assertEquals(before, orderBook.getL2MarketDataSnapshot());
        assertEquals(BID, move.action);
        assertEquals(110L, move.reserveBidPrice);
        assertEquals(7L, move.orderTakerFee);
        assertEquals(3L, move.orderMakerFee);
    }

    // ------------------------ MATCHING TESTS -----------------------

    @Test
    public void shouldMatchIocOrderPartialBBO() {

        // size=10
        OrderCommand cmd = OrderCommand.newOrder(IOC, TestConstants.orderIdOf(123), UID_2, 1, 0, 10, ASK);
        processAndValidate(cmd, SUCCESS);

        L2MarketData snapshot = orderBook.getL2MarketDataSnapshot(10);
        // best bid matched
        L2MarketData expected = expectedState.setBidVolume(0, 30).build();
        assertEquals(expected, snapshot);

        List<MatcherTradeEvent> events = cmd.extractEvents();
        assertThat(events.size(), is(1));
        checkEventTrade(events.get(0), 4L, 81593, 10L);
    }


    @Test
    public void shouldMatchIocOrderFullBBO() {

        // size=40
        OrderCommand cmd = OrderCommand.newOrder(IOC, TestConstants.orderIdOf(123), UID_2, 1, 0, 40, ASK);
        processAndValidate(cmd, SUCCESS);

        L2MarketData snapshot = orderBook.getL2MarketDataSnapshot(10);
        // best bid matched
        L2MarketData expected = expectedState.removeBid(0).build();
        assertEquals(expected, snapshot);

        List<MatcherTradeEvent> events = cmd.extractEvents();
        assertThat(events.size(), is(1));
        checkEventTrade(events.get(0), 4L, 81593, 40L);
    }

    @Test
    public void shouldMatchIocOrderWithTwoLimitOrdersPartial() {

        // size=41
        OrderCommand cmd = OrderCommand.newOrder(IOC, TestConstants.orderIdOf(123), UID_2, 1, 0, 41, ASK);
        processAndValidate(cmd, SUCCESS);

        L2MarketData snapshot = orderBook.getL2MarketDataSnapshot(10);
        // bids matched
        L2MarketData expected = expectedState.removeBid(0).setBidVolume(0, 20).build();
        assertEquals(expected, snapshot);

        List<MatcherTradeEvent> events = cmd.extractEvents();
        assertThat(events.size(), is(2));
        checkEventTrade(events.get(0), 4L, 81593, 40L);
        checkEventTrade(events.get(1), 5L, 81590, 1L);

        // check orders are removed from map
        assertNull(orderBook.getOrderById(TestConstants.orderIdOf(4L)));
        assertNotNull(orderBook.getOrderById(TestConstants.orderIdOf(5L)));
    }


    @Test
    public void shouldMatchIocOrderFullLiquidity() {

        // size=175
        OrderCommand cmd = OrderCommand.newOrder(IOC, TestConstants.orderIdOf(123), UID_2, MAX_PRICE, MAX_PRICE, 175, BID);
        processAndValidate(cmd, SUCCESS);

        L2MarketData snapshot = orderBook.getL2MarketDataSnapshot(10);
        // all asks matched
        L2MarketData expected = expectedState.removeAsk(0).removeAsk(0).build();
        assertEquals(expected, snapshot);

        List<MatcherTradeEvent> events = cmd.extractEvents();
        assertThat(events.size(), is(3));
        checkEventTrade(events.get(0), 2L, 81599L, 50L);
        checkEventTrade(events.get(1), 3L, 81599L, 25L);
        checkEventTrade(events.get(2), 1L, 81600L, 100L);

        // check orders are removed from map
        assertNull(orderBook.getOrderById(TestConstants.orderIdOf(1L)));
        assertNull(orderBook.getOrderById(TestConstants.orderIdOf(2L)));
        assertNull(orderBook.getOrderById(TestConstants.orderIdOf(3L)));
    }

    @Test
    public void shouldMatchIocOrderWithRejection() {

        // size=270
        OrderCommand cmd = OrderCommand.newOrder(IOC, TestConstants.orderIdOf(123), UID_2, MAX_PRICE, MAX_PRICE + 1, 270, BID);
        processAndValidate(cmd, SUCCESS);

        L2MarketData snapshot = orderBook.getL2MarketDataSnapshot(10);
        // all asks matched
        L2MarketData expected = expectedState.removeAllAsks().build();
        assertEquals(expected, snapshot);

        List<MatcherTradeEvent> events = cmd.extractEvents();
        assertThat(events.size(), is(7));

        // 6 trades generated, first comes rejection with size=25 left unmatched
        checkEventRejection(events.get(0), 25L, 400000L, MAX_PRICE + 1);
    }

    @Test
    public void shouldMatchIocOrderPartialUntilLimitPrice() {
        for (var side : OrderAction.values()) {
            clearOrderBook();
            var makerSide = side.opposite();
            var nextPrice = side == BID ? 101 : 99;
            processAndValidate(OrderCommand.newOrder(GTC, orderIdOf(1), UID_1, 100, 110, 2, makerSide), SUCCESS);
            processAndValidate(OrderCommand.newOrder(GTC, orderIdOf(2), UID_1, nextPrice, 110, 3, makerSide), SUCCESS);

            var ioc = OrderCommand.newOrder(IOC, orderIdOf(3), UID_2, 100, 110, 4, side);
            processAndValidate(ioc, SUCCESS);

            var events = ioc.extractEvents();
            assertEquals(2, events.size());
            checkEventRejection(events.get(0), 2, 100, 110L);
            checkEventTrade(events.get(1), 1, 100, 2);
            assertFalse(events.get(1).activeOrderCompleted);
            assertTrue(events.get(1).matchedOrderCompleted);
            assertNull(orderBook.getOrderById(orderIdOf(1)));
            assertNull(orderBook.getOrderById(orderIdOf(3)));
            assertEquals(0L, orderBook.getOrderById(orderIdOf(2)).getFilled());
            assertEquals(3L, orderBook.getTotalOrdersVolume(makerSide));
        }
    }

    // ---------------------- FOK BUDGET ORDERS ---------------------------

    @Test
    public void shouldRejectFokBidOrderOutOfBudget() {

        long size = 180L;
        long buyBudget = expectedState.aggregateBuyBudget(size) - 1;
        assertThat(buyBudget, Is.is(81599L * 75L + 81600L * 100L + 200954L * 5L - 1));

        OrderCommand cmd = OrderCommand.newOrder(FOK_BUDGET, TestConstants.orderIdOf(123L), UID_2, buyBudget, buyBudget, size, BID);
        processAndValidate(cmd, SUCCESS);

        L2MarketData snapshot = orderBook.getL2MarketDataSnapshot(10);
        assertEquals(expectedState.build(), snapshot);

        List<MatcherTradeEvent> events = cmd.extractEvents();
        assertThat(events.size(), is(1));

        // no trades generated, rejection with full size unmatched
        checkEventRejection(events.get(0), size, buyBudget, buyBudget);
    }

    @Test
    public void shouldMatchFokBidOrderExactBudget() {

        long size = 180L;
        long buyBudget = expectedState.aggregateBuyBudget(size);
        assertThat(buyBudget, Is.is(81599L * 75L + 81600L * 100L + 200954L * 5L));

        OrderCommand cmd = OrderCommand.newOrder(FOK_BUDGET, TestConstants.orderIdOf(123L), UID_2, buyBudget, buyBudget, size, BID);
        processAndValidate(cmd, SUCCESS);

        L2MarketData snapshot = orderBook.getL2MarketDataSnapshot(10);
        assertEquals(expectedState.removeAsk(0).removeAsk(0).setAskVolume(0, 5).build(), snapshot);

        List<MatcherTradeEvent> events = cmd.extractEvents();
        assertThat(events.size(), is(4));
        checkEventTrade(events.get(0), 2L, 81599, 50L);
        checkEventTrade(events.get(1), 3L, 81599, 25L);
        checkEventTrade(events.get(2), 1L, 81600L, 100L);
        checkEventTrade(events.get(3), 10L, 200954L, 5L);
    }

    @Test
    public void shouldMatchFokBidOrderExtraBudget() {

        long size = 176L;
        long buyBudget = expectedState.aggregateBuyBudget(size) + 1;
        assertThat(buyBudget, Is.is(81599L * 75L + 81600L * 100L + 200954L + 1L));

        OrderCommand cmd = OrderCommand.newOrder(FOK_BUDGET, TestConstants.orderIdOf(123L), UID_2, buyBudget, buyBudget, size, BID);
        processAndValidate(cmd, SUCCESS);

        L2MarketData snapshot = orderBook.getL2MarketDataSnapshot(10);
        assertEquals(expectedState.removeAsk(0).removeAsk(0).setAskVolume(0, 9).build(), snapshot);

        List<MatcherTradeEvent> events = cmd.extractEvents();
        assertThat(events.size(), is(4));
        checkEventTrade(events.get(0), 2L, 81599, 50L);
        checkEventTrade(events.get(1), 3L, 81599, 25L);
        checkEventTrade(events.get(2), 1L, 81600L, 100L);
        checkEventTrade(events.get(3), 10L, 200954L, 1L);
    }

    @Test
    public void shouldRejectFokAskOrderBelowExpectation() {

        long size = 60L;
        long sellExpectation = expectedState.aggregateSellExpectation(size) + 1;
        assertThat(sellExpectation, Is.is(81593L * 40L + 81590L * 20L + 1));

        OrderCommand cmd = OrderCommand.newOrder(FOK_BUDGET, TestConstants.orderIdOf(123L), UID_2, sellExpectation, sellExpectation, size, ASK);
        processAndValidate(cmd, SUCCESS);

        L2MarketData snapshot = orderBook.getL2MarketDataSnapshot(10);
        assertEquals(expectedState.build(), snapshot);

        List<MatcherTradeEvent> events = cmd.extractEvents();
        assertThat(events.size(), is(1));
        // no trades generated, rejection with full size unmatched
        checkEventRejection(events.get(0), size, sellExpectation, sellExpectation);
    }

    @Test
    public void shouldMatchFokAskOrderExactExpectation() {

        long size = 60L;
        long sellExpectation = expectedState.aggregateSellExpectation(size);
        assertThat(sellExpectation, Is.is(81593L * 40L + 81590L * 20L));

        OrderCommand cmd = OrderCommand.newOrder(FOK_BUDGET, TestConstants.orderIdOf(123L), UID_2, sellExpectation, sellExpectation, size, ASK);
        processAndValidate(cmd, SUCCESS);

        L2MarketData snapshot = orderBook.getL2MarketDataSnapshot(10);
        assertEquals(expectedState.removeBid(0).setBidVolume(0, 1).decrementBidOrdersNum(0).build(), snapshot);

        List<MatcherTradeEvent> events = cmd.extractEvents();
        assertThat(events.size(), is(2));
        checkEventTrade(events.get(0), 4L, 81593L, 40L);
        checkEventTrade(events.get(1), 5L, 81590L, 20L);
    }

    @Test
    public void shouldMatchFokAskOrderExtraBudget() {

        long size = 61L;
        long sellExpectation = expectedState.aggregateSellExpectation(size) - 1;
        assertThat(sellExpectation, Is.is(81593L * 40L + 81590L * 21L - 1));

        OrderCommand cmd = OrderCommand.newOrder(FOK_BUDGET, TestConstants.orderIdOf(123L), UID_2, sellExpectation, sellExpectation, size, ASK);
        processAndValidate(cmd, SUCCESS);

        L2MarketData snapshot = orderBook.getL2MarketDataSnapshot(10);
        assertEquals(expectedState.removeBid(0).removeBid(0).build(), snapshot);

        List<MatcherTradeEvent> events = cmd.extractEvents();
        assertThat(events.size(), is(3));
        checkEventTrade(events.get(0), 4L, 81593L, 40L);
        checkEventTrade(events.get(1), 5L, 81590L, 20L);
        checkEventTrade(events.get(2), 6L, 81590L, 1L);
    }


    // ---------------------- FOK ORDERS ---------------------------

    @Test
    public void shouldRejectFokBidOrdersWithPartialFill() {

        long size = 176; //1 order not filled
        long price = 81600L;

        OrderCommand cmd = OrderCommand.newOrder(FOK, TestConstants.orderIdOf(123L), UID_2, price, price, size, BID);
        processAndValidate(cmd, SUCCESS);

        L2MarketData snapshot = orderBook.getL2MarketDataSnapshot(10);
        assertEquals(expectedState.build(), snapshot);

        List<MatcherTradeEvent> events = cmd.extractEvents();
        assertThat(events.size(), is(1));

        // no trades generated, rejection with full size unmatched
        checkEventRejection(events.getFirst(), size, price, price);
    }

    @Test
    public void shouldRejectFokAskOrdersWithPartialFill() {

        long size = 82; //1 order not filled
        long price = 81200;

        OrderCommand cmd = OrderCommand.newOrder(FOK, TestConstants.orderIdOf(123L), UID_2, price, price, size, ASK);
        processAndValidate(cmd, SUCCESS);

        L2MarketData snapshot = orderBook.getL2MarketDataSnapshot(10);
        assertEquals(expectedState.build(), snapshot);

        List<MatcherTradeEvent> events = cmd.extractEvents();
        assertThat(events.size(), is(1));

        // no trades generated, rejection with full size unmatched
        checkEventRejection(events.getFirst(), size, price, price);
    }


    @Test
    public void shouldMatchFokBidOrderExactlyFillableWithinLimit() {

        long size = 175; // 75 @ 81599 + 100 @ 81600: everything within the limit
        long price = 81600L;

        OrderCommand cmd = OrderCommand.newOrder(FOK, TestConstants.orderIdOf(123L), UID_2, price, price, size, BID);
        processAndValidate(cmd, SUCCESS);

        L2MarketData snapshot = orderBook.getL2MarketDataSnapshot(10);
        assertEquals(expectedState.removeAsk(0).removeAsk(0).build(), snapshot);

        List<MatcherTradeEvent> events = cmd.extractEvents();
        assertThat(events.size(), is(3));
        checkEventTrade(events.get(0), 2L, 81599L, 50L);
        checkEventTrade(events.get(1), 3L, 81599L, 25L);
        checkEventTrade(events.get(2), 1L, 81600L, 100L);
    }

    @Test
    public void shouldMatchFokAskOrderExactlyFillableWithinLimit() {

        long size = 81; // 40 @ 81593 + 21 @ 81590 + 20 @ 81200: everything within the limit
        long price = 81200L;

        OrderCommand cmd = OrderCommand.newOrder(FOK, TestConstants.orderIdOf(123L), UID_2, price, 0L, size, ASK);
        processAndValidate(cmd, SUCCESS);

        L2MarketData snapshot = orderBook.getL2MarketDataSnapshot(10);
        assertEquals(expectedState.removeBid(0).removeBid(0).removeBid(0).build(), snapshot);

        List<MatcherTradeEvent> events = cmd.extractEvents();
        assertThat(events.size(), is(4));
        checkEventTrade(events.get(0), 4L, 81593L, 40L);
        checkEventTrade(events.get(1), 5L, 81590L, 20L);
        checkEventTrade(events.get(2), 6L, 81590L, 1L);
        checkEventTrade(events.get(3), 7L, 81200L, 20L);
    }

    @Test
    void shouldRejectEntireFokWhenOwnOrderBlocksWithinLimit() {
        orderBook = createNewOrderBook(OrdersProcessingConfiguration.builder()
                .selfTradeProtectionMode(OrdersProcessingConfiguration.SelfTradeProtectionMode.CANCEL_NEWEST)
                .build());
        clearOrderBook();

        final long price = 100_000L;
        processAndValidate(OrderCommand.newOrder(GTC, TestConstants.orderIdOf(4001L), TestConstants.uidOf(1), price, 0, 3, ASK), SUCCESS);
        processAndValidate(OrderCommand.newOrder(GTC, TestConstants.orderIdOf(4002L), TestConstants.uidOf(2), price, 0, 2, ASK), SUCCESS);
        processAndValidate(OrderCommand.newOrder(GTC, TestConstants.orderIdOf(4003L), TestConstants.uidOf(3), price, 0, 3, ASK), SUCCESS);

        // uid 2 wants 4: matching would stop at its own order after 3, so the whole FOK is rejected
        final OrderCommand blocked = OrderCommand.newOrder(FOK, TestConstants.orderIdOf(4004L), TestConstants.uidOf(2), price, price, 4, BID);
        processAndValidate(blocked, SUCCESS);

        List<MatcherTradeEvent> events = blocked.extractEvents();
        assertThat(events.size(), is(1));
        checkEventRejection(events.getFirst(), 4L, price, price);
        assertEquals(8L, orderBook.getL2MarketDataSnapshot(1).askVolumes[0]);

        // 3 is fillable before the own order
        final OrderCommand fillable = OrderCommand.newOrder(FOK, TestConstants.orderIdOf(4005L), TestConstants.uidOf(2), price, price, 3, BID);
        processAndValidate(fillable, SUCCESS);

        events = fillable.extractEvents();
        assertThat(events.size(), is(1));
        checkEventTrade(events.getFirst(), 4001L, price, 3L);
        assertEquals(5L, orderBook.getL2MarketDataSnapshot(1).askVolumes[0]);
    }

    // ---------------------- IOC BUDGET ORDERS ---------------------------
    // the average price stays within price / size (BID at most, ASK at least): fill as far as that allows, reject the rest

    @Test
    public void shouldFillIocBudgetBidCompletelyWithinBudget() {
        final long size = 175L;
        final long budget = expectedState.aggregateBuyBudget(size);
        assertThat(budget, is(81599L * 75L + 81600L * 100L));

        final List<MatcherTradeEvent> events = processIocBudget(iocBudget(BID, budget, size), size);

        assertThat(events.size(), is(3));
        checkEventTrade(events.get(0), 2L, 81599L, 50L);
        checkEventTrade(events.get(1), 3L, 81599L, 25L);
        checkEventTrade(events.get(2), 1L, 81600L, 100L);
        assertEquals(expectedState.removeAsk(0).removeAsk(0).build(), orderBook.getL2MarketDataSnapshot(10));
    }

    @Test
    public void shouldFillIocBudgetAskCompletelyWithinBudget() {
        final long size = 81L;
        final long budget = expectedState.aggregateSellExpectation(size);
        assertThat(budget, is(81593L * 40L + 81590L * 21L + 81200L * 20L));

        final List<MatcherTradeEvent> events = processIocBudget(iocBudget(ASK, budget, size), size);

        assertThat(events.size(), is(4));
        checkEventTrade(events.get(0), 4L, 81593L, 40L);
        checkEventTrade(events.get(1), 5L, 81590L, 20L);
        checkEventTrade(events.get(2), 6L, 81590L, 1L);
        checkEventTrade(events.get(3), 7L, 81200L, 20L);
        assertEquals(expectedState.removeBid(0).removeBid(0).removeBid(0).build(), orderBook.getL2MarketDataSnapshot(10));
    }

    @Test
    public void shouldPartiallyFillIocBudgetBidInTheMiddleOfAnOrder() {
        // average at most 81599.505: the 75 lots @ 81599 leave room for 76 of the 100 @ 81600
        // (151 lots: 12,321,525 * 200 <= 16,319,901 * 151; a 152nd lot would break it)
        final long size = 200L;
        final long budget = 200L * 81599L + 101L;

        final List<MatcherTradeEvent> events = processIocBudget(iocBudget(BID, budget, size), 151L);

        assertThat(events.size(), is(4));
        checkEventTrade(events.get(1), 2L, 81599L, 50L);
        checkEventTrade(events.get(2), 3L, 81599L, 25L);
        checkEventTrade(events.get(3), 1L, 81600L, 76L);
        assertEquals(expectedState.removeAsk(0).setAskVolume(0, 24L).build(), orderBook.getL2MarketDataSnapshot(10));
    }

    @Test
    public void shouldPartiallyFillIocBudgetAskInTheMiddleOfAnOrder() {
        // average at least 81592.125: the 40 lots @ 81593 leave room for 16 of the 20 @ 81590
        // (56 lots: 4,569,160 * 80 >= 6,527,370 * 56; a 57th lot would break it)
        final long size = 80L;
        final long budget = 80L * 81593L - 70L;

        final List<MatcherTradeEvent> events = processIocBudget(iocBudget(ASK, budget, size), 56L);

        assertThat(events.size(), is(3));
        checkEventTrade(events.get(1), 4L, 81593L, 40L);
        checkEventTrade(events.get(2), 5L, 81590L, 16L);
        assertEquals(expectedState.removeBid(0).setBidVolume(0, 5L).build(), orderBook.getL2MarketDataSnapshot(10));
    }

    @Test
    public void shouldRejectIocBudgetBidWhenNothingFitsTheAverage() {
        // average at most 81598, the best ask is 81599
        final List<MatcherTradeEvent> events = processIocBudget(iocBudget(BID, 81598L * 10L, 10L), 0L);

        assertThat(events.size(), is(1));
        assertEquals(expectedState.build(), orderBook.getL2MarketDataSnapshot(10));
    }

    @Test
    public void shouldRejectIocBudgetAskWhenNothingFitsTheAverage() {
        // average at least 81594, the best bid is 81593
        final List<MatcherTradeEvent> events = processIocBudget(iocBudget(ASK, 81594L * 10L, 10L), 0L);

        assertThat(events.size(), is(1));
        assertEquals(expectedState.build(), orderBook.getL2MarketDataSnapshot(10));
    }

    @Test
    public void iocBudgetWithZeroSizeFillsAndRejectsNothing() {
        for (OrderAction action : new OrderAction[]{BID, ASK}) {
            final OrderCommand cmd = iocBudget(action, 100_000L, 0L);
            assertThat(IOrderBook.fillableBudgetLots(orderBook, cmd, OrdersProcessingConfiguration.SelfTradeProtectionMode.IGNORE), is(0L));

            processAndValidate(cmd, SUCCESS);

            // nothing to fill and nothing to reject, as with IOC
            assertTrue(cmd.extractEvents().isEmpty());
            assertEquals(expectedState.build(), orderBook.getL2MarketDataSnapshot(10));
        }
    }

    @Test
    public void iocBudgetBidStopsAtTheAverageWithBudgetLeft() {
        clearOrderBook();
        processAndValidate(OrderCommand.newOrder(GTC, TestConstants.orderIdOf(5001L), UID_1, 33L, 0L, 2L, ASK), SUCCESS);
        processAndValidate(OrderCommand.newOrder(GTC, TestConstants.orderIdOf(5002L), UID_1, 40L, 0L, 2L, ASK), SUCCESS);

        // BID 4 lots for 136 (average at most 34): a third lot @ 40 would still be within the budget (66 + 40 = 106),
        // but it would take the average to 35.33. The 2 lots @ 33 leave 2 x 1 spare, a lot @ 40 is 6 over: none fits
        final List<MatcherTradeEvent> events = processIocBudget(iocBudget(BID, 136L, 4L), 2L);

        assertThat(events.size(), is(2));
        checkEventTrade(events.get(1), 5001L, 33L, 2L);
        final L2MarketData snapshot = orderBook.getL2MarketDataSnapshot(10);
        assertThat(snapshot.askSize, is(1));
        assertThat(snapshot.askPrices[0], is(40L));
        assertThat(snapshot.askVolumes[0], is(2L));
    }

    @Test
    public void iocBudgetAskStopsAtTheAverageWithExpectationLeft() {
        clearOrderBook();
        processAndValidate(OrderCommand.newOrder(GTC, TestConstants.orderIdOf(5003L), UID_1, 35L, 35L, 2L, BID), SUCCESS);
        processAndValidate(OrderCommand.newOrder(GTC, TestConstants.orderIdOf(5004L), UID_1, 28L, 28L, 2L, BID), SUCCESS);

        // ASK 4 lots for 136 (average at least 34): the 2 lots @ 35 leave 2 x 1 spare, a lot @ 28 is 6 under: none fits
        final List<MatcherTradeEvent> events = processIocBudget(iocBudget(ASK, 136L, 4L), 2L);

        assertThat(events.size(), is(2));
        checkEventTrade(events.get(1), 5003L, 35L, 2L);
        final L2MarketData snapshot = orderBook.getL2MarketDataSnapshot(10);
        assertThat(snapshot.bidSize, is(1));
        assertThat(snapshot.bidPrices[0], is(28L));
        assertThat(snapshot.bidVolumes[0], is(2L));
    }

    // Large orders: two levels of 5,000,000 lots around an average of 300,000 per lot, so the budget is about 3e12.
    // At the second level the average check multiplies the budget by the lots filled so far: 3e12 * 5e6 = 1.5e19,
    // past Long.MAX_VALUE (about 9.2e18). The fill must still be the exact one.
    // Prices stay below MAX_PRICE so that clearOrderBook (run after each test) can still take what is left.

    @Test
    public void bigIocBudgetBidFillsCompletelyWhenTheWholeQuantityFitsTheAverage() {
        clearOrderBook();
        placeTwoBigLevels(ASK, 299_000L, 301_000L);

        // the budget is exactly what both levels cost: the average lands on the limit, every lot fits
        processIocBudget(iocBudget(BID, (299_000L + 301_000L) * BIG_LEVEL, 2 * BIG_LEVEL), 2 * BIG_LEVEL);
    }

    @Test
    public void bigIocBudgetAskFillsCompletelyWhenTheWholeQuantityFitsTheAverage() {
        clearOrderBook();
        placeTwoBigLevels(BID, 301_000L, 299_000L);

        // the expectation is exactly what both levels pay: the average lands on the limit, every lot fits
        processIocBudget(iocBudget(ASK, (301_000L + 299_000L) * BIG_LEVEL, 2 * BIG_LEVEL), 2 * BIG_LEVEL);
    }

    @Test
    public void bigIocBudgetBidStopsAtTheExactAverage() {
        clearOrderBook();
        placeTwoBigLevels(ASK, 299_000L, 301_000L);

        // average at most 299,500: the first level leaves 500 spare per lot, 2.5e9 in all;
        // each lot @ 301,000 uses 1,500 of it: 2.5e9 / 1,500 = 1,666,666.7 -> 1,666,666 more lots
        processIocBudget(iocBudget(BID, 299_500L * 2 * BIG_LEVEL, 2 * BIG_LEVEL), BIG_LEVEL + 1_666_666L);
    }

    @Test
    public void bigIocBudgetAskStopsAtTheExactAverage() {
        clearOrderBook();
        placeTwoBigLevels(BID, 301_000L, 299_000L);

        // average at least 300,500: the first level leaves 500 spare per lot, 2.5e9 in all;
        // each lot @ 299,000 uses 1,500 of it: 2.5e9 / 1,500 = 1,666,666.7 -> 1,666,666 more lots
        processIocBudget(iocBudget(ASK, 300_500L * 2 * BIG_LEVEL, 2 * BIG_LEVEL), BIG_LEVEL + 1_666_666L);
    }

    @Test
    void iocBudgetStopsAtTheFirstOwnOrderWithSelfTradeProtection() {
        final OrdersProcessingConfiguration.SelfTradeProtectionMode stp = OrdersProcessingConfiguration.SelfTradeProtectionMode.CANCEL_NEWEST;
        orderBook = createNewOrderBook(OrdersProcessingConfiguration.builder().selfTradeProtectionMode(stp).build());
        clearOrderBook();

        final long price = 100_000L;
        processAndValidate(OrderCommand.newOrder(GTC, TestConstants.orderIdOf(4101L), TestConstants.uidOf(1), price, 0, 3, ASK), SUCCESS);
        processAndValidate(OrderCommand.newOrder(GTC, TestConstants.orderIdOf(4102L), TestConstants.uidOf(2), price, 0, 2, ASK), SUCCESS);
        processAndValidate(OrderCommand.newOrder(GTC, TestConstants.orderIdOf(4103L), TestConstants.uidOf(3), price, 0, 3, ASK), SUCCESS);

        // uid 2 buys 6 with an average limit of the price itself: everything is within the limit,
        // but the walk stops at its own order after 3, and the matcher stops there too (exactly one reject)
        final OrderCommand own = OrderCommand.newOrder(IOC_BUDGET, TestConstants.orderIdOf(4104L), TestConstants.uidOf(2), 6 * price, 6 * price, 6, BID);
        assertThat(IOrderBook.fillableBudgetLots(orderBook, own, stp), is(3L));
        processAndValidate(own, SUCCESS);

        List<MatcherTradeEvent> events = own.extractEvents();
        assertThat(events.size(), is(2));
        checkEventRejection(events.get(0), 3L, 6 * price, 6 * price);
        checkEventTrade(events.get(1), 4101L, price, 3L);
        assertFalse(events.get(1).activeOrderCompleted);
        assertEquals(5L, orderBook.getL2MarketDataSnapshot(1).askVolumes[0]);

        // another user is not stopped by uid 2's order, and the average limit still applies: one step below fills nothing
        final OrderCommand belowLimit = OrderCommand.newOrder(IOC_BUDGET, TestConstants.orderIdOf(4105L), TestConstants.uidOf(4), 5 * price - 1, 5 * price - 1, 5, BID);
        assertThat(IOrderBook.fillableBudgetLots(orderBook, belowLimit, stp), is(0L));
        processAndValidate(belowLimit, SUCCESS);
        events = belowLimit.extractEvents();
        assertThat(events.size(), is(1));
        checkEventRejection(events.getFirst(), 5L, 5 * price - 1, 5 * price - 1);
        assertEquals(5L, orderBook.getL2MarketDataSnapshot(1).askVolumes[0]);

        // at the limit it fills through uid 2's order
        final OrderCommand atLimit = OrderCommand.newOrder(IOC_BUDGET, TestConstants.orderIdOf(4106L), TestConstants.uidOf(4), 5 * price, 5 * price, 5, BID);
        assertThat(IOrderBook.fillableBudgetLots(orderBook, atLimit, stp), is(5L));
        processAndValidate(atLimit, SUCCESS);
        events = atLimit.extractEvents();
        assertThat(events.size(), is(2));
        checkEventTrade(events.get(0), 4102L, price, 2L);
        checkEventTrade(events.get(1), 4103L, price, 3L);
        assertTrue(events.get(1).activeOrderCompleted);
        assertEquals(0, orderBook.getL2MarketDataSnapshot(1).askSize);
    }

    // ---------------------- FOK fillability: canFill and the book's own check ---------------------------

    private static OrderCommand fok(OrderAction action, long price, long size, UUID uid) {
        return OrderCommand.newOrder(FOK, TestConstants.orderIdOf(999L), uid, price, action == BID ? price : 0L, size, action);
    }

    private void assertFok(boolean fills, OrderAction action, long price, long size) {
        assertFok(fills, action, price, size, UID_2, OrdersProcessingConfiguration.SelfTradeProtectionMode.IGNORE);
    }

    /**
     * Checks one FOK on a fresh fixture book: first IOrderBook.canFill, then the order itself through newOrder,
     * which decides with the book's own check (the Direct book does not call canFill).
     */
    private void assertFok(boolean fills, OrderAction action, long price, long size, UUID uid,
                           OrdersProcessingConfiguration.SelfTradeProtectionMode stpMode) {
        orderBook = createNewOrderBook(OrdersProcessingConfiguration.builder().selfTradeProtectionMode(stpMode).build());
        fillFixture();

        final OrderCommand cmd = fok(action, price, size, uid);
        assertThat("canFill", IOrderBook.canFill(orderBook, cmd, stpMode), is(fills));

        processAndValidate(cmd, SUCCESS);
        final List<MatcherTradeEvent> events = cmd.extractEvents();
        if (fills) {
            final L2MarketData after = orderBook.getL2MarketDataSnapshot(Integer.MAX_VALUE);
            final L2MarketData before = expectedState.build();
            final long volumeTaken = action == BID
                    ? Arrays.stream(before.askVolumes).sum() - Arrays.stream(after.askVolumes).sum()
                    : Arrays.stream(before.bidVolumes).sum() - Arrays.stream(after.bidVolumes).sum();
            assertThat(volumeTaken, is(size));
            for (MatcherTradeEvent event : events) {
                assertThat(event.eventType, is(MatcherEventType.TRADE));
                assertTrue(action == BID ? event.price <= price : event.price >= price);
            }
            assertThat(events.stream().mapToLong(e -> e.size).sum(), is(size));
        } else {
            assertThat(events.size(), is(1));
            checkEventRejection(events.getFirst(), size, price, action == BID ? price : 0L);
            assertEquals(expectedState.build(), orderBook.getL2MarketDataSnapshot(Integer.MAX_VALUE));
        }
    }

    @Test
    public void fokBidCountsOnlyLiquidityWithinLimit() {
        // limit 81599: only the 75 @ 81599 level counts
        assertFok(true, BID, 81599L, 75L);
        assertFok(false, BID, 81599L, 76L);

        // limit 81600: the maker price equal to the limit counts too (75 + 100)
        assertFok(true, BID, 81600L, 175L);
        assertFok(false, BID, 81600L, 176L); // 245 in total, but only 175 within the limit

        // limit between two levels: 81600 counts, 200954 does not
        assertFok(true, BID, 200953L, 175L);
        assertFok(false, BID, 200953L, 176L);

        // limit above every ask: the whole side (245) counts
        assertFok(true, BID, 201000L, 245L);
        assertFok(false, BID, 201000L, 246L);
    }

    @Test
    public void fokAskCountsOnlyLiquidityWithinLimit() {
        // limit 81593: only the 40 @ 81593 level counts
        assertFok(true, ASK, 81593L, 40L);
        assertFok(false, ASK, 81593L, 41L);

        // limit 81200: 40 + 21 + 20 = 81
        assertFok(true, ASK, 81200L, 81L);
        assertFok(false, ASK, 81200L, 82L); // 96 in total, but only 81 within the limit

        // limit between two levels: 81200 counts, 10000 does not
        assertFok(true, ASK, 10001L, 81L);
        assertFok(false, ASK, 10001L, 82L);

        // limit below every bid: the whole side (96) counts
        assertFok(true, ASK, 9136L, 96L);
        assertFok(false, ASK, 9136L, 97L);
    }

    @Test
    public void fokIsRejectedWithoutLiquidityWithinLimit() {
        assertFok(false, BID, 81598L, 1L); // best ask is 81599
        assertFok(false, ASK, 81594L, 1L); // best bid is 81593
    }

    @Test
    public void fokIsRejectedForNonPositiveSize() {
        assertFok(false, BID, 81600L, 0L);
        assertFok(false, BID, 81600L, -1L);
        assertFok(false, ASK, 81200L, 0L);
    }

    @Test
    public void fokHonoursSelfTradeProtection() {
        // every resting order in the fixture belongs to UID_1
        assertFok(true, BID, 81600L, 175L, UID_1, OrdersProcessingConfiguration.SelfTradeProtectionMode.IGNORE);
        assertFok(true, ASK, 81200L, 81L, UID_1, OrdersProcessingConfiguration.SelfTradeProtectionMode.IGNORE);
        assertFok(false, BID, 81600L, 1L, UID_1, OrdersProcessingConfiguration.SelfTradeProtectionMode.CANCEL_NEWEST);
        assertFok(false, ASK, 81593L, 1L, UID_1, OrdersProcessingConfiguration.SelfTradeProtectionMode.CANCEL_NEWEST);

        // another user is not affected by the setting, the limit still applies
        assertFok(true, BID, 81600L, 175L, UID_2, OrdersProcessingConfiguration.SelfTradeProtectionMode.CANCEL_NEWEST);
        assertFok(false, BID, 81600L, 176L, UID_2, OrdersProcessingConfiguration.SelfTradeProtectionMode.CANCEL_NEWEST);
        assertFok(true, ASK, 81200L, 81L, UID_2, OrdersProcessingConfiguration.SelfTradeProtectionMode.CANCEL_NEWEST);
        assertFok(false, ASK, 81200L, 82L, UID_2, OrdersProcessingConfiguration.SelfTradeProtectionMode.CANCEL_NEWEST);
    }

    @Test
    public void canFillDoesNotChangeTheBook() {
        final OrdersProcessingConfiguration.SelfTradeProtectionMode stp = OrdersProcessingConfiguration.SelfTradeProtectionMode.IGNORE;
        IOrderBook.canFill(orderBook, fok(BID, 81600L, 175L, UID_2), stp);
        IOrderBook.canFill(orderBook, fok(BID, 81600L, 176L, UID_2), stp);
        IOrderBook.canFill(orderBook, fok(ASK, 81200L, 81L, UID_2), stp);
        IOrderBook.canFill(orderBook, fok(ASK, 81200L, 82L, UID_2), stp);

        assertEquals(expectedState.build(), orderBook.getL2MarketDataSnapshot(25));
        orderBook.validateInternalState();
    }

    @Test
    public void fokFillsWhenLevelVolumeOverflowsLong() {
        // two resting orders per price level: each size fits into a long, their sum 2^63 + 2 does not,
        // and taking a lot out of it for each taker still leaves it above Long.MAX_VALUE
        final long huge = (1L << 62) + 1;
        for (OrdersProcessingConfiguration.SelfTradeProtectionMode stp : OrdersProcessingConfiguration.SelfTradeProtectionMode.values()) {
            orderBook = createNewOrderBook(OrdersProcessingConfiguration.builder().selfTradeProtectionMode(stp).build());
            fillFixture();
            processAndValidate(OrderCommand.newOrder(GTC, TestConstants.orderIdOf(5001L), UID_1, 81598L, 0L, huge, ASK), SUCCESS);
            processAndValidate(OrderCommand.newOrder(GTC, TestConstants.orderIdOf(5002L), UID_1, 81598L, 0L, huge, ASK), SUCCESS);
            processAndValidate(OrderCommand.newOrder(GTC, TestConstants.orderIdOf(5003L), UID_1, 81594L, 82000L, huge, BID), SUCCESS);
            processAndValidate(OrderCommand.newOrder(GTC, TestConstants.orderIdOf(5004L), UID_1, 81594L, 82000L, huge, BID), SUCCESS);

            final OrderCommand[] takers = {
                    fok(BID, 81598L, 1L, UID_2),
                    fok(ASK, 81594L, 1L, UID_2),
                    OrderCommand.newOrder(FOK_BUDGET, TestConstants.orderIdOf(5005L), UID_2, 81598L, 81598L, 1L, BID),
                    OrderCommand.newOrder(FOK_BUDGET, TestConstants.orderIdOf(5006L), UID_2, 81594L, 0L, 1L, ASK)};
            for (OrderCommand taker : takers) {
                processAndValidate(taker, SUCCESS);
                final List<MatcherTradeEvent> events = taker.extractEvents();
                assertThat(stp + " " + taker.orderType + " " + taker.action, events.size(), is(1));
                final boolean buy = taker.action == BID;
                checkEventTrade(events.getFirst(), buy ? 5001L : 5003L, buy ? 81598L : 81594L, 1L);
            }

            for (long id = 5001L; id <= 5004L; id++) {
                processAndValidate(OrderCommand.cancel(TestConstants.orderIdOf(id), UID_1), SUCCESS);
            }
            assertEquals(expectedState.build(), orderBook.getL2MarketDataSnapshot(Integer.MAX_VALUE));
        }
    }

    @Test
    public void levelKeepsItsOrdersWhenVolumeWrapsToZero() {
        // 4 * 2^62 + 1 lots at one price: the level volume wraps to 1, and each command below takes one lot out of it
        final long huge = 1L << 62;
        final OrderCommand[] commands = {
                OrderCommand.newOrder(IOC, TestConstants.orderIdOf(5010L), UID_2, 81598L, 81598L, 1L, BID),
                OrderCommand.cancel(TestConstants.orderIdOf(5005L), UID_1),
                OrderCommand.reduce(TestConstants.orderIdOf(5001L), UID_1, 1L), // partial reduce
                OrderCommand.reduce(TestConstants.orderIdOf(5005L), UID_1, 1L), // removes the order
                OrderCommand.update(TestConstants.orderIdOf(5005L), UID_1, 81597L)};
        final long[] ordersLeftAt81598 = {5L, 4L, 5L, 4L, 4L};
        final boolean[] order5005Removed = {false, true, false, true, false};

        for (int i = 0; i < commands.length; i++) {
            orderBook = createNewOrderBook();
            fillFixture();
            for (long id = 5001L; id <= 5004L; id++) {
                processAndValidate(OrderCommand.newOrder(GTC, TestConstants.orderIdOf(id), UID_1, 81598L, 0L, huge, ASK), SUCCESS);
            }
            processAndValidate(OrderCommand.newOrder(GTC, TestConstants.orderIdOf(5005L), UID_1, 81598L, 0L, 1L, ASK), SUCCESS);

            final OrderCommand cmd = commands[i];
            processAndValidate(cmd, SUCCESS);

            // the level is still there with its orders, although its volume is 0 again
            final L2MarketData snapshot = orderBook.getL2MarketDataSnapshot(Integer.MAX_VALUE);
            final int level = Arrays.binarySearch(snapshot.askPrices, 81598L);
            assertTrue(level >= 0, cmd.command + ": level 81598 is gone");
            assertThat(cmd.command.name(), snapshot.askOrders[level], is(ordersLeftAt81598[i]));

            // every order that is left can be cancelled, then the book is back to the fixture
            for (long id = 5001L; id <= 5005L; id++) {
                final boolean removedAlready = order5005Removed[i] && id == 5005L;
                processAndValidate(OrderCommand.cancel(TestConstants.orderIdOf(id), UID_1),
                        removedAlready ? MATCHING_UNKNOWN_ORDER_ID : SUCCESS);
            }
            assertEquals(expectedState.build(), orderBook.getL2MarketDataSnapshot(Integer.MAX_VALUE));
        }
    }

    // MARKETABLE GTC ORDERS

    @Test
    public void shouldFullyMatchMarketableGtcOrder() {

        // size=1
        OrderCommand cmd = OrderCommand.newOrder(GTC, TestConstants.orderIdOf(123), UID_2, 81599, MAX_PRICE, 1, BID);
        processAndValidate(cmd, SUCCESS);

        L2MarketData snapshot = orderBook.getL2MarketDataSnapshot(10);
        // best ask partially matched
        L2MarketData expected = expectedState.setAskVolume(0, 74).build();
        assertEquals(expected, snapshot);

        List<MatcherTradeEvent> events = cmd.extractEvents();
        assertThat(events.size(), is(1));
        checkEventTrade(events.get(0), 2L, 81599, 1L);
    }


    @Test
    public void shouldPartiallyMatchMarketableGtcOrderAndPlace() {

        // size=77
        OrderCommand cmd = OrderCommand.newOrder(GTC, TestConstants.orderIdOf(123), UID_2, 81599, MAX_PRICE, 77, BID);
        processAndValidate(cmd, SUCCESS);

        L2MarketData snapshot = orderBook.getL2MarketDataSnapshot(10);
        // best asks fully matched, limit bid order placed
        L2MarketData expected = expectedState.removeAsk(0).insertBid(0, 81599, 2).build();
        assertEquals(expected, snapshot);

        List<MatcherTradeEvent> events = cmd.extractEvents();
        assertThat(events.size(), is(2));

        checkEventTrade(events.get(0), 2L, 81599, 50L);
        checkEventTrade(events.get(1), 3L, 81599, 25L);
    }

    @Test
    public void shouldFullyMatchMarketableGtcOrder2Prices() {

        // size=77
        OrderCommand cmd = OrderCommand.newOrder(GTC, TestConstants.orderIdOf(123), UID_2, 81600, MAX_PRICE, 77, BID);
        processAndValidate(cmd, SUCCESS);

        L2MarketData snapshot = orderBook.getL2MarketDataSnapshot(10);
        // best asks fully matched, limit bid order placed
        L2MarketData expected = expectedState.removeAsk(0).setAskVolume(0, 98).build();
        assertEquals(expected, snapshot);

        List<MatcherTradeEvent> events = cmd.extractEvents();
        assertThat(events.size(), is(3));

        checkEventTrade(events.get(0), 2L, 81599, 50L);
        checkEventTrade(events.get(1), 3L, 81599, 25L);
        checkEventTrade(events.get(2), 1L, 81600, 2L);
    }


    @Test
    public void shouldFullyMatchMarketableGtcOrderWithAllLiquidity() {

        // size=1000
        OrderCommand cmd = OrderCommand.newOrder(GTC, TestConstants.orderIdOf(123), UID_2, 220000, MAX_PRICE, 1000, BID);
        processAndValidate(cmd, SUCCESS);

        L2MarketData snapshot = orderBook.getL2MarketDataSnapshot(10);
        // best asks fully matched, limit bid order placed
        L2MarketData expected = expectedState.removeAllAsks().insertBid(0, 220000, 755).build();
        assertEquals(expected, snapshot);

        // trades only, rejection not generated for limit order
        List<MatcherTradeEvent> events = cmd.extractEvents();
        assertThat(events.size(), is(6));

        checkEventTrade(events.get(0), 2L, 81599, 50L);
        checkEventTrade(events.get(1), 3L, 81599, 25L);
        checkEventTrade(events.get(2), 1L, 81600, 100L);
        checkEventTrade(events.get(3), 10L, 200954, 10L);
        checkEventTrade(events.get(4), 8L, 201000, 28L);
        checkEventTrade(events.get(5), 9L, 201000, 32L);
    }


    // Move GTC order to marketable price
    @Test
    public void shouldMoveOrderFullyMatchAsMarketable() {

        // add new order and check it is there
        OrderCommand cmd = OrderCommand.newOrder(GTC, TestConstants.orderIdOf(83), UID_2, 81200, MAX_PRICE, 20, BID);
        processAndValidate(cmd, SUCCESS);

        List<MatcherTradeEvent> events = cmd.extractEvents();
        assertThat(events.size(), is(0));

        L2MarketData expected = expectedState.setBidVolume(2, 40).incrementBidOrdersNum(2).build();
        assertEquals(expected, orderBook.getL2MarketDataSnapshot(10));

        // move to marketable price area
        cmd = OrderCommand.update(TestConstants.orderIdOf(83), UID_2, 81602);
        processAndValidate(cmd, SUCCESS);

        // moved
        expected = expectedState.setBidVolume(2, 20).decrementBidOrdersNum(2).setAskVolume(0, 55).build();
        assertEquals(expected, orderBook.getL2MarketDataSnapshot(10));

        events = cmd.extractEvents();
        assertThat(events.size(), is(1));
        checkEventTrade(events.get(0), 2L, 81599, 20L);
    }


    @Test
    public void shouldMoveOrderFullyMatchAsMarketable2Prices() {

        OrderCommand cmd = OrderCommand.newOrder(GTC, TestConstants.orderIdOf(83), UID_2, 81594, MAX_PRICE, 100, BID);
        processAndValidate(cmd, SUCCESS);

        List<MatcherTradeEvent> events = cmd.extractEvents();
        assertThat(events.size(), is(0));

        // move to marketable zone
        cmd = OrderCommand.update(TestConstants.orderIdOf(83), UID_2, 81600);
        processAndValidate(cmd, SUCCESS);

        L2MarketData snapshot = orderBook.getL2MarketDataSnapshot(10);

        // moved
        L2MarketData expected = expectedState.removeAsk(0).setAskVolume(0, 75).build();
        assertEquals(expected, snapshot);

        events = cmd.extractEvents();
        assertThat(events.size(), is(3));
        checkEventTrade(events.get(0), 2L, 81599, 50L);
        checkEventTrade(events.get(1), 3L, 81599, 25L);
        checkEventTrade(events.get(2), 1L, 81600, 25L);

    }

    @Test
    public void shouldMoveOrderMatchesAllLiquidity() {

        OrderCommand cmd = OrderCommand.newOrder(GTC, TestConstants.orderIdOf(83), UID_2, 81594, MAX_PRICE, 246, BID);
        processAndValidate(cmd, SUCCESS);

        // move to marketable zone
        cmd = OrderCommand.update(TestConstants.orderIdOf(83), UID_2, 201000);
        processAndValidate(cmd, SUCCESS);

        L2MarketData snapshot = orderBook.getL2MarketDataSnapshot(10);

        // moved
        L2MarketData expected = expectedState.removeAllAsks().insertBid(0, 201000, 1).build();
        assertEquals(expected, snapshot);

        List<MatcherTradeEvent> events = cmd.extractEvents();
        assertThat(events.size(), is(6));
        checkEventTrade(events.get(0), 2L, 81599, 50L);
        checkEventTrade(events.get(1), 3L, 81599, 25L);
        checkEventTrade(events.get(2), 1L, 81600, 100L);
        checkEventTrade(events.get(3), 10L, 200954, 10L);
        checkEventTrade(events.get(4), 8L, 201000, 28L);
        checkEventTrade(events.get(5), 9L, 201000, 32L);
    }


    @Test
    public void multipleCommandsKeepInternalStateTest() {

        int tranNum = 25000;

        final IOrderBook localOrderBook = createNewOrderBook();
        localOrderBook.validateInternalState();

        TestOrdersGenerator.GenResult genResult = TestOrdersGenerator.generateCommands(
                tranNum,
                200,
                6,
                TestOrdersGenerator.UID_PLAIN_MAPPER,
                0,
                false,
                false,
                TestOrdersGenerator.createAsyncProgressLogger(tranNum),
                348290254);

        genResult.getCommands().forEach(cmd -> {
            cmd.setOrderId(TestConstants.orderIdOf(TestConstants.orderSeqOf(cmd.orderIdLo) + 100)); // TODO set start id
            //log.debug("{}",  cmd);
            CommandResultCode commandResultCode = IOrderBook.processCommand(localOrderBook, cmd);
            assertThat(commandResultCode, is(SUCCESS));
            localOrderBook.validateInternalState();
        });

    }

    // ------------------------------- GTT ORDERS --------------------------------

    private static OrderCommand gtt(long orderId, UUID uid, long price, long size, OrderAction action, long expireAt, long nowNs) {
        final OrderCommand cmd = OrderCommand.newOrder(GTC, TestConstants.orderIdOf(orderId), uid, price,
                action == BID ? price : 0L, size, action);
        cmd.expireAt = expireAt;
        cmd.timestamp = nowNs;
        return cmd;
    }

    private static OrderCommand at(OrderCommand cmd, long nowNs) {
        cmd.timestamp = nowNs;
        return cmd;
    }

    private IOrder orderById(long orderId) {
        final UUID id = TestConstants.orderIdOf(orderId);
        return orderBook.getOrderById(id.getMostSignificantBits(), id.getLeastSignificantBits());
    }

    private static void checkEventExpire(MatcherTradeEvent event, long orderId, UUID uid, long price, long size) {
        assertThat(event.eventType, is(MatcherEventType.EXPIRE));
        assertThat(event.getMatchedOrderId(), is(TestConstants.orderIdOf(orderId)));
        assertThat(event.getMatchedOrderUid(), is(uid));
        assertThat(event.price, is(price));
        assertThat(event.size, is(size));
        assertTrue(event.matchedOrderCompleted);
        assertFalse(event.activeOrderCompleted);
    }

    @Test
    public void gttExpiredMakersAreCancelledWhenMatchingReachesThem() {
        clearOrderBook();
        processAndValidate(gtt(2001, UID_1, 100, 10, ASK, 1_000, 0), SUCCESS);
        processAndValidate(at(OrderCommand.newOrder(GTC, TestConstants.orderIdOf(2002), UID_1, 100, 0, 5, ASK), 0), SUCCESS);
        processAndValidate(gtt(2003, UID_1, 101, 7, ASK, 5_000, 0), SUCCESS);
        processAndValidate(gtt(2004, UID_1, 105, 3, ASK, 1_000, 0), SUCCESS);

        // 2001 expires exactly at expireAt; the taker does not reach 2004
        final OrderCommand taker = at(OrderCommand.newOrder(GTC, TestConstants.orderIdOf(2010), UID_2, 101, 101, 6, BID), 1_000);
        processAndValidate(taker, SUCCESS);

        final List<MatcherTradeEvent> events = taker.extractEvents();
        assertThat(events.size(), is(3));
        checkEventExpire(events.get(0), 2001, UID_1, 100, 10);
        checkEventTrade(events.get(1), 2002, 100, 5);
        checkEventTrade(events.get(2), 2003, 101, 1);
        assertTrue(events.get(2).activeOrderCompleted);

        assertNull(orderById(2001));
        assertNull(orderById(2002));
        assertEquals(5_000L, orderById(2003).getExpireAt());
        // matching did not reach it: it stays until then
        assertEquals(1_000L, orderById(2004).getExpireAt());
        assertEquals(new L2MarketData(new long[]{101, 105}, new long[]{6, 3}, new long[]{1, 1}, new long[0], new long[0], new long[0]),
                orderBook.getL2MarketDataSnapshot(25));
    }

    @Test
    public void gttTradesBeforeExpireAt() {
        clearOrderBook();
        processAndValidate(gtt(2001, UID_1, 100, 10, BID, 1_000, 0), SUCCESS);

        final OrderCommand taker = at(OrderCommand.newOrder(IOC, TestConstants.orderIdOf(2010), UID_2, 100, 0, 4, ASK), 999);
        processAndValidate(taker, SUCCESS);

        final List<MatcherTradeEvent> events = taker.extractEvents();
        assertThat(events.size(), is(1));
        checkEventTrade(events.get(0), 2001, 100, 4);
        assertEquals(1_000L, orderById(2001).getExpireAt());
        assertEquals(6L, orderById(2001).getSize() - orderById(2001).getFilled());
    }

    @Test
    public void gttFokSkipsExpiredOrders() {
        clearOrderBook();
        processAndValidate(gtt(2001, UID_1, 100, 10, ASK, 1_000, 0), SUCCESS);
        processAndValidate(at(OrderCommand.newOrder(GTC, TestConstants.orderIdOf(2002), UID_1, 100, 0, 5, ASK), 0), SUCCESS);

        // only 5 are valid: rejected, and nothing is matched or removed
        final OrderCommand fok8 = at(OrderCommand.newOrder(FOK, TestConstants.orderIdOf(2010), UID_2, 100, 100, 8, BID), 2_000);
        processAndValidate(fok8, SUCCESS);
        List<MatcherTradeEvent> events = fok8.extractEvents();
        assertThat(events.size(), is(1));
        checkEventRejection(events.get(0), 8, 100, null);
        assertNotNull(orderById(2001));

        // a budget of 499 can not buy the 5 valid lots
        final OrderCommand budget499 = at(OrderCommand.newOrder(FOK_BUDGET, TestConstants.orderIdOf(2011), UID_2, 499, 499, 5, BID), 2_000);
        processAndValidate(budget499, SUCCESS);
        events = budget499.extractEvents();
        assertThat(events.size(), is(1));
        checkEventRejection(events.get(0), 5, 499, null);

        final OrderCommand budget500 = at(OrderCommand.newOrder(FOK_BUDGET, TestConstants.orderIdOf(2012), UID_2, 500, 500, 5, BID), 2_000);
        processAndValidate(budget500, SUCCESS);
        events = budget500.extractEvents();
        assertThat(events.size(), is(2));
        checkEventExpire(events.get(0), 2001, UID_1, 100, 10);
        checkEventTrade(events.get(1), 2002, 100, 5);

        processAndValidate(gtt(2003, UID_1, 100, 10, ASK, 3_000, 2_000), SUCCESS);
        processAndValidate(at(OrderCommand.newOrder(GTC, TestConstants.orderIdOf(2004), UID_1, 100, 0, 5, ASK), 2_000), SUCCESS);
        final OrderCommand fok5 = at(OrderCommand.newOrder(FOK, TestConstants.orderIdOf(2013), UID_2, 100, 100, 5, BID), 3_000);
        processAndValidate(fok5, SUCCESS);
        events = fok5.extractEvents();
        assertThat(events.size(), is(2));
        checkEventExpire(events.get(0), 2003, UID_1, 100, 10);
        checkEventTrade(events.get(1), 2004, 100, 5);
        assertEquals(0, orderBook.getL2MarketDataSnapshot(25).askSize);
    }

    @Test
    public void gttIocBudgetBidSkipsExpiredOrders() {
        clearOrderBook();
        processAndValidate(gtt(2001, UID_1, 30, 2, ASK, 1_000, 0), SUCCESS);
        processAndValidate(at(OrderCommand.newOrder(GTC, TestConstants.orderIdOf(2002), UID_1, 33, 0, 2, ASK), 0), SUCCESS);
        processAndValidate(at(OrderCommand.newOrder(GTC, TestConstants.orderIdOf(2003), UID_1, 40, 0, 2, ASK), 0), SUCCESS);

        // BID 4 for 136 (average at most 34): the expired lots @ 30 do not count, 2 @ 33 leave 2 spare,
        // a lot @ 40 is 6 over: 2 fill. Counting the expired lots would let 2 @ 40 through (average 36.5)
        final List<MatcherTradeEvent> events = processIocBudget(at(iocBudget(BID, 136L, 4L), 2_000), 2L);

        assertThat(events.size(), is(3));
        checkEventExpire(events.get(1), 2001, UID_1, 30, 2);
        checkEventTrade(events.get(2), 2002, 33, 2);
        assertNull(orderById(2001));
        assertEquals(2L, orderById(2003).getSize());
    }

    @Test
    public void gttIocBudgetAskSkipsExpiredOrders() {
        clearOrderBook();
        processAndValidate(gtt(2001, UID_1, 44, 2, BID, 1_000, 0), SUCCESS);
        processAndValidate(at(OrderCommand.newOrder(GTC, TestConstants.orderIdOf(2002), UID_1, 41, 41, 2, BID), 0), SUCCESS);
        processAndValidate(at(OrderCommand.newOrder(GTC, TestConstants.orderIdOf(2003), UID_1, 34, 34, 2, BID), 0), SUCCESS);

        // ASK 4 for 160 (average at least 40): the expired lots @ 44 do not count, 2 @ 41 leave 2 spare,
        // a lot @ 34 is 6 under: 2 fill. Counting the expired lots would let 2 @ 34 through (average 37.5)
        final List<MatcherTradeEvent> events = processIocBudget(at(iocBudget(ASK, 160L, 4L), 2_000), 2L);

        assertThat(events.size(), is(3));
        checkEventExpire(events.get(1), 2001, UID_1, 44, 2);
        checkEventTrade(events.get(2), 2002, 41, 2);
        assertNull(orderById(2001));
        assertEquals(2L, orderById(2003).getSize());
    }

    @Test
    public void gttMoveOfExpiredOrderCancelsIt() {
        clearOrderBook();
        processAndValidate(gtt(2001, UID_1, 90, 10, BID, 1_000, 0), SUCCESS);
        processAndValidate(gtt(2002, UID_1, 80, 3, BID, 1_000, 0), SUCCESS);

        // before expireAt a move works and keeps the expiration
        processAndValidate(at(OrderCommand.update(TestConstants.orderIdOf(2002), UID_1, 75), 999), SUCCESS);
        assertEquals(1_000L, orderById(2002).getExpireAt());

        final OrderCommand move = at(OrderCommand.update(TestConstants.orderIdOf(2001), UID_1, 95), 1_000);
        processAndValidate(move, MATCHING_ORDER_EXPIRED);
        final List<MatcherTradeEvent> events = move.extractEvents();
        assertThat(events.size(), is(1));
        checkEventReduce(events.get(0), 10, 90, true, 90L);
        assertThat(move.action, is(BID));
        assertNull(orderById(2001));

        // an expired order can still be cancelled
        final OrderCommand cancel = at(OrderCommand.cancel(TestConstants.orderIdOf(2002), UID_1), 1_000);
        processAndValidate(cancel, SUCCESS);
        checkEventReduce(cancel.matcherEvent, 3, 75, true, 80L);
        assertEquals(0, orderBook.getL2MarketDataSnapshot(25).bidSize);
    }

    @Test
    public void gttExpiredOwnOrderIsNotSelfTrade() {
        this.orderBook = createNewOrderBook(OrdersProcessingConfiguration.builder()
                .riskProcessingMode(OrdersProcessingConfiguration.RiskProcessingMode.FULL_PER_CURRENCY)
                .marginTradingMode(OrdersProcessingConfiguration.MarginTradingMode.MARGIN_TRADING_ENABLED)
                .selfTradeProtectionMode(OrdersProcessingConfiguration.SelfTradeProtectionMode.CANCEL_NEWEST)
                .build());

        processAndValidate(gtt(2001, UID_1, 100, 5, ASK, 1_000, 0), SUCCESS);
        processAndValidate(at(OrderCommand.newOrder(GTC, TestConstants.orderIdOf(2002), UID_2, 100, 0, 5, ASK), 0), SUCCESS);

        final OrderCommand taker = at(OrderCommand.newOrder(GTC, TestConstants.orderIdOf(2010), UID_1, 100, 100, 5, BID), 1_000);
        processAndValidate(taker, SUCCESS);
        final List<MatcherTradeEvent> events = taker.extractEvents();
        assertThat(events.size(), is(2));
        checkEventExpire(events.get(0), 2001, UID_1, 100, 5);
        checkEventTrade(events.get(1), 2002, 100, 5);
    }

    @Test
    public void gttSerializationKeepsExpireAt() {
        processAndValidate(gtt(2001, UID_1, 81598, 10, ASK, 1_000, 0), SUCCESS);
        processAndValidate(gtt(2002, UID_2, 81580, 7, BID, Long.MAX_VALUE, 0), SUCCESS);

        final Bytes<?> bytes = Bytes.allocateElasticOnHeap();
        orderBook.writeMarshallable(bytes);
        final IOrderBook restored = IOrderBook.create(bytes, ObjectsPool.createDefaultTestPool(),
                OrderBookEventsHelper.NON_POOLED_EVENTS_HELPER, LoggingConfiguration.DEFAULT);

        assertEquals(orderBook.stateHash(), restored.stateHash());
        final UUID id1 = TestConstants.orderIdOf(2001);
        final UUID id2 = TestConstants.orderIdOf(2002);
        final UUID id3 = TestConstants.orderIdOf(3);
        assertEquals(1_000L, restored.getOrderById(id1.getMostSignificantBits(), id1.getLeastSignificantBits()).getExpireAt());
        assertEquals(Long.MAX_VALUE, restored.getOrderById(id2.getMostSignificantBits(), id2.getLeastSignificantBits()).getExpireAt());
        assertEquals(0L, restored.getOrderById(id3.getMostSignificantBits(), id3.getLeastSignificantBits()).getExpireAt());

        // expireAt is part of the state
        final IOrderBook other = createNewOrderBook();
        fillFixtureInto(other);
        processAndValidateOn(other, gtt(2001, UID_1, 81598, 10, ASK, 1_001, 0));
        processAndValidateOn(other, gtt(2002, UID_2, 81580, 7, BID, Long.MAX_VALUE, 0));
        assertNotEquals(orderBook.stateHash(), other.stateHash());
    }

    private void fillFixtureInto(IOrderBook book) {
        final IOrderBook saved = this.orderBook;
        this.orderBook = book;
        fillFixture();
        this.orderBook = saved;
    }

    private static void processAndValidateOn(IOrderBook book, OrderCommand cmd) {
        assertThat(IOrderBook.processCommand(book, cmd), is(SUCCESS));
        book.validateInternalState();
    }

    // ------------------------------- UTILITY METHODS --------------------------

    public void processAndValidate(OrderCommand cmd, CommandResultCode expectedCmdState) {
        CommandResultCode resultCode = IOrderBook.processCommand(orderBook, cmd);
        assertThat(resultCode, is(expectedCmdState));
        orderBook.validateInternalState();
    }

    public void checkEventTrade(MatcherTradeEvent event, long matchedId, long price, long size) {
        assertThat(event.eventType, is(MatcherEventType.TRADE));
        assertThat(event.getMatchedOrderId(), is(TestConstants.orderIdOf(matchedId)));
        assertThat(event.price, is(price));
        assertThat(event.size, is(size));
        // TODO add more checks for MatcherTradeEvent
    }

    public void checkEventRejection(MatcherTradeEvent event, long size, long price, Long bidderHoldPrice) {
        assertThat(event.eventType, is(MatcherEventType.REJECT));
        assertThat(event.size, is(size));
        assertThat(event.price, is(price));
        assertTrue(event.activeOrderCompleted);
        if (bidderHoldPrice != null) {
            assertThat(event.bidderHoldPrice, is(bidderHoldPrice));
        }
    }

    public void checkEventReduce(MatcherTradeEvent event, long reduceSize, long price, boolean completed, Long bidderHoldPrice) {
        assertThat(event.eventType, is(MatcherEventType.REDUCE));
        assertThat(event.size, is(reduceSize));
        assertThat(event.price, is(price));
        assertThat(event.activeOrderCompleted, is(completed));
        assertNull(event.nextEvent);
        if (bidderHoldPrice != null) {
            assertThat(event.bidderHoldPrice, is(bidderHoldPrice));
        }
    }


    @Test
    public void testSelfTradePreventionGtcCancelTaker() {
        this.orderBook = createNewOrderBook(OrdersProcessingConfiguration.builder()
                .riskProcessingMode(OrdersProcessingConfiguration.RiskProcessingMode.FULL_PER_CURRENCY)
                .marginTradingMode(OrdersProcessingConfiguration.MarginTradingMode.MARGIN_TRADING_ENABLED)
                .selfTradeProtectionMode(OrdersProcessingConfiguration.SelfTradeProtectionMode.CANCEL_NEWEST)
                .build());
        clearOrderBook();

        final long price = 100_000L;
        final UUID uid = TestConstants.uidOf(5001);

        OrderCommand makerAsk = OrderCommand.newOrder(GTC, TestConstants.orderIdOf(1001L), uid, price, 0L, 10L, ASK);
        processAndValidate(makerAsk, SUCCESS);

        L2MarketData snapshotBefore = orderBook.getL2MarketDataSnapshot(10);
        assertEquals(1, snapshotBefore.askSize);
        assertEquals(price, snapshotBefore.askPrices[0]);
        assertEquals(10L, snapshotBefore.askVolumes[0]);
        assertEquals(0, snapshotBefore.bidSize);

        OrderCommand takerBid = OrderCommand.newOrder(GTC, TestConstants.orderIdOf(1002L), uid, price, price * 2, 10L, BID);
        processAndValidate(takerBid, SUCCESS);

        assertNotNull(takerBid.matcherEvent);
        assertEquals(MatcherEventType.REJECT, takerBid.matcherEvent.eventType);
        assertEquals(10L, takerBid.matcherEvent.size);

        L2MarketData snapshotAfter = orderBook.getL2MarketDataSnapshot(10);
        assertEquals(1, snapshotAfter.askSize);
        assertEquals(price, snapshotAfter.askPrices[0]);
        assertEquals(10L, snapshotAfter.askVolumes[0]);
        assertEquals(0, snapshotAfter.bidSize);
    }

    @Test
    public void testSelfTradePreventionPartialFillThenReject() {
        this.orderBook = createNewOrderBook(OrdersProcessingConfiguration.builder()
                .riskProcessingMode(OrdersProcessingConfiguration.RiskProcessingMode.FULL_PER_CURRENCY)
                .marginTradingMode(OrdersProcessingConfiguration.MarginTradingMode.MARGIN_TRADING_ENABLED)
                .selfTradeProtectionMode(OrdersProcessingConfiguration.SelfTradeProtectionMode.CANCEL_NEWEST)
                .build());
        clearOrderBook();

        final long price = 100_000L;
        final UUID userA = TestConstants.uidOf(7001);
        final UUID userB = TestConstants.uidOf(7002);

        OrderCommand makerAskB = OrderCommand.newOrder(GTC, TestConstants.orderIdOf(2001L), userB, price, 0L, 5L, ASK);
        processAndValidate(makerAskB, SUCCESS);

        OrderCommand makerAskA = OrderCommand.newOrder(GTC, TestConstants.orderIdOf(2002L), userA, price, 0L, 10L, ASK);
        processAndValidate(makerAskA, SUCCESS);

        OrderCommand takerBidA = OrderCommand.newOrder(GTC, TestConstants.orderIdOf(2003L), userA, price, price * 2, 15L, BID);
        processAndValidate(takerBidA, SUCCESS);

        assertNotNull(takerBidA.matcherEvent);
        assertEquals(MatcherEventType.REJECT, takerBidA.matcherEvent.eventType);
        assertEquals(10L, takerBidA.matcherEvent.size);

        MatcherTradeEvent tradeEvent = takerBidA.matcherEvent.nextEvent;
        assertNotNull(tradeEvent);
        assertEquals(MatcherEventType.TRADE, tradeEvent.eventType);
        assertEquals(5L, tradeEvent.size);
        assertEquals(userB, tradeEvent.getMatchedOrderUid());

        L2MarketData snapshot = orderBook.getL2MarketDataSnapshot(10);
        assertEquals(1, snapshot.askSize);
        assertEquals(10L, snapshot.askVolumes[0]);
        assertEquals(0, snapshot.bidSize);
    }

    @Test
    void shouldRejectEntireFokWhenOwnOrderBlocksSamePriceQueue() {
        orderBook = createNewOrderBook(OrdersProcessingConfiguration.builder()
                .selfTradeProtectionMode(OrdersProcessingConfiguration.SelfTradeProtectionMode.CANCEL_NEWEST)
                .build());
        clearOrderBook();

        final long price = 100_000L;
        processAndValidate(OrderCommand.newOrder(GTC, TestConstants.orderIdOf(3001L), TestConstants.uidOf(1), price, 0, 3, ASK), SUCCESS);
        processAndValidate(OrderCommand.newOrder(GTC, TestConstants.orderIdOf(3002L), TestConstants.uidOf(2), price, 0, 2, ASK), SUCCESS);
        processAndValidate(OrderCommand.newOrder(GTC, TestConstants.orderIdOf(3003L), TestConstants.uidOf(3), price, 0, 3, ASK), SUCCESS);

        final OrderCommand fok = OrderCommand.newOrder(FOK_BUDGET, TestConstants.orderIdOf(3004L), TestConstants.uidOf(2), price * 4, price * 4, 4, BID);
        processAndValidate(fok, SUCCESS);

        assertNotNull(fok.matcherEvent);
        assertEquals(MatcherEventType.REJECT, fok.matcherEvent.eventType);
        assertEquals(4L, fok.matcherEvent.size);
        assertNull(fok.matcherEvent.nextEvent);
        assertEquals(8L, orderBook.getL2MarketDataSnapshot(1).askVolumes[0]);

        final OrderCommand fullyFillable = OrderCommand.newOrder(FOK_BUDGET, TestConstants.orderIdOf(3005L), TestConstants.uidOf(2), price * 3, price * 3, 3, BID);
        processAndValidate(fullyFillable, SUCCESS);
        assertNotNull(fullyFillable.matcherEvent);
        assertEquals(MatcherEventType.TRADE, fullyFillable.matcherEvent.eventType);
        assertEquals(TestConstants.orderIdOf(3001L), fullyFillable.matcherEvent.getMatchedOrderId());
    }

    private static OrderCommand iocBudget(OrderAction action, long budget, long size) {
        return OrderCommand.newOrder(IOC_BUDGET, TestConstants.orderIdOf(123L), UID_2, budget, budget, size, action);
    }

    /**
     * Checks IOrderBook.fillableBudgetLots on the book, then places the order through newOrder
     * (the Direct book uses its own walk) and checks that trades plus reject add up to the size.
     */
    private List<MatcherTradeEvent> processIocBudget(OrderCommand cmd, long expectedFilled) {
        assertThat("fillableBudgetLots",
                IOrderBook.fillableBudgetLots(orderBook, cmd, OrdersProcessingConfiguration.SelfTradeProtectionMode.IGNORE),
                is(expectedFilled));

        processAndValidate(cmd, SUCCESS);
        final List<MatcherTradeEvent> events = cmd.extractEvents();

        final long traded = events.stream().filter(e -> e.eventType == MatcherEventType.TRADE).mapToLong(e -> e.size).sum();
        assertThat(traded, is(expectedFilled));
        final long rejected = cmd.size - expectedFilled;
        if (rejected > 0) {
            // one reject at the head of the chain; as with IOC, no trade reports the taker as completed
            checkEventRejection(events.getFirst(), rejected, cmd.price, cmd.reserveBidPrice);
            assertTrue(events.stream().skip(1).noneMatch(e -> e.activeOrderCompleted));
        } else {
            // completely filled: the last trade completes the taker, as for FOK_BUDGET
            assertTrue(events.getLast().activeOrderCompleted);
        }
        return events;
    }

    private void placeTwoBigLevels(OrderAction makerAction, long firstPrice, long secondPrice) {
        final long reserve1 = makerAction == BID ? firstPrice : 0L;
        final long reserve2 = makerAction == BID ? secondPrice : 0L;
        processAndValidate(OrderCommand.newOrder(GTC, TestConstants.orderIdOf(6001L), UID_1, firstPrice, reserve1, BIG_LEVEL, makerAction), SUCCESS);
        processAndValidate(OrderCommand.newOrder(GTC, TestConstants.orderIdOf(6002L), UID_1, secondPrice, reserve2, BIG_LEVEL, makerAction), SUCCESS);
    }

}
