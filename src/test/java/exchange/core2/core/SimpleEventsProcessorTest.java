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
package exchange.core2.core;

import exchange.core2.tests.util.TestConstants;
import exchange.core2.core.common.L2MarketData;
import exchange.core2.core.common.L2MarketDataDelta;
import exchange.core2.core.common.MatcherEventType;
import exchange.core2.core.common.MatcherTradeEvent;
import exchange.core2.core.common.OrderAction;
import exchange.core2.core.common.OrderType;
import exchange.core2.core.common.api.ApiCancelOrder;
import exchange.core2.core.common.api.ApiPlaceOrder;
import exchange.core2.core.common.api.ApiReduceOrder;
import exchange.core2.core.common.api.ApiRemoveUser;
import exchange.core2.core.common.api.ApiReset;
import exchange.core2.core.common.api.ApiResumeUser;
import exchange.core2.core.common.api.ApiSuspendUser;
import exchange.core2.core.common.cmd.CommandResultCode;
import exchange.core2.core.common.cmd.OrderCommand;
import exchange.core2.core.common.cmd.OrderCommandType;
import org.hamcrest.core.Is;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Captor;
import org.mockito.Mock;
import org.mockito.junit.MockitoJUnitRunner;

import java.util.List;
import org.mockito.junit.jupiter.MockitoExtension;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
public final class SimpleEventsProcessorTest {

    private SimpleEventsProcessor processor;

    @Mock
    private IEventsHandler handler;

    @Captor
    private ArgumentCaptor<IEventsHandler.ApiCommandResult> commandResultCaptor;

    @Captor
    private ArgumentCaptor<IEventsHandler.ReduceEvent> reduceEventCaptor;

    @Captor
    private ArgumentCaptor<IEventsHandler.TradeEvent> tradeEventCaptor;

    @Captor
    private ArgumentCaptor<IEventsHandler.RejectEvent> rejectEventCaptor;

    @Captor
    private ArgumentCaptor<IEventsHandler.ExpireEvent> expireEventCaptor;

    @Captor
    private ArgumentCaptor<IEventsHandler.OrderBook> orderBookCaptor;

    @BeforeEach
    public void before() {
        processor = new SimpleEventsProcessor(handler);
    }

    @Test
    public void shouldHandleSimpleCommand() {

        OrderCommand cmd = sampleCancelCommand();

        processor.accept(cmd, 192837L);

        verify(handler, times(1)).commandResult(commandResultCaptor.capture());
        verify(handler, never()).tradeEvent(any());
        verify(handler, never()).rejectEvent(any());
        verify(handler, never()).reduceEvent(any());

        assertThat(commandResultCaptor.getValue().getCommand(),
                Is.is(ApiCancelOrder.builder().orderId(TestConstants.orderIdOf(123L)).symbol(3).uid(TestConstants.uidOf(29851)).build()));
    }

    @Test
    public void shouldLeaveBinaryEventsForReportDecoding() {
        final var second = MatcherTradeEvent.builder().eventType(MatcherEventType.BINARY_EVENT)
                .section(2).price(42L).build();
        final var first = MatcherTradeEvent.builder().eventType(MatcherEventType.BINARY_EVENT)
                .section(1).nextEvent(second).build();
        final var cmd = OrderCommand.builder().command(OrderCommandType.BINARY_DATA_QUERY).matcherEvent(first).build();

        processor.accept(cmd, 10L);

        verifyNoInteractions(handler);
        assertSame(first, cmd.matcherEvent);
        assertSame(second, first.nextEvent);
        assertEquals(42L, second.price);
    }

    @Test
    public void shouldReportUserLifecycleResults() {
        final var uid = TestConstants.uidOf(29851);
        final var cmd = OrderCommand.builder().command(OrderCommandType.SUSPEND_USER).uid(uid)
                .resultCode(CommandResultCode.SUCCESS).timestamp(123L).build();
        processor.accept(cmd, 10L);
        cmd.command = OrderCommandType.RESUME_USER;
        cmd.resultCode = CommandResultCode.USER_MGMT_USER_NOT_SUSPENDED;
        cmd.timestamp = 124L;
        processor.accept(cmd, 11L);
        cmd.command = OrderCommandType.REMOVE_USER;
        cmd.resultCode = CommandResultCode.SUCCESS;
        cmd.timestamp = 125L;
        processor.accept(cmd, 12L);

        verify(handler, times(3)).commandResult(commandResultCaptor.capture());
        verifyNoMoreInteractions(handler);
        final var results = commandResultCaptor.getAllValues();
        assertEquals(List.of(
                new IEventsHandler.ApiCommandResult(ApiSuspendUser.builder().uid(uid).build(), CommandResultCode.SUCCESS, 10L),
                new IEventsHandler.ApiCommandResult(ApiResumeUser.builder().uid(uid).build(), CommandResultCode.USER_MGMT_USER_NOT_SUSPENDED, 11L),
                new IEventsHandler.ApiCommandResult(ApiRemoveUser.builder().uid(uid).build(), CommandResultCode.SUCCESS, 12L)), results);
        assertEquals(List.of(123L, 124L, 125L), results.stream().map(result -> result.command.timestamp).toList());
    }

    @Test
    public void shouldReportResetResult() {
        final var cmd = OrderCommand.builder()
                .command(OrderCommandType.RESET)
                .resultCode(CommandResultCode.SUCCESS)
                .timestamp(123L)
                .build();

        processor.accept(cmd, 10L);

        verify(handler, times(1)).commandResult(commandResultCaptor.capture());
        verifyNoMoreInteractions(handler);
        final var result = commandResultCaptor.getValue();
        assertEquals(ApiReset.builder().build(), result.getCommand());
        assertEquals(CommandResultCode.SUCCESS, result.getResultCode());
        assertEquals(10L, result.getSeq());
        assertEquals(123L, result.command.timestamp);
    }

    @Test
    public void shouldPassSnapshotReferenceSeqToOrderBookEvent() {

        OrderCommand cmd = samplePlaceOrderCommand();

        cmd.marketData = new L2MarketData(
                new long[]{20100L}, new long[]{5L}, new long[]{1L},
                new long[]{20000L}, new long[]{7L}, new long[]{2L});
        cmd.marketData.referenceSeq = 192837L;

        processor.accept(cmd, 192900L);

        verify(handler, times(1)).orderBook(orderBookCaptor.capture());

        assertThat(orderBookCaptor.getValue(), Is.is(new IEventsHandler.OrderBook(
                cmd.symbol,
                List.of(new IEventsHandler.OrderBookRecord(20100L, 5L, 1)),
                List.of(new IEventsHandler.OrderBookRecord(20000L, 7L, 2)),
                cmd.timestamp,
                192837L)));
    }

    @Test
    public void deliversImmutableDeltaAfterMatchingEventsAndBeforeSnapshot() {
        final OrderCommand cmd = commandWithDelta();
        final ArgumentCaptor<IEventsHandler.OrderBookDelta> captor =
                ArgumentCaptor.forClass(IEventsHandler.OrderBookDelta.class);
        processor.accept(cmd, 18L);
        cmd.marketDataDelta.resetRows();

        final var calls = inOrder(handler);
        calls.verify(handler).commandResult(any());
        calls.verify(handler).reduceEvent(any());
        calls.verify(handler).orderBookDelta(captor.capture());
        calls.verify(handler).orderBook(any());

        final IEventsHandler.OrderBookDelta delta = captor.getValue();
        assertEquals(new IEventsHandler.OrderBookDelta(cmd.symbol, 18L, cmd.timestamp, 15L,
                List.of(new IEventsHandler.OrderBookRecord(20100, 0, 0)), List.of()), delta);
        assertThrows(UnsupportedOperationException.class, () -> delta.asks.clear());
    }

    @Test
    public void orderBookDeltaHasValueSemantics() {
        final List<IEventsHandler.OrderBookRecord> asks = List.of(new IEventsHandler.OrderBookRecord(101, 5, 2));
        final List<IEventsHandler.OrderBookRecord> bids = List.of(new IEventsHandler.OrderBookRecord(100, 0, 0));
        final var delta = new IEventsHandler.OrderBookDelta(1, 2, 3, 4, asks, bids);
        assertEquals(1, delta.getSymbol());
        assertEquals(2, delta.getSeq());
        assertEquals(3, delta.getTimestamp());
        assertEquals(4, delta.getPreviousUpdateSeq());
        assertEquals(asks, delta.getAsks());
        assertEquals(bids, delta.getBids());

        final var same = new IEventsHandler.OrderBookDelta(1, 2, 3, 4, asks, bids);
        assertEquals(same, delta);
        assertEquals(same.hashCode(), delta.hashCode());
        assertEquals("IEventsHandler.OrderBookDelta(symbol=1, seq=2, timestamp=3, previousUpdateSeq=4, asks=" + asks
                + ", bids=" + bids + ")", delta.toString());

        // each field on its own makes a difference
        for (var other : List.of(
                new IEventsHandler.OrderBookDelta(9, 2, 3, 4, asks, bids),
                new IEventsHandler.OrderBookDelta(1, 9, 3, 4, asks, bids),
                new IEventsHandler.OrderBookDelta(1, 2, 9, 4, asks, bids),
                new IEventsHandler.OrderBookDelta(1, 2, 3, 9, asks, bids),
                new IEventsHandler.OrderBookDelta(1, 2, 3, 4, bids, bids),
                new IEventsHandler.OrderBookDelta(1, 2, 3, 4, asks, asks))) {
            assertNotEquals(delta, other);
        }
    }

    @Test
    public void stillDeliversDeltaWhenMatchingCallbackThrows() {
        final OrderCommand cmd = commandWithDelta();
        doThrow(new IllegalStateException("test failure")).when(handler).reduceEvent(any());
        processor.accept(cmd, 18L);
        verify(handler).orderBookDelta(any());
    }

    private OrderCommand commandWithDelta() {
        final OrderCommand cmd = sampleReduceCommand();
        cmd.matcherEvent = MatcherTradeEvent.builder()
                .eventType(MatcherEventType.REDUCE)
                .activeOrderCompleted(true)
                .price(20100L)
                .size(1L)
                .build();
        cmd.marketData = new L2MarketData(0, 0);
        cmd.marketDataDelta = new L2MarketDataDelta(new L2MarketDataDelta.OverflowPool());
        cmd.marketDataDelta.previousUpdateSeq = 15L;
        cmd.marketDataDelta.append(OrderAction.ASK, 20100L, 0, 0);
        return cmd;
    }

    @Test
    public void shouldHandleWithReduceCommand() {

        OrderCommand cmd = sampleReduceCommand();

        cmd.matcherEvent = MatcherTradeEvent.builder()
                .eventType(MatcherEventType.REDUCE)
                .activeOrderCompleted(true)
                .price(20100L)
                .size(8272L)
                .nextEvent(null)
                .build();

        processor.accept(cmd, 192837L);

        verify(handler, times(1)).commandResult(commandResultCaptor.capture());
        verify(handler, never()).tradeEvent(any());
        verify(handler, never()).rejectEvent(any());
        verify(handler, times(1)).reduceEvent(reduceEventCaptor.capture());

        assertThat(commandResultCaptor.getValue().getCommand(),
                Is.is(ApiReduceOrder.builder().orderId(TestConstants.orderIdOf(123L)).reduceSize(3200L).symbol(3).uid(TestConstants.uidOf(29851)).build()));

        assertThat(reduceEventCaptor.getValue().getOrderId(), Is.is(TestConstants.orderIdOf(123L)));
        assertThat(reduceEventCaptor.getValue().getPrice(), Is.is(20100L));
        assertThat(reduceEventCaptor.getValue().getReducedVolume(), Is.is(8272L));
        assertTrue(reduceEventCaptor.getValue().isOrderCompleted());
    }

    @Test
    public void shouldHandleWithSingleTrade() {

        OrderCommand cmd = samplePlaceOrderCommand();

        cmd.matcherEvent = MatcherTradeEvent.builder()
                .eventType(MatcherEventType.TRADE)
                .activeOrderCompleted(false)
                .matchedOrderId(TestConstants.orderIdOf(276810L))
                .matchedOrderUid(TestConstants.uidOf(10332))
                .matchedOrderCompleted(true)
                .price(20100L)
                .size(8272L)
                .nextEvent(null)
                .build();


        processor.accept(cmd, 192837L);

        verify(handler, times(1)).commandResult(commandResultCaptor.capture());
        verify(handler, never()).rejectEvent(any());
        verify(handler, never()).reduceEvent(any());
        verify(handler, times(1)).tradeEvent(tradeEventCaptor.capture());

        assertThat(commandResultCaptor.getValue().getCommand(),
                Is.is(ApiPlaceOrder.builder()
                        .orderId(TestConstants.orderIdOf(123L))
                        .symbol(3)
                        .price(52200L)
                        .size(3200L)
                        .reservePrice(12800L)
                        .action(OrderAction.BID)
                        .orderType(OrderType.IOC)
                        .uid(TestConstants.uidOf(29851))
                        .userCookie(44188)
                        .build()));

        IEventsHandler.TradeEvent tradeEvent = tradeEventCaptor.getValue();
        assertThat(tradeEvent.getSymbol(), Is.is(3));
        assertThat(tradeEvent.getTotalVolume(), Is.is(8272L));
        assertThat(tradeEvent.getTakerOrderId(), Is.is(TestConstants.orderIdOf(123L)));
        assertThat(tradeEvent.getTakerUid(), Is.is(TestConstants.uidOf(29851)));
        assertThat(tradeEvent.getTakerAction(), Is.is(OrderAction.BID));
        assertFalse(tradeEvent.isTakeOrderCompleted());

        List<IEventsHandler.Trade> trades = tradeEvent.getTrades();
        assertThat(trades.size(), Is.is(1));
        IEventsHandler.Trade trade = trades.get(0);

        assertThat(trade.getMakerOrderId(), Is.is(TestConstants.orderIdOf(276810L)));
        assertThat(trade.getMakerUid(), Is.is(TestConstants.uidOf(10332)));
        assertTrue(trade.isMakerOrderCompleted());
        assertThat(trade.getPrice(), Is.is(20100L));
        assertThat(trade.getVolume(), Is.is(8272L));
    }


    @Test
    public void shouldHandleWithTwoTrades() {

        OrderCommand cmd = samplePlaceOrderCommand();

        MatcherTradeEvent firstTrade = MatcherTradeEvent.builder()
                .eventType(MatcherEventType.TRADE)
                .activeOrderCompleted(false)
                .matchedOrderId(TestConstants.orderIdOf(276810L))
                .matchedOrderUid(TestConstants.uidOf(10332))
                .matchedOrderCompleted(true)
                .price(20100L)
                .size(8272L)
                .nextEvent(null)
                .build();

        MatcherTradeEvent secondTrade = MatcherTradeEvent.builder()
                .eventType(MatcherEventType.TRADE)
                .activeOrderCompleted(true)
                .matchedOrderId(TestConstants.orderIdOf(100293L))
                .matchedOrderUid(TestConstants.uidOf(1982))
                .matchedOrderCompleted(false)
                .price(20110L)
                .size(3121L)
                .nextEvent(null)
                .build();

        cmd.matcherEvent = firstTrade;
        firstTrade.nextEvent = secondTrade;

        processor.accept(cmd, 12981721239L);

        verify(handler, times(1)).commandResult(commandResultCaptor.capture());
        verify(handler, never()).rejectEvent(any());
        verify(handler, never()).reduceEvent(any());
        verify(handler, times(1)).tradeEvent(tradeEventCaptor.capture());

        assertThat(commandResultCaptor.getValue().getCommand(),
                Is.is(ApiPlaceOrder.builder()
                        .orderId(TestConstants.orderIdOf(123L))
                        .symbol(3)
                        .price(52200L)
                        .size(3200L)
                        .reservePrice(12800L)
                        .action(OrderAction.BID)
                        .orderType(OrderType.IOC)
                        .uid(TestConstants.uidOf(29851))
                        .userCookie(44188)
                        .build()));

        // validating first event
        IEventsHandler.TradeEvent tradeEvent = tradeEventCaptor.getAllValues().get(0);
        assertThat(tradeEvent.getSymbol(), Is.is(3));
        assertThat(tradeEvent.getTotalVolume(), Is.is(11393L));
        assertThat(tradeEvent.getTakerOrderId(), Is.is(TestConstants.orderIdOf(123L)));
        assertThat(tradeEvent.getTakerUid(), Is.is(TestConstants.uidOf(29851)));
        assertThat(tradeEvent.getTakerAction(), Is.is(OrderAction.BID));
        assertTrue(tradeEvent.isTakeOrderCompleted());

        List<IEventsHandler.Trade> trades = tradeEvent.getTrades();
        assertThat(trades.size(), Is.is(2));

        IEventsHandler.Trade trade = trades.get(0);
        assertThat(trade.getMakerOrderId(), Is.is(TestConstants.orderIdOf(276810L)));
        assertThat(trade.getMakerUid(), Is.is(TestConstants.uidOf(10332)));
        assertTrue(trade.isMakerOrderCompleted());
        assertThat(trade.getPrice(), Is.is(20100L));
        assertThat(trade.getVolume(), Is.is(8272L));

        trade = trades.get(1);
        assertThat(trade.getMakerOrderId(), Is.is(TestConstants.orderIdOf(100293L)));
        assertThat(trade.getMakerUid(), Is.is(TestConstants.uidOf(1982)));
        assertFalse(trade.isMakerOrderCompleted());
        assertThat(trade.getPrice(), Is.is(20110L));
        assertThat(trade.getVolume(), Is.is(3121L));
    }

    @Test
    public void shouldHandleWithTwoTradesAndReject() {

        OrderCommand cmd = samplePlaceOrderCommand();

        MatcherTradeEvent firstTrade = MatcherTradeEvent.builder()
                .eventType(MatcherEventType.TRADE)
                .activeOrderCompleted(false)
                .matchedOrderId(TestConstants.orderIdOf(276810L))
                .matchedOrderUid(TestConstants.uidOf(10332))
                .matchedOrderCompleted(true)
                .price(20100L)
                .size(8272L)
                .nextEvent(null)
                .build();

        MatcherTradeEvent secondTrade = MatcherTradeEvent.builder()
                .eventType(MatcherEventType.TRADE)
                .activeOrderCompleted(true)
                .matchedOrderId(TestConstants.orderIdOf(100293L))
                .matchedOrderUid(TestConstants.uidOf(1982))
                .matchedOrderCompleted(false)
                .price(20110L)
                .size(3121L)
                .nextEvent(null)
                .build();

        MatcherTradeEvent reject = MatcherTradeEvent.builder()
                .eventType(MatcherEventType.REJECT)
                .activeOrderCompleted(true)
                .size(8272L)
                .nextEvent(null)
                .build();

        cmd.matcherEvent = firstTrade;
        firstTrade.nextEvent = secondTrade;
        secondTrade.nextEvent = reject;

        processor.accept(cmd, 12981721239L);

        verify(handler, times(1)).commandResult(commandResultCaptor.capture());
        verify(handler, times(1)).rejectEvent(rejectEventCaptor.capture());
        verify(handler, never()).reduceEvent(any());
        verify(handler, times(1)).tradeEvent(tradeEventCaptor.capture());

        assertThat(commandResultCaptor.getValue().getCommand(),
                Is.is(ApiPlaceOrder.builder()
                        .orderId(TestConstants.orderIdOf(123L))
                        .symbol(3)
                        .price(52200L)
                        .size(3200L)
                        .reservePrice(12800L)
                        .action(OrderAction.BID)
                        .orderType(OrderType.IOC)
                        .uid(TestConstants.uidOf(29851))
                        .userCookie(44188)
                        .build()));

        // validating first event
        IEventsHandler.TradeEvent tradeEvent = tradeEventCaptor.getAllValues().get(0);
        assertThat(tradeEvent.getSymbol(), Is.is(3));
        assertThat(tradeEvent.getTotalVolume(), Is.is(11393L));
        assertThat(tradeEvent.getTakerOrderId(), Is.is(TestConstants.orderIdOf(123L)));
        assertThat(tradeEvent.getTakerUid(), Is.is(TestConstants.uidOf(29851)));
        assertThat(tradeEvent.getTakerAction(), Is.is(OrderAction.BID));
        assertTrue(tradeEvent.isTakeOrderCompleted());

        List<IEventsHandler.Trade> trades = tradeEvent.getTrades();
        assertThat(trades.size(), Is.is(2));

        IEventsHandler.Trade trade = trades.get(0);
        assertThat(trade.getMakerOrderId(), Is.is(TestConstants.orderIdOf(276810L)));
        assertThat(trade.getMakerUid(), Is.is(TestConstants.uidOf(10332)));
        assertTrue(trade.isMakerOrderCompleted());
        assertThat(trade.getPrice(), Is.is(20100L));
        assertThat(trade.getVolume(), Is.is(8272L));

        trade = trades.get(1);
        assertThat(trade.getMakerOrderId(), Is.is(TestConstants.orderIdOf(100293L)));
        assertThat(trade.getMakerUid(), Is.is(TestConstants.uidOf(1982)));
        assertFalse(trade.isMakerOrderCompleted());
        assertThat(trade.getPrice(), Is.is(20110L));
        assertThat(trade.getVolume(), Is.is(3121L));
    }


    @Test
    public void shouldHandlerWithSingleReject() {

        OrderCommand cmd = samplePlaceOrderCommand();

        cmd.matcherEvent = MatcherTradeEvent.builder()
                .eventType(MatcherEventType.REJECT)
                .activeOrderCompleted(true)
                .size(8272L)
                .price(52201L)
                .nextEvent(null)
                .build();

        processor.accept(cmd, 192837L);

        verify(handler, times(1)).commandResult(commandResultCaptor.capture());
        verify(handler, never()).tradeEvent(any());
        verify(handler, never()).reduceEvent(any());
        verify(handler, times(1)).rejectEvent(rejectEventCaptor.capture());

        assertThat(commandResultCaptor.getValue().getCommand(),
                Is.is(ApiPlaceOrder.builder()
                        .orderId(TestConstants.orderIdOf(123L))
                        .symbol(3)
                        .price(52200L)
                        .size(3200L)
                        .reservePrice(12800L)
                        .action(OrderAction.BID)
                        .orderType(OrderType.IOC)
                        .uid(TestConstants.uidOf(29851))
                        .userCookie(44188)
                        .build()));

        IEventsHandler.RejectEvent rejectEvent = rejectEventCaptor.getValue();
        assertThat(rejectEvent.getSymbol(), Is.is(3));
        assertThat(rejectEvent.getOrderId(), Is.is(TestConstants.orderIdOf(123L)));
        assertThat(rejectEvent.getRejectedVolume(), Is.is(8272L));
        assertThat(rejectEvent.getPrice(), Is.is(52201L));
        assertThat(rejectEvent.getUid(), Is.is(TestConstants.uidOf(29851)));
    }


    @Test
    public void shouldHandleExpiredMakers() {

        OrderCommand cmd = samplePlaceOrderCommand();

        cmd.matcherEvent = MatcherTradeEvent.builder()
                .eventType(MatcherEventType.EXPIRE)
                .activeOrderCompleted(false)
                .matchedOrderId(TestConstants.orderIdOf(276810L))
                .matchedOrderUid(TestConstants.uidOf(10332))
                .matchedOrderCompleted(true)
                .price(20100L)
                .size(500L)
                .nextEvent(MatcherTradeEvent.builder()
                        .eventType(MatcherEventType.TRADE)
                        .activeOrderCompleted(false)
                        .matchedOrderId(TestConstants.orderIdOf(276811L))
                        .matchedOrderUid(TestConstants.uidOf(10333))
                        .matchedOrderCompleted(true)
                        .price(20110L)
                        .size(8272L)
                        .nextEvent(null)
                        .build())
                .build();

        processor.accept(cmd, 192837L);

        verify(handler, times(1)).commandResult(commandResultCaptor.capture());
        verify(handler, never()).rejectEvent(any());
        verify(handler, never()).reduceEvent(any());
        verify(handler, times(1)).tradeEvent(tradeEventCaptor.capture());
        verify(handler, times(1)).expireEvent(expireEventCaptor.capture());

        assertEquals(new IEventsHandler.ExpireEvent(3, 500L, 20100L, TestConstants.orderIdOf(276810L),
                TestConstants.uidOf(10332), cmd.timestamp), expireEventCaptor.getValue());

        List<IEventsHandler.Trade> trades = tradeEventCaptor.getValue().getTrades();
        assertThat(trades.size(), Is.is(1));
        assertThat(trades.get(0).getMakerOrderId(), Is.is(TestConstants.orderIdOf(276811L)));
        assertThat(tradeEventCaptor.getValue().getTotalVolume(), Is.is(8272L));
    }

    @Test
    public void shouldHandleMoveOfExpiredOrder() {

        OrderCommand cmd = OrderCommand.builder()
                .command(OrderCommandType.MOVE_ORDER)
                .orderId(TestConstants.orderIdOf(123L))
                .symbol(3)
                .price(20200L)
                .uid(TestConstants.uidOf(29851))
                .timestamp(1578930983745201L)
                .resultCode(CommandResultCode.MATCHING_ORDER_EXPIRED)
                .matcherEvent(MatcherTradeEvent.builder()
                        .eventType(MatcherEventType.REDUCE)
                        .activeOrderCompleted(true)
                        .price(20100L)
                        .size(8272L)
                        .nextEvent(null)
                        .build())
                .build();

        processor.accept(cmd, 192837L);

        verify(handler, times(1)).commandResult(commandResultCaptor.capture());
        verify(handler, never()).reduceEvent(any());
        verify(handler, never()).tradeEvent(any());
        verify(handler, times(1)).expireEvent(expireEventCaptor.capture());

        assertThat(commandResultCaptor.getValue().getResultCode(), Is.is(CommandResultCode.MATCHING_ORDER_EXPIRED));
        assertEquals(new IEventsHandler.ExpireEvent(3, 8272L, 20100L, TestConstants.orderIdOf(123L),
                TestConstants.uidOf(29851), 1578930983745201L), expireEventCaptor.getValue());
    }

    private OrderCommand sampleCancelCommand() {

        return OrderCommand.builder()
                .command(OrderCommandType.CANCEL_ORDER)
                .orderId(TestConstants.orderIdOf(123L))
                .symbol(3)
                .price(12800L)
                .size(3L)
                .reserveBidPrice(12800L)
                .action(OrderAction.BID)
                .orderType(OrderType.GTC)
                .uid(TestConstants.uidOf(29851))
                .timestamp(1578930983745201L)
                .userCookie(44188)
                .resultCode(CommandResultCode.MATCHING_INVALID_ORDER_BOOK_ID)
                .matcherEvent(null)
                .marketData(null)
                .build();
    }


    private OrderCommand sampleReduceCommand() {

        return OrderCommand.builder()
                .command(OrderCommandType.REDUCE_ORDER)
                .orderId(TestConstants.orderIdOf(123L))
                .symbol(3)
                .price(52200L)
                .size(3200L)
                .reserveBidPrice(12800L)
                .action(OrderAction.BID)
                .orderType(OrderType.GTC)
                .uid(TestConstants.uidOf(29851))
                .timestamp(1578930983745201L)
                .userCookie(44188)
                .resultCode(CommandResultCode.SUCCESS)
                .matcherEvent(null)
                .marketData(null)
                .build();
    }

    private OrderCommand samplePlaceOrderCommand() {

        return OrderCommand.builder()
                .command(OrderCommandType.PLACE_ORDER)
                .orderId(TestConstants.orderIdOf(123L))
                .symbol(3)
                .price(52200L)
                .size(3200L)
                .reserveBidPrice(12800L)
                .action(OrderAction.BID)
                .orderType(OrderType.IOC)
                .uid(TestConstants.uidOf(29851))
                .timestamp(1578930983745201L)
                .userCookie(44188)
                .resultCode(CommandResultCode.SUCCESS)
                .matcherEvent(null)
                .marketData(null)
                .build();
    }

    private void verifyOriginalFields(OrderCommand source, OrderCommand result) {

        assertThat(source.command, Is.is(result.command));
        assertThat(source.getOrderId(), Is.is(result.getOrderId()));
        assertThat(source.symbol, Is.is(result.symbol));
        assertThat(source.price, Is.is(result.price));
        assertThat(source.size, Is.is(result.size));
        assertThat(source.reserveBidPrice, Is.is(result.reserveBidPrice));
        assertThat(source.action, Is.is(result.action));
        assertThat(source.orderType, Is.is(result.orderType));
        assertThat(source.getUid(), Is.is(result.getUid()));
        assertThat(source.timestamp, Is.is(result.timestamp));
        assertThat(source.userCookie, Is.is(result.userCookie));
        assertThat(source.resultCode, Is.is(result.resultCode));
    }

}