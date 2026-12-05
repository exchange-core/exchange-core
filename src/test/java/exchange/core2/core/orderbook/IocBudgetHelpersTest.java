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
package exchange.core2.core.orderbook;

import exchange.core2.collections.objpool.ObjectsPool;
import exchange.core2.core.common.MatcherEventType;
import exchange.core2.core.common.MatcherTradeEvent;
import exchange.core2.core.common.OrderAction;
import exchange.core2.core.common.cmd.OrderCommand;
import exchange.core2.core.common.config.LoggingConfiguration;
import exchange.core2.core.common.config.OrdersProcessingConfiguration;
import exchange.core2.tests.util.TestConstants;
import org.junit.jupiter.api.Test;

import java.util.List;

import static exchange.core2.core.common.OrderAction.ASK;
import static exchange.core2.core.common.OrderAction.BID;
import static exchange.core2.core.common.OrderType.GTC;
import static exchange.core2.core.common.OrderType.IOC_BUDGET;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.is;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The pieces of IOC_BUDGET on their own: {@link IOrderBook#lotsThatFit}, the walk at sizes past a long
 * on both books, and {@link OrderBookEventsHelper#markLastTradeTakerNotCompleted}.
 */
class IocBudgetHelpersTest {

    // ---------------------- lotsThatFit ---------------------------

    @Test
    void everyLotFitsWhenTheMakerPriceIsWithinTheLimit() {
        // BID 10 for 100 (average 10): a maker at 10 or below never raises the average above it, all of cap fits
        assertThat(IOrderBook.lotsThatFit(true, 100, 10, 0, 0, 10, 10), is(10L));
        assertThat(IOrderBook.lotsThatFit(true, 100, 10, 0, 0, 9, 7), is(7L));
        // ASK 10 for 400 (average 40): a maker at 40 or above never lowers the average below it
        assertThat(IOrderBook.lotsThatFit(false, 400, 10, 0, 0, 40, 10), is(10L));
        assertThat(IOrderBook.lotsThatFit(false, 400, 10, 0, 0, 41, 7), is(7L));
    }

    @Test
    void lotsThatFitPastTheLimitAreRoomDividedByCostPerLot() {
        // issue #183: BID 10 for 100, after 2 @ 10 the average is used up, nothing @ 40 fits
        assertThat(IOrderBook.lotsThatFit(true, 100, 10, 20, 2, 40, 8), is(0L));
        // BID 3 for 100 (average 33.33): after 2 @ 33 one more @ 34 fits (300 <= 300)
        assertThat(IOrderBook.lotsThatFit(true, 100, 3, 66, 2, 34, 1), is(1L));
        // BID 1000 for 11,530,000: after 600 @ 11,500, 18,000,000 / 70,000 = 257.14 -> 257 @ 11,600
        assertThat(IOrderBook.lotsThatFit(true, 11_530_000, 1000, 6_900_000, 600, 11_600, 400), is(257L));

        // ASK mirror of the issue: ASK 10 for 400, after 2 @ 40 nothing @ 10 fits
        assertThat(IOrderBook.lotsThatFit(false, 400, 10, 80, 2, 10, 8), is(0L));
        // ASK 80 for 6,527,370: after 40 @ 81,593, 2,800 / 170 = 16.47 -> 16 @ 81,590
        assertThat(IOrderBook.lotsThatFit(false, 6_527_370, 80, 3_263_720, 40, 81_590, 40), is(16L));
    }

    @Test
    void makerPriceTimesSizePastALongIsComparedExactly() {
        // p * size = 3 * (Long.MAX_VALUE / 2) does not fit a long: far above the limit of 100 / size per lot,
        // so every lot fits for a sell and none for a buy
        assertThat(IOrderBook.lotsThatFit(false, 100, Long.MAX_VALUE / 2, 0, 0, 3, 5), is(5L));
        assertThat(IOrderBook.lotsThatFit(true, 100, Long.MAX_VALUE / 2, 0, 0, 3, 5), is(0L));
    }

    @Test
    void productsPastALongAreComparedExactly() {
        // BID 1e10 lots for 1e11 (average 10), after 5e9 @ 9: price * filled = 5e20, past even 2^64 (1.8e19).
        // 5e9 more @ 11 bring the total to exactly 1e11, the average to exactly 10: they all fit
        assertThat(IOrderBook.lotsThatFit(true, 100_000_000_000L, 10_000_000_000L, 45_000_000_000L, 5_000_000_000L, 11,
                5_000_000_000L), is(5_000_000_000L));
        // with a budget one lower the last of them breaks the average
        assertThat(IOrderBook.lotsThatFit(true, 99_999_999_999L, 10_000_000_000L, 45_000_000_000L, 5_000_000_000L, 11,
                5_000_000_000L), is(4_999_999_999L));
    }

    // ---------------------- the walk on both books ---------------------------

    @Test
    void walkPastALongFillsTheExactLots() {
        for (IOrderBook book : bothBooks()) {
            place(book, ASK, 9, 5_000_000_000L);
            place(book, ASK, 11, 5_000_000_000L);

            // as in productsPastALongAreComparedExactly: a budget one below 1e11 fills all but the last lot
            final OrderCommand cmd = OrderCommand.newOrder(IOC_BUDGET, TestConstants.orderIdOf(100L), TestConstants.uidOf(2),
                    99_999_999_999L, 99_999_999_999L, 10_000_000_000L, BID);
            assertFilledAndRejected(book, cmd, 9_999_999_999L);
        }
    }

    @Test
    void sellTotalOverflowFillsOnlyTheLotsBeforeIt() {
        // three bids of 1 lot at Long.MAX_VALUE / 2: the third one makes the proceeds overflow a long
        final long hugePrice = Long.MAX_VALUE / 2;
        for (IOrderBook book : bothBooks()) {
            for (int i = 0; i < 3; i++) {
                place(book, BID, hugePrice, 1);
            }

            final OrderCommand cmd = OrderCommand.newOrder(IOC_BUDGET, TestConstants.orderIdOf(100L), TestConstants.uidOf(2),
                    3, 3, 3, ASK);
            assertFilledAndRejected(book, cmd, 2);
        }
    }

    // ---------------------- markLastTradeTakerNotCompleted ---------------------------

    @Test
    void marksOnlyTheLastTradeAsNotCompletingTheTaker() {
        final MatcherTradeEvent first = trade(false);
        final MatcherTradeEvent last = trade(true);
        first.nextEvent = last;
        final OrderCommand cmd = new OrderCommand();
        cmd.matcherEvent = first;

        OrderBookEventsHelper.markLastTradeTakerNotCompleted(cmd);

        assertFalse(first.activeOrderCompleted);
        assertFalse(last.activeOrderCompleted);
        assertThat(cmd.matcherEvent, is(first));
    }

    @Test
    void markingAnEmptyChainDoesNothing() {
        final OrderCommand cmd = new OrderCommand();

        OrderBookEventsHelper.markLastTradeTakerNotCompleted(cmd);

        assertThat(cmd.matcherEvent == null, is(true));
    }

    // ---------------------- helpers ---------------------------

    private long nextOrderId = 1;

    private static List<IOrderBook> bothBooks() {
        final OrdersProcessingConfiguration cfg = OrdersProcessingConfiguration.DEFAULT;
        return List.of(
                new OrderBookNaiveImpl(TestConstants.SYMBOLSPECFEE_XBT_LTC, ObjectsPool.createDefaultTestPool(),
                        OrderBookEventsHelper.NON_POOLED_EVENTS_HELPER, LoggingConfiguration.DEFAULT, cfg),
                new OrderBookDirectImpl(TestConstants.SYMBOLSPECFEE_XBT_LTC, ObjectsPool.createDefaultTestPool(),
                        OrderBookEventsHelper.NON_POOLED_EVENTS_HELPER, LoggingConfiguration.DEFAULT, cfg));
    }

    private void place(IOrderBook book, OrderAction action, long price, long size) {
        book.newOrder(OrderCommand.newOrder(GTC, TestConstants.orderIdOf(nextOrderId++), TestConstants.uidOf(1),
                price, action == BID ? price : 0, size, action));
    }

    // checks IOrderBook.fillableBudgetLots, then the order through newOrder (the Direct book uses its own walk)
    private static void assertFilledAndRejected(IOrderBook book, OrderCommand cmd, long expectedFilled) {
        final String name = book.getClass().getSimpleName();
        assertThat(name + " fillableBudgetLots",
                IOrderBook.fillableBudgetLots(book, cmd, OrdersProcessingConfiguration.SelfTradeProtectionMode.IGNORE),
                is(expectedFilled));

        book.newOrder(cmd);
        final List<MatcherTradeEvent> events = cmd.extractEvents();
        assertThat(name + " reject first", events.getFirst().eventType, is(MatcherEventType.REJECT));
        assertThat(name + " rejected", events.getFirst().size, is(cmd.size - expectedFilled));
        assertThat(name + " traded", events.stream().skip(1).mapToLong(e -> e.size).sum(), is(expectedFilled));
        assertTrue(events.stream().skip(1).allMatch(e -> e.eventType == MatcherEventType.TRADE && !e.activeOrderCompleted));
    }

    private static MatcherTradeEvent trade(boolean takerCompleted) {
        final MatcherTradeEvent event = new MatcherTradeEvent();
        event.eventType = MatcherEventType.TRADE;
        event.activeOrderCompleted = takerCompleted;
        return event;
    }
}
