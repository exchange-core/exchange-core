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
import exchange.core2.core.common.CoreSymbolSpecification;
import exchange.core2.core.common.L2MarketData;
import exchange.core2.core.common.L2MarketDataDelta;
import exchange.core2.core.common.MatcherEventType;
import exchange.core2.core.common.MatcherTradeEvent;
import exchange.core2.core.common.OrderAction;
import exchange.core2.core.common.OrderType;
import exchange.core2.core.common.cmd.CommandResultCode;
import exchange.core2.core.common.cmd.OrderCommand;
import exchange.core2.core.common.config.LoggingConfiguration;
import exchange.core2.core.common.config.OrdersProcessingConfiguration;
import exchange.core2.core.common.config.OrdersProcessingConfiguration.SelfTradeProtectionMode;
import exchange.core2.tests.util.L2BookReconstruction;
import exchange.core2.tests.util.TestConstants;
import org.junit.jupiter.api.Test;

import java.math.BigInteger;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Runs the same random commands through the Naive and the Direct book and expects the same result codes,
 * events and L2 after every command. Takers are IOC, FOK, FOK_BUDGET and IOC_BUDGET, three users share the book,
 * so self-trade protection is hit often. FOK orders are also checked against the L2 snapshot, IOC_BUDGET orders
 * against their average price limit (within it, and the largest fill that is).
 */
public class OrderBookNaiveDirectEquivalenceTest {

    private static final CoreSymbolSpecification SPEC = TestConstants.SYMBOLSPECFEE_XBT_LTC;

    private static final int SEEDS = 200;
    private static final int COMMANDS = 400;

    @Test
    public void sameResultsWithoutSelfTradeProtection() {
        run(SelfTradeProtectionMode.IGNORE);
    }

    @Test
    public void sameResultsWithSelfTradeProtection() {
        run(SelfTradeProtectionMode.CANCEL_NEWEST);
    }

    @Test
    public void reconstructsExpiryAndKeepsLevelsWhoseVolumeWrapsToZero() {
        final IOrderBook[] books = {
                new OrderBookNaiveImpl(SPEC, LoggingConfiguration.DEFAULT),
                new OrderBookDirectImpl(SPEC, ObjectsPool.createDefaultTestPool(),
                        OrderBookEventsHelper.NON_POOLED_EVENTS_HELPER, LoggingConfiguration.DEFAULT)
        };
        final UUID maker = TestConstants.uidOf(1);
        final UUID taker = TestConstants.uidOf(2);
        final UUID expireByMatch = TestConstants.orderIdOf(1);
        final UUID expireByMove = TestConstants.orderIdOf(2);
        final OrderCommand first = OrderCommand.newOrder(OrderType.GTC, expireByMatch, maker, 100, 0, 1, OrderAction.ASK);
        first.expireAt = 20;
        final OrderCommand second = OrderCommand.newOrder(OrderType.GTC, expireByMove, maker, 101, 0, 1, OrderAction.ASK);
        second.expireAt = 20;
        final OrderCommand ioc = OrderCommand.newOrder(OrderType.IOC, TestConstants.orderIdOf(3), taker, 100, 100, 1, OrderAction.BID);
        final OrderCommand move = OrderCommand.update(expireByMove, maker, 101);
        final OrderCommand[] commands = {
                first, second, ioc, move,
                OrderCommand.newOrder(OrderType.GTC, TestConstants.orderIdOf(4), maker, 102, 0, Long.MAX_VALUE, OrderAction.ASK),
                OrderCommand.newOrder(OrderType.GTC, TestConstants.orderIdOf(5), maker, 102, 0, Long.MAX_VALUE, OrderAction.ASK),
                OrderCommand.newOrder(OrderType.GTC, TestConstants.orderIdOf(6), maker, 102, 0, 2, OrderAction.ASK)
        };
        for (IOrderBook book : books) {
            final L2BookReconstruction reconstruction = new L2BookReconstruction();
            final L2MarketDataDelta delta = new L2MarketDataDelta(new L2MarketDataDelta.OverflowPool());
            for (int i = 0; i < commands.length; i++) {
                final OrderCommand cmd = commands[i].copy();
                cmd.timestamp = i < 2 ? 10 : 30;
                cmd.marketDataDelta = delta;
                final CommandResultCode result = IOrderBook.processCommand(book, cmd);
                assertEquals(i == 3 ? CommandResultCode.MATCHING_ORDER_EXPIRED : CommandResultCode.SUCCESS, result);
                reconstruction.applyAndCheck(delta, book.getL2MarketDataSnapshot(), cmd.toString());
                delta.resetRows();
            }
            reconstruction.assertMatches(new L2MarketData(new long[]{102L}, new long[]{0L}, new long[]{3L},
                    new long[0], new long[0], new long[0]), "Zero volume with three orders is still a live level");
        }
    }

    private static void run(final SelfTradeProtectionMode stp) {
        final OrdersProcessingConfiguration cfg = OrdersProcessingConfiguration.builder().selfTradeProtectionMode(stp).build();
        final Counters counters = new Counters();

        for (int seed = 1; seed <= SEEDS; seed++) {
            final Random rnd = new Random(seed);
            final IOrderBook naive = new OrderBookNaiveImpl(SPEC, LoggingConfiguration.DEFAULT, cfg);
            final IOrderBook direct = new OrderBookDirectImpl(SPEC, ObjectsPool.createDefaultTestPool(),
                    OrderBookEventsHelper.NON_POOLED_EVENTS_HELPER, LoggingConfiguration.DEFAULT, cfg);
            final L2BookReconstruction naiveReconstruction = new L2BookReconstruction();
            final L2BookReconstruction directReconstruction = new L2BookReconstruction();
            final L2MarketDataDelta.OverflowPool pool = new L2MarketDataDelta.OverflowPool();
            final L2MarketDataDelta naiveDelta = new L2MarketDataDelta(pool);
            final L2MarketDataDelta directDelta = new L2MarketDataDelta(pool);
            final List<UUID[]> placed = new ArrayList<>(); // {orderId, uid}
            long nextId = 1;

            for (int step = 0; step < COMMANDS; step++) {
                final UUID uid = TestConstants.uidOf(1 + rnd.nextInt(3));
                final OrderAction action = rnd.nextBoolean() ? OrderAction.BID : OrderAction.ASK;
                final int kind = rnd.nextInt(26);
                final OrderCommand cmd;
                if (kind < 10) {
                    // resting orders around 1000, sometimes crossing the spread
                    final long price = action == OrderAction.BID ? 990 + rnd.nextInt(15) : 996 + rnd.nextInt(15);
                    final UUID orderId = TestConstants.orderIdOf(nextId++);
                    cmd = OrderCommand.newOrder(OrderType.GTC, orderId, uid, price,
                            action == OrderAction.BID ? price + 50 : 0, 1 + rnd.nextInt(20), action);
                    placed.add(new UUID[]{orderId, uid});
                } else if (kind < 12 && !placed.isEmpty()) {
                    final UUID[] order = placed.get(rnd.nextInt(placed.size()));
                    cmd = OrderCommand.cancel(order[0], order[1]);
                } else if (kind < 14) {
                    final long price = 985 + rnd.nextInt(30);
                    cmd = OrderCommand.newOrder(OrderType.IOC, TestConstants.orderIdOf(nextId++), uid, price,
                            action == OrderAction.BID ? price + 7 : 0, 1 + rnd.nextInt(40), action);
                } else if (kind < 18) {
                    final long price = 980 + rnd.nextInt(40);
                    cmd = OrderCommand.newOrder(OrderType.FOK, TestConstants.orderIdOf(nextId++), uid, price,
                            action == OrderAction.BID ? price + 7 : 0, rnd.nextInt(60) - 2, action);
                } else if (kind < 20) {
                    final long size = 1 + rnd.nextInt(40);
                    final long budget = size * (985 + rnd.nextInt(30));
                    cmd = OrderCommand.newOrder(OrderType.FOK_BUDGET, TestConstants.orderIdOf(nextId++), uid, budget,
                            action == OrderAction.BID ? budget : 0, size, action);
                } else if (kind >= 22 && !placed.isEmpty()) {
                    final UUID[] order = placed.get(rnd.nextInt(placed.size()));
                    cmd = kind < 24
                            ? OrderCommand.update(order[0], order[1], 985 + rnd.nextInt(35))
                            : OrderCommand.reduce(order[0], order[1], 1 + rnd.nextInt(20));
                } else {
                    final long size = 1 + rnd.nextInt(40);
                    final long budget = size * 985 + rnd.nextInt((int) size * 30);
                    cmd = OrderCommand.newOrder(OrderType.IOC_BUDGET, TestConstants.orderIdOf(nextId++), uid, budget,
                            action == OrderAction.BID ? budget : 0, size, action);
                }

                cmd.timestamp = step + 1L;
                final String context = "stp=" + stp + " seed=" + seed + " step=" + step + " " + cmd;
                final L2MarketData before = naive.getL2MarketDataSnapshot(Integer.MAX_VALUE);
                final OrderCommand naiveCmd = cmd.copy();
                final OrderCommand directCmd = cmd.copy();
                naiveCmd.marketDataDelta = naiveDelta;
                directCmd.marketDataDelta = directDelta;

                assertEquals(IOrderBook.processCommand(naive, naiveCmd), IOrderBook.processCommand(direct, directCmd), context);
                assertEquals(describe(naiveCmd), describe(directCmd), context);
                final L2MarketData after = naive.getL2MarketDataSnapshot(Integer.MAX_VALUE);
                assertEquals(after, direct.getL2MarketDataSnapshot(Integer.MAX_VALUE), context);
                naiveReconstruction.applyAndCheck(naiveDelta, after, context);
                directReconstruction.applyAndCheck(directDelta, after, context);
                naiveDelta.resetRows();
                directDelta.resetRows();
                naive.validateInternalState();
                direct.validateInternalState();

                if (cmd.orderType == OrderType.FOK || cmd.orderType == OrderType.FOK_BUDGET) {
                    checkAllOrNothing(cmd, naiveCmd.extractEvents(), before, after, stp, counters, context);
                } else if (cmd.orderType == OrderType.IOC_BUDGET) {
                    checkAverageLimit(cmd, naiveCmd.extractEvents(), before, after, stp, counters, context);
                }
            }
        }

        // the random flow must reach both outcomes, and fills across several price levels
        assertTrue(counters.filled > 1000 && counters.rejected > 1000 && counters.multiLevel > 100, counters.toString());
        // IOC_BUDGET must reach all three outcomes: filled completely, filled partly, nothing filled
        assertTrue(counters.budgetFull > 100 && counters.budgetPartial > 100 && counters.budgetNone > 100, counters.toString());
        if (stp == SelfTradeProtectionMode.IGNORE) {
            // and the largest-fill check must run often: rejected lots with lots left in the book
            assertTrue(counters.budgetNextLotChecked > 100, counters.toString());
        }
    }

    /**
     * IOC_BUDGET: the filled lots keep the average within price / size, one reject for the rest at the head of the chain,
     * no trade reports the taker as completed when a reject follows, and a reject of the whole size leaves the book unchanged.
     * Without self-trade protection the fill is also the largest one: the next lot in the book would break the average.
     */
    private static void checkAverageLimit(final OrderCommand cmd,
                                          final List<MatcherTradeEvent> events,
                                          final L2MarketData before,
                                          final L2MarketData after,
                                          final SelfTradeProtectionMode stp,
                                          final Counters counters,
                                          final String context) {
        final boolean buy = cmd.action == OrderAction.BID;
        long filled = 0;
        long total = 0;
        long rejected = 0;
        for (int i = 0; i < events.size(); i++) {
            final MatcherTradeEvent event = events.get(i);
            if (event.eventType == MatcherEventType.REJECT) {
                assertEquals(0, i, context + ": the reject is not at the head of the chain");
                rejected = event.size;
            } else {
                assertEquals(MatcherEventType.TRADE, event.eventType, context);
                filled += event.size;
                total += event.size * event.price;
            }
        }
        assertEquals(cmd.size, filled + rejected, context + ": trades and reject do not add up to the size");
        assertTrue(withinAverage(buy, cmd.price, cmd.size, total, filled),
                context + ": average past the limit, filled=" + filled + " total=" + total);

        // with self-trade protection the walk may stop at an own order, which L2 does not show
        final int levelsLeft = buy ? after.askSize : after.bidSize;
        if (stp == SelfTradeProtectionMode.IGNORE && rejected > 0 && levelsLeft > 0) {
            // later lots cost the same or worse, so if this one breaks the average, every larger fill does too
            final long nextPrice = buy ? after.askPrices[0] : after.bidPrices[0];
            assertTrue(!withinAverage(buy, cmd.price, cmd.size, total + nextPrice, filled + 1),
                    context + ": one more lot @ " + nextPrice + " still fits, filled=" + filled + " total=" + total);
            counters.budgetNextLotChecked++;
        }

        if (rejected > 0) {
            assertTrue(events.stream().skip(1).noneMatch(e -> e.activeOrderCompleted), context + ": a trade completes the taker before the reject");
        }
        if (filled == 0) {
            counters.budgetNone++;
            assertEquals(before, after, context + ": a rejected order changed the book");
        } else if (rejected > 0) {
            counters.budgetPartial++;
        } else {
            counters.budgetFull++;
        }
    }

    /**
     * total * size <= price * filled for a BID, >= for an ASK, in BigInteger: independent of the book's own
     * 128-bit comparison.
     */
    private static boolean withinAverage(boolean buy, long price, long size, long total, long filled) {
        final int cmp = BigInteger.valueOf(total).multiply(BigInteger.valueOf(size))
                .compareTo(BigInteger.valueOf(price).multiply(BigInteger.valueOf(filled)));
        return buy ? cmp <= 0 : cmp >= 0;
    }

    private static void checkAllOrNothing(final OrderCommand cmd,
                                          final List<MatcherTradeEvent> events,
                                          final L2MarketData before,
                                          final L2MarketData after,
                                          final SelfTradeProtectionMode stp,
                                          final Counters counters,
                                          final String context) {
        final boolean buy = cmd.action == OrderAction.BID;
        final boolean rejected = events.size() == 1 && events.getFirst().eventType == MatcherEventType.REJECT;
        if (rejected) {
            counters.rejected++;
            assertEquals(cmd.size, events.getFirst().size, context);
            assertEquals(before, after, context + ": a rejected order changed the book");
        } else {
            counters.filled++;
            long filled = 0;
            for (MatcherTradeEvent event : events) {
                assertEquals(MatcherEventType.TRADE, event.eventType, context);
                if (cmd.orderType == OrderType.FOK) {
                    assertTrue(buy ? event.price <= cmd.price : event.price >= cmd.price, context);
                }
                filled += event.size;
            }
            if (events.getFirst().price != events.getLast().price) {
                counters.multiLevel++;
            }
            assertEquals(cmd.size, filled, context + ": partial fill");
        }

        if (cmd.orderType == OrderType.FOK && stp == SelfTradeProtectionMode.IGNORE) {
            // without self-trade protection a FOK fills exactly when the volume at or better than the limit covers it
            long withinLimit = 0;
            final int levels = buy ? before.askSize : before.bidSize;
            for (int i = 0; i < levels; i++) {
                final long price = buy ? before.askPrices[i] : before.bidPrices[i];
                if (buy ? price <= cmd.price : price >= cmd.price) {
                    withinLimit += buy ? before.askVolumes[i] : before.bidVolumes[i];
                }
            }
            assertEquals(cmd.size > 0 && withinLimit >= cmd.size, !rejected, context + " withinLimit=" + withinLimit);
        }
    }

    private static List<String> describe(final OrderCommand cmd) {
        final List<String> events = new ArrayList<>();
        for (MatcherTradeEvent e : cmd.extractEvents()) {
            events.add(e.eventType + " size=" + e.size + " price=" + e.price
                    + " matched=" + e.matchedOrderIdHi + "/" + e.matchedOrderIdLo
                    + " makerUid=" + e.matchedOrderUidHi + "/" + e.matchedOrderUidLo
                    + " makerDone=" + e.matchedOrderCompleted + " takerDone=" + e.activeOrderCompleted
                    + " hold=" + e.bidderHoldPrice);
        }
        return events;
    }

    private static final class Counters {
        long filled;
        long rejected;
        long multiLevel;
        long budgetFull;
        long budgetPartial;
        long budgetNone;
        long budgetNextLotChecked;

        @Override
        public String toString() {
            return "filled=" + filled + " rejected=" + rejected + " multiLevel=" + multiLevel
                    + " budgetFull=" + budgetFull + " budgetPartial=" + budgetPartial + " budgetNone=" + budgetNone
                    + " budgetNextLotChecked=" + budgetNextLotChecked;
        }
    }
}
