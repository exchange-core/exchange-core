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

import exchange.core2.core.common.L2MarketData;
import exchange.core2.core.common.MatcherEventType;
import exchange.core2.core.common.MatcherTradeEvent;
import exchange.core2.core.common.Order;
import exchange.core2.core.common.OrderType;
import exchange.core2.core.common.cmd.CommandResultCode;
import exchange.core2.core.common.cmd.OrderCommand;
import exchange.core2.core.common.cmd.OrderCommandType;
import exchange.core2.core.common.config.LoggingConfiguration;
import exchange.core2.tests.util.TestOrdersGenerator;
import org.junit.jupiter.api.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.stream.Stream;

import static exchange.core2.core.common.OrderAction.ASK;
import static exchange.core2.core.common.OrderAction.BID;
import static exchange.core2.core.common.OrderType.GTC;
import static exchange.core2.core.common.cmd.CommandResultCode.SUCCESS;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.notNullValue;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import exchange.core2.tests.util.TestConstants;

public abstract class OrderBookDirectImplTest extends OrderBookBaseTest {

    private static final Logger log = LoggerFactory.getLogger(OrderBookDirectImplTest.class);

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
    public void multipleCommandsCompareTest() {
        final List<OrderCommand> commands = generateCompareCommands();
        // the generator keeps its own model of the book, so every command must succeed
        compareWithNaiveOrderBook(commands, true);
    }

    /**
     * The same flow with part of the orders turned into FOK and GTT orders. Orders expire while the flow goes on, so
     * later commands for them fail; both order books must fail them the same way.
     */
    @Test
    public void multipleCommandsWithFokAndGttCompareTest() {
        final List<OrderCommand> commands = generateCompareCommands();
        final Random rand = new Random(20261206L);
        final long stepNs = 1_000L;
        int fok = 0;
        int gtt = 0;
        long timestamp = 1_000_000_000L;
        for (OrderCommand cmd : commands) {
            timestamp += stepNs;
            cmd.timestamp = timestamp;
            if (cmd.command != OrderCommandType.PLACE_ORDER) {
                continue;
            }
            if (cmd.orderType == GTC) {
                final int r = rand.nextInt(8);
                if (r == 0) {
                    cmd.orderType = OrderType.FOK;
                    fok++;
                } else if (r <= 2) {
                    // expires within 2000 commands, many while still in the book
                    cmd.expireAt = timestamp + (1 + rand.nextInt(2000)) * stepNs;
                    gtt++;
                }
            } else if (cmd.orderType == OrderType.IOC && rand.nextInt(8) == 0) {
                cmd.orderType = OrderType.FOK;
                fok++;
            }
        }
        log.debug("FOK: {} GTT: {} of {} commands", fok, gtt, commands.size());

        final int[] outcomes = compareWithNaiveOrderBook(commands, false);
        log.debug("expired makers: {} rejected orders: {} failed commands: {}",
                outcomes[OUTCOME_EXPIRE], outcomes[OUTCOME_REJECT], outcomes[OUTCOME_FAILED]);
        // make sure the flow reaches the new paths
        assertTrue(outcomes[OUTCOME_EXPIRE] > 100, "expired makers: " + outcomes[OUTCOME_EXPIRE]);
        assertTrue(outcomes[OUTCOME_REJECT] > 100, "rejected orders: " + outcomes[OUTCOME_REJECT]);
        assertTrue(outcomes[OUTCOME_FAILED] > 100, "failed commands: " + outcomes[OUTCOME_FAILED]);
    }

    private static final int OUTCOME_EXPIRE = 0;
    private static final int OUTCOME_REJECT = 1;
    private static final int OUTCOME_FAILED = 2;

    private static List<OrderCommand> generateCompareCommands() {
        final int tranNum = 100_000;
        final int targetOrderBookOrders = 500;
        final int numUsers = 100;

        final TestOrdersGenerator.GenResult genResult = TestOrdersGenerator.generateCommands(
                tranNum,
                targetOrderBookOrders,
                numUsers,
                TestOrdersGenerator.UID_PLAIN_MAPPER,
                0,
                true,
                false,
                TestOrdersGenerator.createAsyncProgressLogger(tranNum),
                1825793762);

        final List<OrderCommand> commands = new ArrayList<>(genResult.size());
        for (OrderCommand cmd : genResult.getCommands()) {
            cmd.setOrderId(TestConstants.orderIdOf(TestConstants.orderSeqOf(cmd.orderIdLo) + 100));
            commands.add(cmd);
        }
        return commands;
    }

    /**
     * Runs every command on a copy for each book and compares result codes, matcher events (including their type and
     * order) and settlement fields after each command, the state hash and the full L2 snapshot after every 100 commands.
     *
     * @return counts of expired makers, rejected orders and failed commands
     */
    private int[] compareWithNaiveOrderBook(final List<OrderCommand> commands, final boolean allSucceed) {

        final IOrderBook orderBook = createNewOrderBook();
        final IOrderBook orderBookRef = new OrderBookNaiveImpl(getCoreSymbolSpec(), LoggingConfiguration.DEFAULT);

        assertEquals(orderBook.stateHash(), orderBookRef.stateHash());

        final int[] outcomes = new int[3];
        long nextUpdateTime = 0;
        long i = 0;
        for (OrderCommand cmd : commands) {
            i++;
            final OrderCommand cmdTested = cmd.copy();
            final OrderCommand cmdRef = cmd.copy();

            cmdTested.resultCode = CommandResultCode.VALID_FOR_MATCHING_ENGINE;
            final CommandResultCode result = IOrderBook.processCommand(orderBook, cmdTested);

            cmdRef.resultCode = CommandResultCode.VALID_FOR_MATCHING_ENGINE;
            final CommandResultCode resultRef = IOrderBook.processCommand(orderBookRef, cmdRef);

            final long n = i;
            assertEquals(resultRef, result, () -> "result code of command " + n + ": " + cmd);
            if (allSucceed) {
                assertThat(resultRef, is(SUCCESS));
            }
            if (resultRef != SUCCESS) {
                outcomes[OUTCOME_FAILED]++;
            }

            final List<MatcherTradeEvent> events = MatcherTradeEvent.asList(cmdTested.matcherEvent);
            final List<MatcherTradeEvent> eventsRef = MatcherTradeEvent.asList(cmdRef.matcherEvent);
            assertEquals(eventsRef.stream().map(ev -> ev.eventType).toList(), events.stream().map(ev -> ev.eventType).toList(),
                    () -> "event types of command " + n + ": " + cmd);
            assertEquals(eventsRef, events, () -> "events of command " + n + ": " + cmd);
            for (MatcherTradeEvent ev : eventsRef) {
                if (ev.eventType == MatcherEventType.EXPIRE) {
                    outcomes[OUTCOME_EXPIRE]++;
                } else if (ev.eventType == MatcherEventType.REJECT) {
                    outcomes[OUTCOME_REJECT]++;
                }
            }

            // R2 settles moves, cancels and reductions with the fields of the resting order
            assertEquals(cmdRef.action, cmdTested.action, () -> "action of command " + n);
            assertEquals(cmdRef.reserveBidPrice, cmdTested.reserveBidPrice, () -> "reserveBidPrice of command " + n);
            assertEquals(cmdRef.orderTakerFee, cmdTested.orderTakerFee, () -> "orderTakerFee of command " + n);
            assertEquals(cmdRef.orderMakerFee, cmdTested.orderMakerFee, () -> "orderMakerFee of command " + n);

            if (i % 100 == 0) {
                assertEquals(orderBookRef.stateHash(), orderBook.stateHash(), () -> "state hash after command " + n);
                assertEquals(orderBookRef.getL2MarketDataSnapshot(Integer.MAX_VALUE), orderBook.getL2MarketDataSnapshot(Integer.MAX_VALUE),
                        () -> "L2 after command " + n);
            }

            if (System.currentTimeMillis() > nextUpdateTime) {
                log.debug("{}% done ({})", (i * 10000 / (float) commands.size()) / 100f, i);
                nextUpdateTime = System.currentTimeMillis() + 3000;
            }
        }

        assertEquals(orderBookRef.stateHash(), orderBook.stateHash());
        assertEquals(orderBookRef.getL2MarketDataSnapshot(Integer.MAX_VALUE), orderBook.getL2MarketDataSnapshot(Integer.MAX_VALUE));
        return outcomes;

    }

    @Test
    public void sequentialAsksTest() {

//        int hotPricesRange = 1024;
//        orderBook = new OrderBookFastImpl(hotPricesRange);
        //orderBook = new OrderBookNaiveImpl();

        // empty order book
        clearOrderBook();
        orderBook.validateInternalState();

        // ask prices start from here, overlap with far ask area
        final long topPrice = INITIAL_PRICE + 1000;
        // ask prices stop from here, overlap with far bid area
        final long bottomPrice = INITIAL_PRICE - 1000;

        int orderId = 100;

        // collecting expected limit order volumes for each price
        Map<Long, Long> results = new HashMap<>();

        // placing limit bid orders
        for (long price = bottomPrice; price < INITIAL_PRICE; price++) {
            OrderCommand cmd = OrderCommand.newOrder(GTC, TestConstants.orderIdOf(orderId++), UID_1, price, price * 10, 1, BID);
//            log.debug("BID {}", price);
            processAndValidate(cmd, SUCCESS);
            results.put(price, -1L);
        }


        for (long price = topPrice; price >= bottomPrice; price--) {
            long size = price * price;
            OrderCommand cmd = OrderCommand.newOrder(GTC, TestConstants.orderIdOf(orderId++), UID_2, price, 0, size, ASK);
//            log.debug("ASK {}", price);
            processAndValidate(cmd, SUCCESS);
            results.compute(price, (p, v) -> v == null ? size : v + size);

            //L2MarketData snapshot = orderBook.getL2MarketDataSnapshot(100000);
            //log.debug("A:{} B:{}", snapshot.askSize, snapshot.bidSize);
        }

        // collecting full order book
        L2MarketData snapshot = orderBook.getL2MarketDataSnapshot(Integer.MAX_VALUE);

        // check the number of records, should match to expected results
        assertThat(snapshot.askSize, is(results.size()));

        // verify expected size for each price
        for (int i = 0; i < snapshot.askSize; i++) {
            long price = snapshot.askPrices[i];
            Long expectedSize = results.get(price);
            assertThat(expectedSize, notNullValue());
//            if (snapshot.askVolumes[i] != expectedSize) {
//                log.error("volume mismatch for price {} : diff={}", price, snapshot.askVolumes[i] - expectedSize);
//            }
            assertThat("volume mismatch for price " + price, snapshot.askVolumes[i], is(expectedSize));
        }

        // obviously no bid records expected
        assertThat(snapshot.bidSize, is(0));
    }


    @Test
    public void sequentialBidsTest() {

        // empty order book
        clearOrderBook();
        orderBook.validateInternalState();

        // bid prices starts from here, overlap with far bid area
        final long bottomPrice = INITIAL_PRICE - 1000;
        // bid prices stop here, overlap with far ask area
        final long topPrice = INITIAL_PRICE + 1000;

        int orderId = 100;

        // collecting expected limit order volumes for each price
        Map<Long, Long> results = new HashMap<>();

        // placing limit ask orders
        for (long price = topPrice; price > INITIAL_PRICE; price--) {
            OrderCommand cmd = OrderCommand.newOrder(GTC, TestConstants.orderIdOf(orderId++), UID_1, price, 0, 1, ASK);
//            log.debug("BID {}", price);
            processAndValidate(cmd, SUCCESS);
            results.put(price, -1L);
        }

        for (long price = bottomPrice; price <= topPrice; price++) {
            long size = price * price;
            OrderCommand cmd = OrderCommand.newOrder(GTC, TestConstants.orderIdOf(orderId++), UID_2, price, price * 10, size, BID);
//            log.debug("ASK {}", price);
            processAndValidate(cmd, SUCCESS);
            results.compute(price, (p, v) -> v == null ? size : v + size);

            //L2MarketData snapshot = orderBook.getL2MarketDataSnapshot(100000);
            //log.debug("A:{} B:{}", snapshot.askSize, snapshot.bidSize);
        }

        // collecting full order book
        L2MarketData snapshot = orderBook.getL2MarketDataSnapshot(Integer.MAX_VALUE);

        // check the number of records, should match to expected results
        assertThat(snapshot.bidSize, is(results.size()));

        // verify expected size for each price
        for (int i = 0; i < snapshot.bidSize; i++) {
            long price = snapshot.bidPrices[i];
            Long expectedSize = results.get(price);
            assertThat(expectedSize, notNullValue());
//            if (snapshot.askVolumes[i] != expectedSize) {
//                log.error("volume mismatch for price {} : diff={}", price, snapshot.askVolumes[i] - expectedSize);
//            }
            assertThat("volume mismatch for price " + price, snapshot.bidVolumes[i], is(expectedSize));
        }

        // obviously no aks records expected (they all should be matched)
        assertThat(snapshot.askSize, is(0));
    }


}
