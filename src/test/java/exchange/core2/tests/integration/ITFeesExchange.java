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
package exchange.core2.tests.integration;

import exchange.core2.core.common.L2MarketData;
import exchange.core2.core.common.MatcherEventType;
import exchange.core2.core.common.MatcherTradeEvent;
import exchange.core2.core.common.Order;
import exchange.core2.core.common.OrderAction;
import exchange.core2.core.common.OrderType;
import exchange.core2.core.common.api.ApiCancelOrder;
import exchange.core2.core.common.api.ApiMoveOrder;
import exchange.core2.core.common.api.ApiPlaceOrder;
import exchange.core2.core.common.api.reports.TotalCurrencyBalanceReportResult;
import exchange.core2.core.common.cmd.CommandResultCode;
import exchange.core2.core.common.config.PerformanceConfiguration;
import exchange.core2.tests.util.ExchangeTestContainer;
import exchange.core2.tests.util.TestConstants;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.List;
import java.util.UUID;

import static exchange.core2.core.common.OrderType.GTC;
import static exchange.core2.tests.util.TestConstants.*;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.core.Is.is;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * TODO IOC reject tests
 */

public abstract class ITFeesExchange {

    private final long step = SYMBOLSPECFEE_XBT_LTC.quoteScaleK;
    private final long makerFee = SYMBOLSPECFEE_XBT_LTC.makerFee;
    private final long takerFee = SYMBOLSPECFEE_XBT_LTC.takerFee;

    // configuration provided by child class
    public abstract PerformanceConfiguration getPerformanceConfiguration();


    @Test
    @Timeout(10)
    public void shouldRequireTakerFees_GtcCancel() throws Exception {

        try (final ExchangeTestContainer container = ExchangeTestContainer.create(getPerformanceConfiguration())) {
            container.initFeeSymbols();

            // ----------------- 1 test GTC BID cancel ------------------

            // create user - 3.42B litoshi (34.2 LTC)
            final long ltcAmount = 3_420_000_000L;
            container.createUserWithMoney(UID_2, CURRENECY_LTC, ltcAmount);

            // submit BID order for 1000 lots - should be rejected because of the fee
            final ApiPlaceOrder order203 = ApiPlaceOrder.builder().uid(UID_2).orderId(TestConstants.orderIdOf(203)).price(11_400).reservePrice(11_400).size(30).action(OrderAction.BID).orderType(GTC).symbol(SYMBOL_EXCHANGE_FEE).build();
            container.submitCommandSync(order203, CommandResultCode.RISK_NSF);

            // add fee-1 - NSF
            container.addMoneyToUser(UID_2, CURRENECY_LTC, takerFee * 30 - 1);
            container.submitCommandSync(order203, CommandResultCode.RISK_NSF);

            // add 1 extra - SUCCESS
            container.addMoneyToUser(UID_2, CURRENECY_LTC, 1);
            container.submitCommandSync(order203, CommandResultCode.SUCCESS);

            // cancel bid
            container.submitCommandSync(
                    ApiCancelOrder.builder().orderId(TestConstants.orderIdOf(203)).uid(UID_2).symbol(SYMBOL_EXCHANGE_FEE).build(),
                    CommandResultCode.SUCCESS);

            container.validateUserState(UID_2, profile -> {
                assertThat(profile.getAccounts().get(CURRENECY_LTC), is(ltcAmount + takerFee * 30));
                assertTrue(profile.fetchIndexedOrders().isEmpty());
            });

            TotalCurrencyBalanceReportResult totalBal1 = container.totalBalanceReport();
            assertTrue(totalBal1.isGlobalBalancesAllZero());
            assertThat(totalBal1.getClientsBalancesSum().get(CURRENECY_LTC), is(ltcAmount + takerFee * 30));
            assertThat(totalBal1.getFees().get(CURRENECY_LTC), is(0L));

            // ----------------- 2 test GTC ASK cancel ------------------

            // add 100M satoshi (1 BTC)
            final long btcAmount = 100_000_000L;
            container.addMoneyToUser(UID_2, CURRENECY_XBT, btcAmount);

            // can place ASK order, no extra is fee required for lock hold
            final ApiPlaceOrder order204 = ApiPlaceOrder.builder().uid(UID_2).orderId(TestConstants.orderIdOf(204)).price(11_400).reservePrice(11_400).size(100).action(OrderAction.ASK).orderType(GTC).symbol(SYMBOL_EXCHANGE_FEE).build();
            container.submitCommandSync(order204, CommandResultCode.SUCCESS);

            // cancel ask
            container.submitCommandSync(
                    ApiCancelOrder.builder().orderId(TestConstants.orderIdOf(204)).uid(UID_2).symbol(SYMBOL_EXCHANGE_FEE).build(),
                    CommandResultCode.SUCCESS);

            container.validateUserState(UID_2, profile -> {
                assertThat(profile.getAccounts().get(CURRENECY_XBT), is(btcAmount));
                assertTrue(profile.fetchIndexedOrders().isEmpty());
            });

            // no fees collected
            TotalCurrencyBalanceReportResult totalBal2 = container.totalBalanceReport();
            assertTrue(totalBal2.isGlobalBalancesAllZero());
            assertThat(totalBal2.getClientsBalancesSum().get(CURRENECY_LTC), is(ltcAmount + takerFee * 30));
            assertThat(totalBal2.getClientsBalancesSum().get(CURRENECY_XBT), is(btcAmount));
            assertThat(totalBal2.getFees().get(CURRENECY_LTC), is(0L));
            assertThat(totalBal2.getFees().get(CURRENECY_XBT), is(0L));
        }
    }


    @Test
    @Timeout(10)
    public void shouldProcessFees_GtcMoveMatchingKeepsReserveAndFeeOverrides() throws Exception {

        try (final ExchangeTestContainer container = ExchangeTestContainer.create(getPerformanceConfiguration())) {
            container.initFeeSymbols();

            final long sellerXbtAmount = 2_000_000L;
            final long buyerLtcAmount = 10_000_000L;
            container.createUserWithMoney(UID_1, CURRENECY_XBT, sellerXbtAmount);
            container.createUserWithMoney(UID_2, CURRENECY_LTC, buyerLtcAmount);

            final long askPrice = 105L;
            final long askSize = 2L;
            final long askMakerFee = 7L;
            final UUID askOrderId = TestConstants.orderIdOf(101L);
            container.submitCommandSync(ApiPlaceOrder.builder()
                    .uid(UID_1)
                    .orderId(askOrderId)
                    .price(askPrice)
                    .reservePrice(askPrice)
                    .size(askSize)
                    .action(OrderAction.ASK)
                    .orderType(GTC)
                    .symbol(SYMBOL_EXCHANGE_FEE)
                    .orderMakerFee(askMakerFee)
                    .build(), CommandResultCode.SUCCESS);

            final long bidPrice = 100L;
            final long bidReservePrice = 110L;
            final long bidSize = 3L;
            final long bidTakerFee = 3L;
            final long bidMakerFee = 10L;
            final UUID bidOrderId = TestConstants.orderIdOf(102L);
            final long bidHold = bidSize * (bidReservePrice * step + bidMakerFee);
            container.submitCommandSync(ApiPlaceOrder.builder()
                    .uid(UID_2)
                    .orderId(bidOrderId)
                    .price(bidPrice)
                    .reservePrice(bidReservePrice)
                    .size(bidSize)
                    .action(OrderAction.BID)
                    .orderType(GTC)
                    .symbol(SYMBOL_EXCHANGE_FEE)
                    .orderTakerFee(bidTakerFee)
                    .orderMakerFee(bidMakerFee)
                    .build(), CommandResultCode.SUCCESS);

            container.validateUserState(UID_1, profile -> {
                final Order order = profile.fetchIndexedOrders().get(askOrderId);
                assertThat(order.price, is(askPrice));
                assertThat(order.size, is(askSize));
                assertThat(order.orderMakerFee, is(askMakerFee));
                assertThat(profile.getAccounts().get(CURRENECY_XBT), is(0L));
            });
            container.validateUserState(UID_2, profile -> {
                final Order order = profile.fetchIndexedOrders().get(bidOrderId);
                assertThat(order.price, is(bidPrice));
                assertThat(order.reserveBidPrice, is(bidReservePrice));
                assertThat(order.orderTakerFee, is(bidTakerFee));
                assertThat(order.orderMakerFee, is(bidMakerFee));
                assertThat(profile.getAccounts().get(CURRENECY_LTC), is(buyerLtcAmount - bidHold));
            });

            // move the bid through the ask: 2 lots fill at 105 and 1 lot remains resting at the new price
            final long remainingHold = (bidSize - askSize) * (bidReservePrice * step + bidMakerFee);
            container.submitCommandSync(ApiMoveOrder.builder()
                    .uid(UID_2)
                    .orderId(bidOrderId)
                    .newPrice(askPrice)
                    .symbol(SYMBOL_EXCHANGE_FEE)
                    .build(), cmd -> {
                assertThat(cmd.resultCode, is(CommandResultCode.SUCCESS));
                assertThat(cmd.action, is(OrderAction.BID));
                assertThat(cmd.reserveBidPrice, is(bidReservePrice));
                assertThat(cmd.orderTakerFee, is(bidTakerFee));
                assertThat(cmd.orderMakerFee, is(bidMakerFee));

                final List<MatcherTradeEvent> events = cmd.extractEvents();
                assertThat(events.size(), is(1));
                final MatcherTradeEvent evt = events.get(0);
                assertThat(evt.eventType, is(MatcherEventType.TRADE));
                assertThat(evt.price, is(askPrice));
                assertThat(evt.size, is(askSize));
                assertThat(evt.activeOrderCompleted, is(false));
                assertThat(evt.matchedOrderCompleted, is(true));
                assertThat(evt.getMatchedOrderId(), is(askOrderId));
                assertThat(evt.getMatchedOrderUid(), is(UID_1));
                assertThat(evt.getMatchedOrderMakerFee(), is(askMakerFee));
                assertThat(evt.getMatchedOrderTakerFee(), is(-1L));
            });

            final long tradedNotional = askSize * askPrice * step;
            final long sellerFee = askSize * askMakerFee;
            final long buyerFee = askSize * bidTakerFee;
            final long totalFees = sellerFee + buyerFee;

            container.validateUserState(UID_1, profile -> {
                assertThat(profile.getAccounts().get(CURRENECY_LTC), is(tradedNotional - sellerFee));
                assertThat(profile.getAccounts().get(CURRENECY_XBT), is(0L));
                assertTrue(profile.fetchIndexedOrders().isEmpty());
            });
            container.validateUserState(UID_2, profile -> {
                assertThat(profile.getAccounts().get(CURRENECY_LTC), is(buyerLtcAmount - tradedNotional - buyerFee - remainingHold));
                assertThat(profile.getAccounts().get(CURRENECY_XBT), is(askSize * SYMBOLSPECFEE_XBT_LTC.baseScaleK));
                final Order order = profile.fetchIndexedOrders().get(bidOrderId);
                assertThat(order.price, is(askPrice));
                assertThat(order.reserveBidPrice, is(bidReservePrice));
                assertThat(order.orderTakerFee, is(bidTakerFee));
                assertThat(order.orderMakerFee, is(bidMakerFee));
                assertThat(order.size - order.filled, is(bidSize - askSize));
            });

            final TotalCurrencyBalanceReportResult totalBalAfterMove = container.totalBalanceReport();
            assertTrue(totalBalAfterMove.isGlobalBalancesAllZero());
            assertThat(totalBalAfterMove.getFees().get(CURRENECY_LTC), is(totalFees));
            assertThat(totalBalAfterMove.getClientsBalancesSum().get(CURRENECY_LTC), is(buyerLtcAmount - totalFees));
            assertThat(totalBalAfterMove.getClientsBalancesSum().get(CURRENECY_XBT), is(sellerXbtAmount));

            // cancel the remaining lot: its hold is released without any extra fee
            container.submitCommandSync(ApiCancelOrder.builder()
                    .uid(UID_2)
                    .orderId(bidOrderId)
                    .symbol(SYMBOL_EXCHANGE_FEE)
                    .build(), CommandResultCode.SUCCESS);

            container.validateUserState(UID_2, profile -> {
                assertThat(profile.getAccounts().get(CURRENECY_LTC), is(buyerLtcAmount - tradedNotional - buyerFee));
                assertThat(profile.getAccounts().get(CURRENECY_XBT), is(askSize * SYMBOLSPECFEE_XBT_LTC.baseScaleK));
                assertTrue(profile.fetchIndexedOrders().isEmpty());
            });

            final L2MarketData book = container.requestCurrentOrderBook(SYMBOL_EXCHANGE_FEE);
            assertThat(book.askSize, is(0));
            assertThat(book.bidSize, is(0));

            final TotalCurrencyBalanceReportResult totalBalAfterCancel = container.totalBalanceReport();
            assertTrue(totalBalAfterCancel.isGlobalBalancesAllZero());
            assertThat(totalBalAfterCancel.getFees().get(CURRENECY_LTC), is(totalFees));
            assertThat(totalBalAfterCancel.getFees().get(CURRENECY_XBT), is(0L));
            assertThat(totalBalAfterCancel.getClientsBalancesSum().get(CURRENECY_LTC), is(buyerLtcAmount - totalFees));
            assertThat(totalBalAfterCancel.getClientsBalancesSum().get(CURRENECY_XBT), is(sellerXbtAmount));
        }
    }


    @Test
    @Timeout(10)
    public void shouldProcessFees_AskGtcMakers_BidFokTaker_RejectThenFill() throws Exception {

        try (final ExchangeTestContainer container = ExchangeTestContainer.create(getPerformanceConfiguration())) {
            container.initFeeSymbols();

            // seller (maker): two resting asks, 600 lots @ 11,500 and 600 lots @ 11,600
            final long btcAmount = 2_000_000_000L;
            container.createUserWithMoney(UID_1, CURRENECY_XBT, btcAmount);
            for (long[] o : new long[][]{{101L, 11_500L}, {102L, 11_600L}}) {
                container.submitCommandSync(ApiPlaceOrder.builder()
                        .uid(UID_1)
                        .orderId(TestConstants.orderIdOf(o[0]))
                        .price(o[1])
                        .size(600L)
                        .action(OrderAction.ASK)
                        .orderType(GTC)
                        .symbol(SYMBOL_EXCHANGE_FEE)
                        .build(), cmd -> assertThat(cmd.resultCode, is(CommandResultCode.SUCCESS)));
            }

            // buyer (taker)
            final long ltcAmount = 200_000_000_000L;
            container.createUserWithMoney(UID_2, CURRENECY_LTC, ltcAmount);

            // FOK BUY 1,000 lots, limit 11,550 (reserve 11,553): only 600 lots are within the limit -> rejected entirely
            final ApiPlaceOrder order103 = ApiPlaceOrder.builder()
                    .uid(UID_2)
                    .orderId(TestConstants.orderIdOf(103L))
                    .price(11_550L)
                    .reservePrice(11_553L)
                    .size(1000L)
                    .action(OrderAction.BID)
                    .orderType(OrderType.FOK)
                    .symbol(SYMBOL_EXCHANGE_FEE)
                    .build();
            container.submitCommandSync(order103, cmd -> assertThat(cmd.resultCode, is(CommandResultCode.SUCCESS)));

            // the whole hold is released, nothing traded, no fees
            container.validateUserState(UID_2, profile -> {
                assertThat(profile.getAccounts().get(CURRENECY_LTC), is(ltcAmount));
                assertThat(profile.getAccounts().get(CURRENECY_XBT), is(0L));
                assertTrue(profile.fetchIndexedOrders().isEmpty());
            });
            container.validateUserState(UID_1, profile -> assertThat(profile.fetchIndexedOrders().size(), is(2)));
            final TotalCurrencyBalanceReportResult totalBal1 = container.totalBalanceReport();
            assertTrue(totalBal1.isGlobalBalancesAllZero());
            assertThat(totalBal1.getFees().get(CURRENECY_LTC), is(0L));
            assertThat(totalBal1.getClientsBalancesSum().get(CURRENECY_LTC), is(ltcAmount));

            // FOK BUY 500 lots, same limit: fully fillable from the 11,500 ask
            final ApiPlaceOrder order104 = ApiPlaceOrder.builder()
                    .uid(UID_2)
                    .orderId(TestConstants.orderIdOf(104L))
                    .price(11_550L)
                    .reservePrice(11_553L)
                    .size(500L)
                    .action(OrderAction.BID)
                    .orderType(OrderType.FOK)
                    .symbol(SYMBOL_EXCHANGE_FEE)
                    .build();
            container.submitCommandSync(order104, cmd -> assertThat(cmd.resultCode, is(CommandResultCode.SUCCESS)));

            // buyer pays the trade price plus the taker fee; the reserve-price surplus is refunded
            container.validateUserState(UID_2, profile -> {
                assertThat(profile.getAccounts().get(CURRENECY_LTC), is(ltcAmount - (11_500L * step + takerFee) * 500L));
                assertThat(profile.getAccounts().get(CURRENECY_XBT), is(500L * SYMBOLSPECFEE_XBT_LTC.baseScaleK));
                assertTrue(profile.fetchIndexedOrders().isEmpty());
            });

            // seller receives the trade price minus the maker fee; both asks stay (100 + 600 lots left)
            container.validateUserState(UID_1, profile -> {
                assertThat(profile.getAccounts().get(CURRENECY_LTC), is((11_500L * step - makerFee) * 500L));
                assertThat(profile.getAccounts().get(CURRENECY_XBT), is(btcAmount - 1200L * SYMBOLSPECFEE_XBT_LTC.baseScaleK));
                assertThat(profile.fetchIndexedOrders().size(), is(2));
            });

            // money is conserved
            final TotalCurrencyBalanceReportResult totalBal2 = container.totalBalanceReport();
            final long ltcFees = (makerFee + takerFee) * 500L;
            assertTrue(totalBal2.isGlobalBalancesAllZero());
            assertThat(totalBal2.getFees().get(CURRENECY_LTC), is(ltcFees));
            assertThat(totalBal2.getClientsBalancesSum().get(CURRENECY_LTC), is(ltcAmount - ltcFees));
        }
    }

    @Test
    @Timeout(10)
    public void shouldProcessFees_AskGtcMakers_BidIocBudgetTaker_RejectThenPartialFill() throws Exception {

        try (final ExchangeTestContainer container = ExchangeTestContainer.create(getPerformanceConfiguration())) {
            container.initFeeSymbols();

            // seller (maker): two resting asks, 600 lots @ 11,500 and 600 lots @ 11,600
            final long btcAmount = 2_000_000_000L;
            container.createUserWithMoney(UID_1, CURRENECY_XBT, btcAmount);
            final long priceBelow = 11_500L;
            final long priceAbove = 11_600L;
            for (long[] o : new long[][]{{101L, priceBelow}, {102L, priceAbove}}) {
                container.submitCommandSync(ApiPlaceOrder.builder()
                        .uid(UID_1)
                        .orderId(TestConstants.orderIdOf(o[0]))
                        .price(o[1])
                        .size(600L)
                        .action(OrderAction.ASK)
                        .orderType(GTC)
                        .symbol(SYMBOL_EXCHANGE_FEE)
                        .build(), cmd -> assertThat(cmd.resultCode, is(CommandResultCode.SUCCESS)));
            }

            // buyer (taker)
            final long ltcAmount = 200_000_000_000L;
            container.createUserWithMoney(UID_2, CURRENECY_LTC, ltcAmount);

            // case 1: IOC_BUDGET BUY 1,000 lots, budget 11,499,000 (average 11,499): the best ask is above the average
            final long budget1 = 11_499_000L;
            container.submitCommandSync(ApiPlaceOrder.builder()
                    .uid(UID_2)
                    .orderId(TestConstants.orderIdOf(103L))
                    .price(budget1)
                    .reservePrice(budget1)
                    .size(1000L)
                    .action(OrderAction.BID)
                    .orderType(OrderType.IOC_BUDGET)
                    .symbol(SYMBOL_EXCHANGE_FEE)
                    .build(), cmd -> assertThat(cmd.resultCode, is(CommandResultCode.SUCCESS)));

            final long buyerXbtAfter1 = 0L;
            final long zeroFees = 0L;
            container.validateUserState(UID_2, profile -> {
                assertThat(profile.getAccounts().get(CURRENECY_LTC), is(ltcAmount));
                assertThat(profile.getAccounts().get(CURRENECY_XBT), is(buyerXbtAfter1));
                assertTrue(profile.fetchIndexedOrders().isEmpty());
            });
            container.validateUserState(UID_1, profile -> assertThat(profile.fetchIndexedOrders().size(), is(2)));
            final TotalCurrencyBalanceReportResult totalBal1 = container.totalBalanceReport();
            assertTrue(totalBal1.isGlobalBalancesAllZero());
            assertThat(totalBal1.getFees().get(CURRENECY_LTC), is(zeroFees));

            // case 2: IOC_BUDGET BUY 1,000 lots, budget 11,530,000 (average 11,530): fills into the 11,600 ask
            final long budget2 = 11_530_000L;
            container.submitCommandSync(ApiPlaceOrder.builder()
                    .uid(UID_2)
                    .orderId(TestConstants.orderIdOf(104L))
                    .price(budget2)
                    .reservePrice(budget2)
                    .size(1000L)
                    .action(OrderAction.BID)
                    .orderType(OrderType.IOC_BUDGET)
                    .symbol(SYMBOL_EXCHANGE_FEE)
                    .build(), cmd -> assertThat(cmd.resultCode, is(CommandResultCode.SUCCESS)));

            // the average limit of 11,530 per lot: 600 @ 11,500 leave 600 x 30 = 18,000 spare,
            // each lot @ 11,600 is 70 over it, so 18,000 / 70 = 257 more fit; the other 143 are rejected
            final long filledLots = 600L + 257L;
            final long tradeTotal = 600L * priceBelow + 257L * priceAbove; // in price steps
            final long lotInSatoshi = SYMBOLSPECFEE_XBT_LTC.baseScaleK;

            // buyer pays the trades and the taker fee per filled lot; the rest of the budget and the taker fee
            // held for the rejected lots come back
            final long buyerLtcAfter2 = ltcAmount - (tradeTotal * step + filledLots * takerFee);
            final long buyerXbtAfter2 = filledLots * lotInSatoshi;
            // seller receives the trades minus the maker fee per lot; both asks were held in full when placed
            final long sellerLtcAfter2 = tradeTotal * step - filledLots * makerFee;
            final long sellerXbtAfter2 = btcAmount - 1200L * lotInSatoshi;
            final int sellerOrdersLeft = 1; // the 11,500 ask is filled, the 11,600 ask keeps 343 lots
            final long feesAfter2 = filledLots * (takerFee + makerFee);
            container.validateUserState(UID_2, profile -> {
                assertThat(profile.getAccounts().get(CURRENECY_LTC), is(buyerLtcAfter2));
                assertThat(profile.getAccounts().get(CURRENECY_XBT), is(buyerXbtAfter2));
                assertTrue(profile.fetchIndexedOrders().isEmpty());
            });
            container.validateUserState(UID_1, profile -> {
                assertThat(profile.getAccounts().get(CURRENECY_LTC), is(sellerLtcAfter2));
                assertThat(profile.getAccounts().get(CURRENECY_XBT), is(sellerXbtAfter2));
                assertThat(profile.fetchIndexedOrders().size(), is(sellerOrdersLeft));
            });

            // money is conserved
            final TotalCurrencyBalanceReportResult totalBal2 = container.totalBalanceReport();
            assertTrue(totalBal2.isGlobalBalancesAllZero());
            assertThat(totalBal2.getFees().get(CURRENECY_LTC), is(feesAfter2));
            assertThat(totalBal2.getClientsBalancesSum().get(CURRENECY_LTC), is(ltcAmount - feesAfter2));
        }
    }

    @Test
    @Timeout(10)
    public void shouldProcessFees_BidGtcMakers_AskIocBudgetTaker_RejectThenPartialFill() throws Exception {

        try (final ExchangeTestContainer container = ExchangeTestContainer.create(getPerformanceConfiguration())) {
            container.initFeeSymbols();

            // buyer (maker): two resting bids, 600 lots @ 11,600 and 600 lots @ 11,500
            final long ltcAmount = 200_000_000_000L;
            container.createUserWithMoney(UID_1, CURRENECY_LTC, ltcAmount);
            final long priceAbove = 11_600L;
            final long priceBelow = 11_500L;
            for (long[] o : new long[][]{{101L, priceAbove}, {102L, priceBelow}}) {
                container.submitCommandSync(ApiPlaceOrder.builder()
                        .uid(UID_1)
                        .orderId(TestConstants.orderIdOf(o[0]))
                        .price(o[1])
                        .reservePrice(o[1])
                        .size(600L)
                        .action(OrderAction.BID)
                        .orderType(GTC)
                        .symbol(SYMBOL_EXCHANGE_FEE)
                        .build(), cmd -> assertThat(cmd.resultCode, is(CommandResultCode.SUCCESS)));
            }

            // seller (taker)
            final long btcAmount = 2_000_000_000L;
            container.createUserWithMoney(UID_2, CURRENECY_XBT, btcAmount);

            // case 1: IOC_BUDGET SELL 1,000 lots, expectation 11,601,000 (average 11,601): the best bid is below the average
            final long expectation1 = 11_601_000L;
            container.submitCommandSync(ApiPlaceOrder.builder()
                    .uid(UID_2)
                    .orderId(TestConstants.orderIdOf(103L))
                    .price(expectation1)
                    .size(1000L)
                    .action(OrderAction.ASK)
                    .orderType(OrderType.IOC_BUDGET)
                    .symbol(SYMBOL_EXCHANGE_FEE)
                    .build(), cmd -> assertThat(cmd.resultCode, is(CommandResultCode.SUCCESS)));

            // the whole size is rejected: the seller gets all the held XBT back
            container.validateUserState(UID_2, profile -> {
                assertThat(profile.getAccounts().get(CURRENECY_XBT), is(btcAmount));
                assertThat(profile.getAccounts().get(CURRENECY_LTC), is(0L));
                assertTrue(profile.fetchIndexedOrders().isEmpty());
            });
            container.validateUserState(UID_1, profile -> assertThat(profile.fetchIndexedOrders().size(), is(2)));
            final TotalCurrencyBalanceReportResult totalBal1 = container.totalBalanceReport();
            assertTrue(totalBal1.isGlobalBalancesAllZero());
            assertThat(totalBal1.getFees().get(CURRENECY_LTC), is(0L));

            // case 2: IOC_BUDGET SELL 1,000 lots, expectation 11,570,000 (average 11,570): fills into the 11,500 bid
            final long expectation2 = 11_570_000L;
            container.submitCommandSync(ApiPlaceOrder.builder()
                    .uid(UID_2)
                    .orderId(TestConstants.orderIdOf(104L))
                    .price(expectation2)
                    .size(1000L)
                    .action(OrderAction.ASK)
                    .orderType(OrderType.IOC_BUDGET)
                    .symbol(SYMBOL_EXCHANGE_FEE)
                    .build(), cmd -> assertThat(cmd.resultCode, is(CommandResultCode.SUCCESS)));

            // the average limit of 11,570 per lot: 600 @ 11,600 leave 600 x 30 = 18,000 spare,
            // each lot @ 11,500 is 70 under it, so 18,000 / 70 = 257 more fit; the other 143 are rejected
            final long filledLots = 600L + 257L;
            final long tradeTotal = 600L * priceAbove + 257L * priceBelow; // in price steps
            final long lotInSatoshi = SYMBOLSPECFEE_XBT_LTC.baseScaleK;

            // seller gets the trades minus the taker fee per filled lot; the XBT held for the rejected lots comes back
            final long sellerLtcAfter2 = tradeTotal * step - filledLots * takerFee;
            final long sellerXbtAfter2 = btcAmount - filledLots * lotInSatoshi;
            // buyer pays the trades and the maker fee per filled lot; the 343 lots left @ 11,500 stay held
            // at their reserve price plus the taker fee
            final long lotsLeft = 1200L - filledLots;
            final long buyerLtcAfter2 = ltcAmount - (tradeTotal * step + filledLots * makerFee)
                    - (priceBelow * step + takerFee) * lotsLeft;
            final long buyerXbtAfter2 = filledLots * lotInSatoshi;
            final long feesAfter2 = filledLots * (takerFee + makerFee);
            container.validateUserState(UID_2, profile -> {
                assertThat(profile.getAccounts().get(CURRENECY_LTC), is(sellerLtcAfter2));
                assertThat(profile.getAccounts().get(CURRENECY_XBT), is(sellerXbtAfter2));
                assertTrue(profile.fetchIndexedOrders().isEmpty());
            });
            container.validateUserState(UID_1, profile -> {
                assertThat(profile.getAccounts().get(CURRENECY_LTC), is(buyerLtcAfter2));
                assertThat(profile.getAccounts().get(CURRENECY_XBT), is(buyerXbtAfter2));
                assertThat(profile.fetchIndexedOrders().size(), is(1)); // the 11,600 bid is filled, the 11,500 bid keeps 343 lots
            });

            // money is conserved
            final TotalCurrencyBalanceReportResult totalBal2 = container.totalBalanceReport();
            assertTrue(totalBal2.isGlobalBalancesAllZero());
            assertThat(totalBal2.getFees().get(CURRENECY_LTC), is(feesAfter2));
            assertThat(totalBal2.getClientsBalancesSum().get(CURRENECY_LTC), is(ltcAmount - feesAfter2));
            assertThat(totalBal2.getClientsBalancesSum().get(CURRENECY_XBT), is(btcAmount));
        }
    }

    @Test
    @Timeout(10)
    public void shouldProcessFees_BidGtcMaker_AskIocTakerPartial() throws Exception {

        try (final ExchangeTestContainer container = ExchangeTestContainer.create(getPerformanceConfiguration())) {
            container.initFeeSymbols();
            final long ltcAmount = 200_000_000_000L;
            container.createUserWithMoney(UID_1, CURRENECY_LTC, ltcAmount); // 200B litoshi (2,000 LTC)

            // submit an GtC order - limit BUY 1,731 lots, price 115M (11,500 x10,000 step) for each lot 1M satoshi
            final ApiPlaceOrder order101 = ApiPlaceOrder.builder()
                    .uid(UID_1)
                    .orderId(TestConstants.orderIdOf(101L))
                    .price(11_500L)
                    .reservePrice(11_553L)
                    .size(1731L)
                    .action(OrderAction.BID)
                    .orderType(GTC)
                    .symbol(SYMBOL_EXCHANGE_FEE)
                    .build();

            container.submitCommandSync(order101, cmd -> assertThat(cmd.resultCode, is(CommandResultCode.SUCCESS)));

            final long expectedFundsLtc = ltcAmount - (order101.reservePrice * step + takerFee) * order101.size;
            // verify order placed with correct reserve price and account balance is updated accordingly
            container.validateUserState(UID_1, profile -> {
                assertThat(profile.getAccounts().get(CURRENECY_LTC), is(expectedFundsLtc));
                assertThat(profile.fetchIndexedOrders().get(TestConstants.orderIdOf(101L)).price, is(order101.price));
            });

            // create second user
            final long btcAmount = 2_000_000_000L;
            container.createUserWithMoney(UID_2, CURRENECY_XBT, btcAmount);

            // no fees collected
            TotalCurrencyBalanceReportResult totalBal1 = container.totalBalanceReport();
            assertTrue(totalBal1.isGlobalBalancesAllZero());
            assertThat(totalBal1.getClientsBalancesSum().get(CURRENECY_LTC), is(ltcAmount));
            assertThat(totalBal1.getClientsBalancesSum().get(CURRENECY_XBT), is(btcAmount));
            assertThat(totalBal1.getFees().get(CURRENECY_LTC), is(0L));

            // submit an IoC order - sell 2,000 lots, price 114,930K (11,493 x10,000 step)
            final ApiPlaceOrder order102 = ApiPlaceOrder.builder()
                    .uid(UID_2)
                    .orderId(TestConstants.orderIdOf(102))
                    .price(11_493L)
                    .size(2000L)
                    .action(OrderAction.ASK)
                    .orderType(OrderType.IOC)
                    .symbol(SYMBOL_EXCHANGE_FEE)
                    .build();

            container.submitCommandSync(order102, cmd -> assertThat(cmd.resultCode, is(CommandResultCode.SUCCESS)));

            // verify buyer maker balance
            container.validateUserState(UID_1, profile -> {
                assertThat(profile.getAccounts().get(CURRENECY_LTC), is(ltcAmount - (order101.price * step + makerFee) * 1731L));
                assertThat(profile.getAccounts().get(CURRENECY_XBT), is(1731L * SYMBOLSPECFEE_XBT_LTC.baseScaleK));
                assertTrue(profile.fetchIndexedOrders().isEmpty());
            });

            // verify seller taker balance
            container.validateUserState(UID_2, profile -> {
                assertThat(profile.getAccounts().get(CURRENECY_LTC), is((order101.price * step - takerFee) * 1731L));
                assertThat(profile.getAccounts().get(CURRENECY_XBT), is(btcAmount - 1731L * SYMBOLSPECFEE_XBT_LTC.baseScaleK));
                assertTrue(profile.fetchIndexedOrders().isEmpty());
            });

            // total balance remains the same
            final TotalCurrencyBalanceReportResult totalBal2 = container.totalBalanceReport();
            final long ltcFees = (makerFee + takerFee) * 1731L;
            assertTrue(totalBal2.isGlobalBalancesAllZero());
            assertThat(totalBal2.getFees().get(CURRENECY_LTC), is(ltcFees));
            assertThat(totalBal2.getClientsBalancesSum().get(CURRENECY_LTC), is(ltcAmount - ltcFees));
            assertThat(totalBal2.getClientsBalancesSum().get(CURRENECY_XBT), is(btcAmount));
        }

    }


    @Test
    @Timeout(10)
    public void shouldProcessFees_BidGtcMakerPartial_AskIocTaker() throws Exception {

        try (final ExchangeTestContainer container = ExchangeTestContainer.create(getPerformanceConfiguration())) {
            container.initFeeSymbols();
            final long ltcAmount = 200_000_000_000L;
            container.createUserWithMoney(UID_1, CURRENECY_LTC, ltcAmount); // 200B litoshi (2,000 LTC)

            // submit an GtC order - limit BUY 1,731 lots, price 115M (11,500 x10,000 step) for each lot 1M satoshi
            final ApiPlaceOrder order101 = ApiPlaceOrder.builder()
                    .uid(UID_1)
                    .orderId(TestConstants.orderIdOf(101L))
                    .price(11_500L)
                    .reservePrice(11_553L)
                    .size(1731L)
                    .action(OrderAction.BID)
                    .orderType(GTC)
                    .symbol(SYMBOL_EXCHANGE_FEE)
                    .build();

            container.submitCommandSync(order101, cmd -> assertThat(cmd.resultCode, is(CommandResultCode.SUCCESS)));

            final long expectedFundsLtc = ltcAmount - (order101.reservePrice * step + takerFee) * order101.size;
            // verify order placed with correct reserve price and account balance is updated accordingly
            container.validateUserState(UID_1, profile -> {
                assertThat(profile.getAccounts().get(CURRENECY_LTC), is(expectedFundsLtc));
                assertThat(profile.fetchIndexedOrders().get(TestConstants.orderIdOf(101L)).price, is(order101.price));
            });

            // create second user
            final long btcAmount = 2_000_000_000L;
            container.createUserWithMoney(UID_2, CURRENECY_XBT, btcAmount);

            // no fees collected
            TotalCurrencyBalanceReportResult totalBal1 = container.totalBalanceReport();
            assertTrue(totalBal1.isGlobalBalancesAllZero());
            assertThat(totalBal1.getClientsBalancesSum().get(CURRENECY_LTC), is(ltcAmount));
            assertThat(totalBal1.getClientsBalancesSum().get(CURRENECY_XBT), is(btcAmount));
            assertThat(totalBal1.getFees().get(CURRENECY_LTC), is(0L));

            // submit an IoC order - sell 1,000 lots, price 114,930K (11,493 x10,000 step)
            final ApiPlaceOrder order102 = ApiPlaceOrder.builder()
                    .uid(UID_2)
                    .orderId(TestConstants.orderIdOf(102))
                    .price(11_493L)
                    .size(1000L)
                    .action(OrderAction.ASK)
                    .orderType(OrderType.IOC)
                    .symbol(SYMBOL_EXCHANGE_FEE)
                    .build();

            container.submitCommandSync(order102, cmd -> assertThat(cmd.resultCode, is(CommandResultCode.SUCCESS)));

            // verify buyer maker balance
            container.validateUserState(UID_1, profile -> {
                assertThat(profile.getAccounts().get(CURRENECY_LTC),
                        is(ltcAmount - (order101.price * step + makerFee) * 1000L - (order101.reservePrice * step + takerFee) * 731L));
                assertThat(profile.getAccounts().get(CURRENECY_XBT), is(1000L * SYMBOLSPECFEE_XBT_LTC.baseScaleK));
                assertFalse(profile.fetchIndexedOrders().isEmpty());
            });

            // verify seller taker balance
            container.validateUserState(UID_2, profile -> {
                assertThat(profile.getAccounts().get(CURRENECY_LTC), is((order101.price * step - takerFee) * 1000L));
                assertThat(profile.getAccounts().get(CURRENECY_XBT), is(btcAmount - 1000L * SYMBOLSPECFEE_XBT_LTC.baseScaleK));
                assertTrue(profile.fetchIndexedOrders().isEmpty());
            });

            // total balance remains the same
            final TotalCurrencyBalanceReportResult totalBal2 = container.totalBalanceReport();
            assertTrue(totalBal2.isGlobalBalancesAllZero());
            final long ltcFees = (makerFee + takerFee) * 1000L;
            assertThat(totalBal2.getFees().get(CURRENECY_LTC), is(ltcFees));
            assertThat(totalBal2.getClientsBalancesSum().get(CURRENECY_LTC), is(ltcAmount - ltcFees));
            assertThat(totalBal2.getClientsBalancesSum().get(CURRENECY_XBT), is(btcAmount));
        }

    }

    @Test
    @Timeout(10)
    public void shouldProcessFees_AskGtcMaker_BidIocTakerPartial() throws Exception {

        try (final ExchangeTestContainer container = ExchangeTestContainer.create(getPerformanceConfiguration())) {
            container.initFeeSymbols();

            final long btcAmount = 2_000_000_000L;
            container.createUserWithMoney(UID_1, CURRENECY_XBT, btcAmount);

            // submit an ASK GtC order, no fees, sell 2,000 lots, price 115,000K (11,500 x10,000 step)
            final ApiPlaceOrder order101 = ApiPlaceOrder.builder()
                    .uid(UID_1)
                    .orderId(TestConstants.orderIdOf(101L))
                    .price(11_500L)
                    .reservePrice(11_500L)
                    .size(2000L)
                    .action(OrderAction.ASK)
                    .orderType(GTC)
                    .symbol(SYMBOL_EXCHANGE_FEE)
                    .build();

            container.submitCommandSync(order101, cmd -> assertThat(cmd.resultCode, is(CommandResultCode.SUCCESS)));

            // verify order placed
            container.validateUserState(UID_1, profile -> {
                assertThat(profile.getAccounts().get(CURRENECY_XBT), is(0L));
                assertThat(profile.fetchIndexedOrders().get(TestConstants.orderIdOf(101L)).price, is(order101.price));
            });

            // create second user
            final long ltcAmount = 260_000_000_000L;// 260B litoshi (2,600 LTC)
            container.createUserWithMoney(UID_2, CURRENECY_LTC, ltcAmount);

            TotalCurrencyBalanceReportResult totalBal1 = container.totalBalanceReport();
            assertTrue(totalBal1.isGlobalBalancesAllZero());
            assertThat(totalBal1.getClientsBalancesSum().get(CURRENECY_LTC), is(ltcAmount));
            assertThat(totalBal1.getClientsBalancesSum().get(CURRENECY_XBT), is(btcAmount));
            assertThat(totalBal1.getFees().get(CURRENECY_LTC), is(0L));

            // submit an IoC order - ASK 2,197 lots, price 115,210K (11,521 x10,000 step) for each lot 1M satoshi
            final ApiPlaceOrder order102 = ApiPlaceOrder.builder()
                    .uid(UID_2)
                    .orderId(TestConstants.orderIdOf(102))
                    .price(11_521L)
                    .reservePrice(11_659L)
                    .size(2197L)
                    .action(OrderAction.BID)
                    .orderType(OrderType.IOC)
                    .symbol(SYMBOL_EXCHANGE_FEE)
                    .build();

            container.submitCommandSync(order102, cmd -> assertThat(cmd.resultCode, is(CommandResultCode.SUCCESS)));

            // verify seller maker balance
            container.validateUserState(UID_1, profile -> {
                assertThat(profile.getAccounts().get(CURRENECY_XBT), is(0L));
                assertThat(profile.getAccounts().get(CURRENECY_LTC), is((11_500L * step - makerFee) * 2000L));
                assertTrue(profile.fetchIndexedOrders().isEmpty());
            });

            // verify buyer taker balance
            container.validateUserState(UID_2, profile -> {
                assertThat(profile.getAccounts().get(CURRENECY_XBT), is(SYMBOLSPECFEE_XBT_LTC.baseScaleK * 2000L));
                assertThat(profile.getAccounts().get(CURRENECY_LTC), is(ltcAmount - (11_500L * step + takerFee) * 2000L));
                assertTrue(profile.fetchIndexedOrders().isEmpty());
            });

            // total balance remains the same
            final TotalCurrencyBalanceReportResult totalBal2 = container.totalBalanceReport();
            final long ltcFees = (makerFee + takerFee) * 2000L;
            assertTrue(totalBal2.isGlobalBalancesAllZero());
            assertThat(totalBal2.getFees().get(CURRENECY_LTC), is(ltcFees));
            assertThat(totalBal2.getClientsBalancesSum().get(CURRENECY_LTC), is(ltcAmount - ltcFees));
            assertThat(totalBal2.getClientsBalancesSum().get(CURRENECY_XBT), is(btcAmount));
        }

    }

    @Test
    @Timeout(10)
    public void shouldProcessFees_AskGtcMakerPartial_BidIocTaker() throws Exception {

        try (final ExchangeTestContainer container = ExchangeTestContainer.create(getPerformanceConfiguration())) {
            container.initFeeSymbols();

            final long btcAmount = 2_000_000_000L;
            container.createUserWithMoney(UID_1, CURRENECY_XBT, btcAmount);

            // submit an ASK GtC order, no fees, sell 2,000 lots, price 115,000K (11,500 x10,000 step)
            final ApiPlaceOrder order101 = ApiPlaceOrder.builder()
                    .uid(UID_1)
                    .orderId(TestConstants.orderIdOf(101L))
                    .price(11_500L)
                    .reservePrice(11_500L)
                    .size(2000L)
                    .action(OrderAction.ASK)
                    .orderType(GTC)
                    .symbol(SYMBOL_EXCHANGE_FEE)
                    .build();

            container.submitCommandSync(order101, cmd -> assertThat(cmd.resultCode, is(CommandResultCode.SUCCESS)));

            // verify order placed
            container.validateUserState(UID_1, profile -> {
                assertThat(profile.getAccounts().get(CURRENECY_XBT), is(0L));
                assertThat(profile.fetchIndexedOrders().get(TestConstants.orderIdOf(101L)).price, is(order101.price));
            });

            // create second user
            final long ltcAmount = 260_000_000_000L;// 260B litoshi (2,600 LTC)
            container.createUserWithMoney(UID_2, CURRENECY_LTC, ltcAmount);

            TotalCurrencyBalanceReportResult totalBal1 = container.totalBalanceReport();
            assertThat(totalBal1.getFees().get(CURRENECY_LTC), is(0L));
            assertTrue(totalBal1.isGlobalBalancesAllZero());
            assertThat(totalBal1.getClientsBalancesSum().get(CURRENECY_LTC), is(ltcAmount));
            assertThat(totalBal1.getClientsBalancesSum().get(CURRENECY_XBT), is(btcAmount));

            // submit an IoC order - ASK 1,997 lots, price 115,210K (11,521 x10,000 step) for each lot 1M satoshi
            final ApiPlaceOrder order102 = ApiPlaceOrder.builder()
                    .uid(UID_2)
                    .orderId(TestConstants.orderIdOf(102))
                    .price(11_521L)
                    .reservePrice(11_659L)
                    .size(1997L)
                    .action(OrderAction.BID)
                    .orderType(OrderType.IOC)
                    .symbol(SYMBOL_EXCHANGE_FEE)
                    .build();

            container.submitCommandSync(order102, cmd -> assertThat(cmd.resultCode, is(CommandResultCode.SUCCESS)));

            // verify seller maker balance
            container.validateUserState(UID_1, profile -> {
                assertThat(profile.getAccounts().get(CURRENECY_XBT), is(0L));
                assertThat(profile.getAccounts().get(CURRENECY_LTC), is((11_500L * step - makerFee) * 1997L));
                assertFalse(profile.fetchIndexedOrders().isEmpty());
            });

            // verify buyer taker balance
            container.validateUserState(UID_2, profile -> {
                assertThat(profile.getAccounts().get(CURRENECY_XBT), is(SYMBOLSPECFEE_XBT_LTC.baseScaleK * 1997L));
                assertThat(profile.getAccounts().get(CURRENECY_LTC), is(ltcAmount - (11_500L * step + takerFee) * 1997L));
                assertTrue(profile.fetchIndexedOrders().isEmpty());
            });

            // total balance remains the same
            final long ltcFees = (makerFee + takerFee) * 1997L;
            final TotalCurrencyBalanceReportResult totalBal2 = container.totalBalanceReport();
            assertTrue(totalBal2.isGlobalBalancesAllZero());
            assertThat(totalBal2.getClientsBalancesSum().get(CURRENECY_LTC), is(ltcAmount - ltcFees));
            assertThat(totalBal2.getClientsBalancesSum().get(CURRENECY_XBT), is(btcAmount));
            assertThat(totalBal2.getFees().get(CURRENECY_LTC), is(ltcFees));
        }
    }


}
