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

import exchange.core2.core.common.OrderAction;
import exchange.core2.core.common.OrderType;
import exchange.core2.core.common.PositionDirection;
import exchange.core2.core.common.api.ApiCancelOrder;
import exchange.core2.core.common.api.ApiPlaceOrder;
import exchange.core2.core.common.api.reports.TotalCurrencyBalanceReportResult;
import exchange.core2.core.common.cmd.CommandResultCode;
import exchange.core2.core.common.config.PerformanceConfiguration;
import exchange.core2.tests.util.ExchangeTestContainer;
import exchange.core2.tests.util.TestConstants;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.UUID;

import static exchange.core2.core.common.OrderType.GTC;
import static exchange.core2.tests.util.TestConstants.*;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.core.Is.is;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * TODO more place scenarios, IOC reject tests, GTC move matching, BID cancel tests
 */

public abstract class ITFeesMargin {

    private final long makerFee = SYMBOLSPECFEE_USD_JPY.makerFee;
    private final long takerFee = SYMBOLSPECFEE_USD_JPY.takerFee;
    private final int symbolId = SYMBOLSPECFEE_USD_JPY.symbolId;

    // configuration provided by child class
    public abstract PerformanceConfiguration getPerformanceConfiguration();

    @Test
    @Timeout(10)
    public void shouldProcessFees_AskGtcMakerPartial_BidIocTaker() throws Exception {

        try (final ExchangeTestContainer container = ExchangeTestContainer.create(getPerformanceConfiguration())) {
            container.addSymbol(SYMBOLSPECFEE_USD_JPY);

            final long jpyAmount1 = 240_000L;
            container.createUserWithMoney(UID_1, CURRENECY_JPY, jpyAmount1);

            final ApiPlaceOrder order101 = ApiPlaceOrder.builder()
                    .uid(UID_1)
                    .orderId(TestConstants.orderIdOf(101L))
                    .price(10770L)
                    .reservePrice(0L)
                    .size(40L)
                    .action(OrderAction.ASK)
                    .orderType(GTC)
                    .symbol(symbolId)
                    .build();

            container.submitCommandSync(order101, cmd -> assertThat(cmd.resultCode, is(CommandResultCode.SUCCESS)));

            // verify order placed
            container.validateUserState(UID_1, profile -> {
                assertThat(profile.getAccounts().get(CURRENECY_XBT), is(0L));
                assertThat(profile.fetchIndexedOrders().get(TestConstants.orderIdOf(101L)).price, is(order101.price));
            });

            // create second user
            final long jpyAmount2 = 150_000L;
            container.createUserWithMoney(UID_2, CURRENECY_JPY, jpyAmount2);

            TotalCurrencyBalanceReportResult totalBal1 = container.totalBalanceReport();
            assertThat(totalBal1.getClientsBalancesSum().get(CURRENECY_USD), is(0L));
            assertThat(totalBal1.getClientsBalancesSum().get(CURRENECY_JPY), is(jpyAmount1 + jpyAmount2));
            assertThat(totalBal1.getFees().get(CURRENECY_USD), is(0L));
            assertThat(totalBal1.getFees().get(CURRENECY_JPY), is(0L));
            assertThat(totalBal1.getOpenInterestLong().get(symbolId), is(0L));

            final ApiPlaceOrder order102 = ApiPlaceOrder.builder()
                    .uid(UID_2)
                    .orderId(TestConstants.orderIdOf(102))
                    .price(10770L)
                    .reservePrice(10770L)
                    .size(30L)
                    .action(OrderAction.BID)
                    .orderType(OrderType.IOC)
                    .symbol(symbolId)
                    .build();

            container.submitCommandSync(order102, cmd -> assertThat(cmd.resultCode, is(CommandResultCode.SUCCESS)));

            // verify seller maker balance
            container.validateUserState(UID_1, profile -> {
                assertThat(profile.getAccounts().get(CURRENECY_JPY), is(240_000L - makerFee * 30));
                assertThat(profile.getAccounts().get(CURRENECY_USD), is(0L));
                assertThat(profile.getPositions().get(symbolId).direction, is(PositionDirection.SHORT));
                assertThat(profile.getPositions().get(symbolId).openVolume, is(30L));
                assertThat(profile.getPositions().get(symbolId).pendingBuySize, is(0L));
                assertThat(profile.getPositions().get(symbolId).pendingSellSize, is(10L));
                assertFalse(profile.fetchIndexedOrders().isEmpty());
            });

            // verify buyer taker balance
            container.validateUserState(UID_2, profile -> {
                assertThat(profile.getAccounts().get(CURRENECY_JPY), is(150_000L - takerFee * 30));
                assertThat(profile.getAccounts().get(CURRENECY_USD), is(0L));
                assertThat(profile.getPositions().get(symbolId).direction, is(PositionDirection.LONG));
                assertThat(profile.getPositions().get(symbolId).openVolume, is(30L));
                assertThat(profile.getPositions().get(symbolId).pendingBuySize, is(0L));
                assertThat(profile.getPositions().get(symbolId).pendingSellSize, is(0L));
                assertTrue(profile.fetchIndexedOrders().isEmpty());
            });

            // total balance remains the same
            final TotalCurrencyBalanceReportResult totalBal2 = container.totalBalanceReport();
            final long jpyFees = (makerFee + takerFee) * 30;
            assertThat(totalBal2.getFees().get(CURRENECY_USD), is(0L));
            assertThat(totalBal2.getFees().get(CURRENECY_JPY), is(jpyFees));
            assertThat(totalBal2.getClientsBalancesSum().get(CURRENECY_USD), is(0L));
            assertThat(totalBal2.getClientsBalancesSum().get(CURRENECY_JPY), is(jpyAmount1 + jpyAmount2 - jpyFees));
            assertThat(totalBal2.getOpenInterestLong().get(symbolId), is(30L));
        }
    }

    @Test
    @Timeout(10)
    public void shouldProcessFees_BidGtcMakerPartial_AskIocTaker() throws Exception {

        try (final ExchangeTestContainer container = ExchangeTestContainer.create(getPerformanceConfiguration())) {
            container.addSymbol(SYMBOLSPECFEE_USD_JPY);

            final long jpyAmount1 = 250_000L;
            container.createUserWithMoney(UID_1, CURRENECY_JPY, jpyAmount1);

            final ApiPlaceOrder order101 = ApiPlaceOrder.builder()
                    .uid(UID_1)
                    .orderId(TestConstants.orderIdOf(101L))
                    .price(10770L)
                    .reservePrice(0L)
                    .size(50L)
                    .action(OrderAction.BID)
                    .orderType(GTC)
                    .symbol(symbolId)
                    .build();

            container.submitCommandSync(order101, cmd -> assertThat(cmd.resultCode, is(CommandResultCode.SUCCESS)));

            // verify order placed
            container.validateUserState(UID_1, profile -> {
                assertThat(profile.getAccounts().get(CURRENECY_XBT), is(0L));
                assertThat(profile.fetchIndexedOrders().get(TestConstants.orderIdOf(101L)).price, is(order101.price));
            });

            // create second user
            final long jpyAmount2 = 200_000L;
            container.createUserWithMoney(UID_2, CURRENECY_JPY, jpyAmount2);

            TotalCurrencyBalanceReportResult totalBal1 = container.totalBalanceReport();
            assertThat(totalBal1.getClientsBalancesSum().get(CURRENECY_USD), is(0L));
            assertThat(totalBal1.getClientsBalancesSum().get(CURRENECY_JPY), is(jpyAmount1 + jpyAmount2));
            assertThat(totalBal1.getFees().get(CURRENECY_USD), is(0L));
            assertThat(totalBal1.getFees().get(CURRENECY_JPY), is(0L));
            assertThat(totalBal1.getOpenInterestLong().get(symbolId), is(0L));

            final ApiPlaceOrder order102 = ApiPlaceOrder.builder()
                    .uid(UID_2)
                    .orderId(TestConstants.orderIdOf(102))
                    .price(10770L)
                    .reservePrice(10770L)
                    .size(30L)
                    .action(OrderAction.ASK)
                    .orderType(OrderType.IOC)
                    .symbol(symbolId)
                    .build();

            container.submitCommandSync(order102, cmd -> assertThat(cmd.resultCode, is(CommandResultCode.SUCCESS)));

            // verify buyer maker balance
            container.validateUserState(UID_1, profile -> {
                assertThat(profile.getAccounts().get(CURRENECY_JPY), is(250_000L - makerFee * 30));
                assertThat(profile.getAccounts().get(CURRENECY_USD), is(0L));
                assertThat(profile.getPositions().get(symbolId).direction, is(PositionDirection.LONG));
                assertThat(profile.getPositions().get(symbolId).openVolume, is(30L));
                assertThat(profile.getPositions().get(symbolId).pendingBuySize, is(20L));
                assertThat(profile.getPositions().get(symbolId).pendingSellSize, is(0L));
                assertFalse(profile.fetchIndexedOrders().isEmpty());
            });

            // verify seller taker balance
            container.validateUserState(UID_2, profile -> {
                assertThat(profile.getAccounts().get(CURRENECY_JPY), is(200_000L - takerFee * 30));
                assertThat(profile.getAccounts().get(CURRENECY_USD), is(0L));
                assertThat(profile.getPositions().get(symbolId).direction, is(PositionDirection.SHORT));
                assertThat(profile.getPositions().get(symbolId).openVolume, is(30L));
                assertThat(profile.getPositions().get(symbolId).pendingBuySize, is(0L));
                assertThat(profile.getPositions().get(symbolId).pendingSellSize, is(0L));
                assertTrue(profile.fetchIndexedOrders().isEmpty());
            });

            // total balance remains the same
            final TotalCurrencyBalanceReportResult totalBal2 = container.totalBalanceReport();
            final long jpyFees = (makerFee + takerFee) * 30;
            assertThat(totalBal2.getFees().get(CURRENECY_USD), is(0L));
            assertThat(totalBal2.getFees().get(CURRENECY_JPY), is(jpyFees));
            assertThat(totalBal2.getClientsBalancesSum().get(CURRENECY_USD), is(0L));
            assertThat(totalBal2.getClientsBalancesSum().get(CURRENECY_JPY), is(jpyAmount1 + jpyAmount2 - jpyFees));
            assertThat(totalBal2.getOpenInterestLong().get(symbolId), is(30L));
        }
    }


    @Test
    @Timeout(10)
    public void shouldNotTakeFeesForCancelAsk() throws Exception {

        try (final ExchangeTestContainer container = ExchangeTestContainer.create(getPerformanceConfiguration())) {
            container.addSymbol(SYMBOLSPECFEE_USD_JPY);

            final long jpyAmount1 = 240_000L;
            container.createUserWithMoney(UID_1, CURRENECY_JPY, jpyAmount1);

            final ApiPlaceOrder order101 = ApiPlaceOrder.builder()
                    .uid(UID_1)
                    .orderId(TestConstants.orderIdOf(101L))
                    .price(10770L)
                    .reservePrice(0L)
                    .size(40L)
                    .action(OrderAction.ASK)
                    .orderType(GTC)
                    .symbol(symbolId)
                    .build();

            container.submitCommandSync(order101, cmd -> assertThat(cmd.resultCode, is(CommandResultCode.SUCCESS)));

            // verify order placed
            container.validateUserState(UID_1, profile -> {
                assertThat(profile.getAccounts().get(CURRENECY_XBT), is(0L));
                assertThat(profile.fetchIndexedOrders().get(TestConstants.orderIdOf(101L)).price, is(order101.price));
            });


            // verify balance
            container.validateUserState(UID_1, profile -> {
                assertThat(profile.getAccounts().get(CURRENECY_JPY), is(240_000L));
                assertThat(profile.getAccounts().get(CURRENECY_USD), is(0L));
                assertThat(profile.getPositions().get(symbolId).direction, is(PositionDirection.EMPTY));
                assertThat(profile.getPositions().get(symbolId).openVolume, is(0L));
                assertThat(profile.getPositions().get(symbolId).pendingBuySize, is(0L));
                assertThat(profile.getPositions().get(symbolId).pendingSellSize, is(40L));
                assertFalse(profile.fetchIndexedOrders().isEmpty());
            });


            // cancel
            container.submitCommandSync(
                    ApiCancelOrder.builder().orderId(TestConstants.orderIdOf(101L)).uid(UID_1).symbol(symbolId).build(),
                    CommandResultCode.SUCCESS);

            // verify balance
            container.validateUserState(UID_1, profile -> {
                assertThat(profile.getAccounts().get(CURRENECY_JPY), is(240_000L));
                assertThat(profile.getAccounts().get(CURRENECY_USD), is(0L));
                assertTrue(profile.getPositions().isEmpty());
                assertTrue(profile.fetchIndexedOrders().isEmpty());
            });


            // total balance remains the same
            final TotalCurrencyBalanceReportResult totalBal2 = container.totalBalanceReport();
            assertThat(totalBal2.getClientsBalancesSum().get(CURRENECY_USD), is(0L));
            assertThat(totalBal2.getClientsBalancesSum().get(CURRENECY_JPY), is(240_000L));
            assertThat(totalBal2.getFees().get(CURRENECY_USD), is(0L));
            assertThat(totalBal2.getFees().get(CURRENECY_JPY), is(0L));
            assertThat(totalBal2.getOpenInterestLong().get(symbolId), is(0L));
        }
    }

    @Test
    @Timeout(10)
    public void shouldRejectNonPositiveSizeIocBudgetWithoutChangingPendingSize() throws Exception {

        // 50,000 JPY covers 10 lots of BID margin (5,000 each) or 8 lots of ASK margin (6,000 each);
        // one exchange per side, so the resting orders of the two sides do not trade
        final long jpyAmount = 50_000L;
        try (final ExchangeTestContainer container = ExchangeTestContainer.create(getPerformanceConfiguration())) {
            container.addSymbol(SYMBOLSPECFEE_USD_JPY);
            checkNonPositiveSizeIocBudgetRejected(container, UID_1, OrderAction.BID, jpyAmount, 10L, 200L);
        }
        try (final ExchangeTestContainer container = ExchangeTestContainer.create(getPerformanceConfiguration())) {
            container.addSymbol(SYMBOLSPECFEE_USD_JPY);
            checkNonPositiveSizeIocBudgetRejected(container, UID_1, OrderAction.ASK, jpyAmount, 8L, 200L);
        }
    }

    private void checkNonPositiveSizeIocBudgetRejected(ExchangeTestContainer container, UUID uid, OrderAction action,
                                                       long jpyAmount, long maxLots, long firstOrderId) throws Exception {
        container.createUserWithMoney(uid, CURRENECY_JPY, jpyAmount);
        final long price = 10770L;
        final long reservePrice = action == OrderAction.BID ? price : 0L;

        // a resting GTC of 2 lots: the pending size the rejected orders must not change
        container.submitCommandSync(ApiPlaceOrder.builder().uid(uid).orderId(TestConstants.orderIdOf(firstOrderId))
                .price(price).reservePrice(reservePrice).size(2L).action(action).orderType(GTC).symbol(symbolId).build(),
                CommandResultCode.SUCCESS);

        // without the size check a size of -5 held -5 lots, and nothing released them
        for (long size : new long[]{-5L, 0L}) {
            container.submitCommandSync(ApiPlaceOrder.builder().uid(uid).orderId(TestConstants.orderIdOf(firstOrderId + 1))
                    .price(price * 5).reservePrice(action == OrderAction.BID ? price * 5 : 0L).size(size).action(action)
                    .orderType(OrderType.IOC_BUDGET).symbol(symbolId).build(), CommandResultCode.RISK_NSF);
            checkPendingSize(container, uid, action, 2L, jpyAmount);
        }

        // one lot past the margin is still refused (with -5 held it would fit)
        container.submitCommandSync(ApiPlaceOrder.builder().uid(uid).orderId(TestConstants.orderIdOf(firstOrderId + 2))
                .price(price).reservePrice(reservePrice).size(maxLots - 1).action(action).orderType(GTC).symbol(symbolId).build(),
                CommandResultCode.RISK_NSF);
        checkPendingSize(container, uid, action, 2L, jpyAmount);

        // up to the margin it is accepted
        container.submitCommandSync(ApiPlaceOrder.builder().uid(uid).orderId(TestConstants.orderIdOf(firstOrderId + 3))
                .price(price).reservePrice(reservePrice).size(maxLots - 2).action(action).orderType(GTC).symbol(symbolId).build(),
                CommandResultCode.SUCCESS);
        checkPendingSize(container, uid, action, maxLots, jpyAmount);
    }

    private void checkPendingSize(ExchangeTestContainer container, UUID uid, OrderAction action,
                                  long pendingSize, long jpyAmount) throws Exception {
        container.validateUserState(uid, profile -> {
            assertThat(profile.getAccounts().get(CURRENECY_JPY), is(jpyAmount));
            assertThat(profile.getPositions().get(symbolId).openVolume, is(0L));
            assertThat(profile.getPositions().get(symbolId).pendingBuySize, is(action == OrderAction.BID ? pendingSize : 0L));
            assertThat(profile.getPositions().get(symbolId).pendingSellSize, is(action == OrderAction.ASK ? pendingSize : 0L));
        });
    }

}
