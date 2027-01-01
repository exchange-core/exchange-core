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

import exchange.core2.core.ExchangeApi;
import exchange.core2.core.common.Order;
import exchange.core2.core.common.api.ApiPlaceOrder;
import exchange.core2.core.common.api.reports.SingleUserReportQuery;
import exchange.core2.core.common.api.reports.SingleUserReportResult;
import exchange.core2.core.common.api.reports.StateHashReportQuery;
import exchange.core2.core.common.api.reports.TotalCurrencyBalanceReportQuery;
import exchange.core2.core.common.config.PerformanceConfiguration;
import exchange.core2.core.common.config.PipelineType;
import exchange.core2.tests.util.ExchangeTestContainer;
import exchange.core2.tests.util.TestConstants;
import org.junit.jupiter.api.DynamicTest;
import org.junit.jupiter.api.TestFactory;

import java.util.Arrays;
import java.util.List;
import java.util.stream.Stream;

import static exchange.core2.core.common.OrderAction.BID;
import static exchange.core2.core.common.OrderType.GTC;
import static exchange.core2.core.common.api.reports.SingleUserReportResult.QueryExecutionStatus.OK;
import static exchange.core2.core.common.api.reports.SingleUserReportResult.QueryExecutionStatus.USER_NOT_FOUND;
import static exchange.core2.core.common.cmd.CommandResultCode.SUCCESS;
import static exchange.core2.tests.util.TestConstants.CURRENECY_XBT;
import static exchange.core2.tests.util.TestConstants.SYMBOLSPEC_ETH_XBT;
import static exchange.core2.tests.util.TestConstants.SYMBOL_EXCHANGE;
import static exchange.core2.tests.util.TestConstants.UID_1;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ResetReportsIntegrationTest {

    private static final long DEPOSIT = 100_000L;
    private static final long HELD = 5_500L; // 5 lots * 110 (reserve price) * 10 (quoteScaleK)

    @TestFactory
    Stream<DynamicTest> resetRestoresInitialReportsAndKeepsReturnedOnes() {
        return Arrays.stream(PipelineType.values())
                .map(type -> DynamicTest.dynamicTest(type.name(), () -> resetRestoresInitialReportsAndKeepsReturnedOnes(type)));
    }

    private static void resetRestoresInitialReportsAndKeepsReturnedOnes(final PipelineType pipelineType) throws Exception {
        final PerformanceConfiguration configuration = PerformanceConfiguration.baseBuilder()
                .pipelineType(pipelineType)
                .matchingEnginesNum(2)
                .riskEnginesNum(3)
                .build();

        try (ExchangeTestContainer container = ExchangeTestContainer.create(configuration)) {
            final ExchangeApi api = container.getApi();
            final var initialHashes = api.processReport(new StateHashReportQuery(), 1).get(3, SECONDS).getHashCodes();
            final var initialTotals = api.processReport(new TotalCurrencyBalanceReportQuery(), 2).get(3, SECONDS);
            assertFalse(initialHashes.isEmpty());

            container.addSymbol(SYMBOLSPEC_ETH_XBT);
            container.createUserWithMoney(UID_1, CURRENECY_XBT, DEPOSIT);
            final ApiPlaceOrder bid = ApiPlaceOrder.builder()
                    .symbol(SYMBOL_EXCHANGE).uid(UID_1).action(BID).orderType(GTC)
                    .orderId(TestConstants.orderIdOf(101)).price(100).reservePrice(110).size(5).build();
            assertEquals(SUCCESS, api.submitCommandAsync(bid).get(3, SECONDS));

            final var fundedUser = api.processReport(new SingleUserReportQuery(UID_1), 3).get(3, SECONDS);
            final var fundedTotals = api.processReport(new TotalCurrencyBalanceReportQuery(), 4).get(3, SECONDS);
            final var fundedHashes = api.processReport(new StateHashReportQuery(), 5).get(3, SECONDS).getHashCodes();
            assertFundedUser(fundedUser, bid);
            assertEquals(HELD, fundedTotals.getOrdersBalances().get(CURRENECY_XBT));
            assertEquals(DEPOSIT - HELD, fundedTotals.getAccountBalances().get(CURRENECY_XBT));
            assertNotEquals(initialHashes, fundedHashes);

            container.resetExchangeCore();

            final var resetUser = api.processReport(new SingleUserReportQuery(UID_1), 6).get(3, SECONDS);
            assertEquals(USER_NOT_FOUND, resetUser.getQueryExecutionStatus());
            assertTrue(resetUser.getOrders().isEmpty());
            assertEquals(initialHashes, api.processReport(new StateHashReportQuery(), 7).get(3, SECONDS).getHashCodes());
            assertEquals(initialTotals, api.processReport(new TotalCurrencyBalanceReportQuery(), 8).get(3, SECONDS));

            // the reports returned before the reset still describe the funded state
            assertFundedUser(fundedUser, bid);
            assertEquals(HELD, fundedTotals.getOrdersBalances().get(CURRENECY_XBT));
            assertEquals(DEPOSIT - HELD, fundedTotals.getAccountBalances().get(CURRENECY_XBT));
        }
    }

    private static void assertFundedUser(final SingleUserReportResult report, final ApiPlaceOrder bid) {
        assertEquals(OK, report.getQueryExecutionStatus());
        assertEquals(DEPOSIT - HELD, report.getAccounts().get(CURRENECY_XBT));
        assertEquals(1, report.getOrders().size());
        final List<Order> orders = report.getOrders().get(SYMBOL_EXCHANGE);
        assertEquals(1, orders.size());
        final Order order = orders.get(0);
        assertEquals(bid.orderId, order.getOrderId());
        assertEquals(bid.price, order.getPrice());
        assertEquals(bid.reservePrice, order.getReserveBidPrice());
        assertEquals(bid.size, order.getSize());
        assertEquals(0, order.getFilled());
    }
}
