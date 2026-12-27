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
import exchange.core2.core.common.api.ApiPlaceOrder;
import exchange.core2.core.common.api.ApiReduceOrder;
import exchange.core2.core.common.api.reports.StateHashReportQuery;
import exchange.core2.core.common.api.reports.StateHashReportResult;
import exchange.core2.core.common.config.PerformanceConfiguration;
import exchange.core2.core.common.config.PipelineType;
import exchange.core2.tests.util.ExchangeTestContainer;
import org.junit.jupiter.api.DynamicTest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestFactory;
import org.junit.jupiter.api.Timeout;

import java.util.Arrays;
import java.util.stream.Stream;

import static exchange.core2.core.common.OrderAction.ASK;
import static exchange.core2.core.common.OrderType.GTC;
import static exchange.core2.core.common.api.reports.StateHashReportResult.SubmoduleType.RISK_LAST_PRICE_CACHE;
import static exchange.core2.core.common.cmd.CommandResultCode.SUCCESS;
import static exchange.core2.tests.util.TestConstants.CURRENECY_USD;
import static exchange.core2.tests.util.TestConstants.SYMBOLSPEC_EUR_USD;
import static exchange.core2.tests.util.TestConstants.SYMBOL_MARGIN;
import static exchange.core2.tests.util.TestConstants.UID_1;
import static exchange.core2.tests.util.TestConstants.orderIdOf;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;

class OrderBookDepthIntegrationTest {

    @Test
    @Timeout(30)
    void zeroDepthRequestDoesNotClearKnownPrices() throws Exception {
        for (PipelineType type : PipelineType.values()) {
            final var config = PerformanceConfiguration.baseBuilder().pipelineType(type).build();
            try (ExchangeTestContainer container = ExchangeTestContainer.create(config)) {
                container.addSymbol(SYMBOLSPEC_EUR_USD);
                container.createUserWithMoney(UID_1, CURRENECY_USD, 100_000);
                final ExchangeApi api = container.getApi();

                final int noPrices = priceCacheHash(api, 1);
                assertEquals(0, api.requestOrderBookAsync(SYMBOL_MARGIN, -1).get(5, SECONDS).askSize);
                final int emptyBook = priceCacheHash(api, 2);
                assertNotEquals(noPrices, emptyBook);

                assertEquals(SUCCESS, api.submitCommandAsync(ApiPlaceOrder.builder()
                        .symbol(SYMBOL_MARGIN).uid(UID_1).action(ASK).orderType(GTC)
                        .orderId(orderIdOf(101)).price(1600).size(1).build()).get(5, SECONDS));
                assertEquals(1600, api.requestOrderBookAsync(SYMBOL_MARGIN, 1).get(5, SECONDS).askPrices[0]);
                final int withAsk = priceCacheHash(api, 3);
                assertNotEquals(emptyBook, withAsk);

                final var snapshot = api.requestOrderBookAsync(SYMBOL_MARGIN, 0).get(5, SECONDS);
                assertEquals(0, snapshot.askSize);
                assertEquals(0, snapshot.bidSize);
                assertEquals(withAsk, priceCacheHash(api, 4), type.name());
            }
        }
    }

    @TestFactory
    Stream<DynamicTest> automaticRefreshRespectsDepth() {
        return Arrays.stream(PipelineType.values()).flatMap(type -> Stream.of(0, 1)
                .map(depth -> DynamicTest.dynamicTest(type + " depth " + depth, () -> checkRefresh(type, depth))));
    }

    private static void checkRefresh(PipelineType type, int depth) throws Exception {
        final var config = PerformanceConfiguration.baseBuilder().pipelineType(type)
                .sendL2ForEveryCmd(true).l2RefreshDepth(depth).build();
        try (ExchangeTestContainer container = ExchangeTestContainer.create(config)) {
            container.addSymbol(SYMBOLSPEC_EUR_USD);
            container.createUserWithMoney(UID_1, CURRENECY_USD, 100_000);
            final ExchangeApi api = container.getApi();
            final var orderId = orderIdOf(101);
            assertEquals(SUCCESS, api.submitCommandAsync(ApiPlaceOrder.builder()
                    .symbol(SYMBOL_MARGIN).uid(UID_1).action(ASK).orderType(GTC)
                    .orderId(orderId).price(1600).size(2).build()).get(5, SECONDS));
            assertEquals(1600, api.requestOrderBookAsync(SYMBOL_MARGIN, 1).get(5, SECONDS).askPrices[0]);
            final int withAsk = priceCacheHash(api, 1);

            // The first reduction leaves the best ask in place, the second removes it.
            final var reduce = new ApiReduceOrder(orderId, UID_1, SYMBOL_MARGIN, 1);
            final var response = api.submitCommandAsyncFullResponse(reduce).get(5, SECONDS);
            assertEquals(SUCCESS, response.resultCode);
            assertEquals(depth, response.marketData.askSize);
            assertEquals(0, response.marketData.bidSize);
            assertEquals(withAsk, priceCacheHash(api, 2));

            assertEquals(SUCCESS, api.submitCommandAsync(reduce).get(5, SECONDS));
            final int afterRemoval = priceCacheHash(api, 3);
            assertEquals(0, api.requestOrderBookAsync(SYMBOL_MARGIN, 1).get(5, SECONDS).askSize);
            final int emptyBook = priceCacheHash(api, 4);
            assertNotEquals(withAsk, emptyBook);
            assertEquals(depth == 0 ? withAsk : emptyBook, afterRemoval);
        }
    }

    private static int priceCacheHash(ExchangeApi api, int transferId) throws Exception {
        return api.processReport(new StateHashReportQuery(), transferId).get(5, SECONDS)
                .getHashCodes().get(StateHashReportResult.createKey(0, RISK_LAST_PRICE_CACHE));
    }
}
