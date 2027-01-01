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
package exchange.core2.tests.integration;

import exchange.core2.core.ExchangeApi;
import exchange.core2.core.common.api.ApiAddUser;
import exchange.core2.core.common.api.ApiAdjustUserBalance;
import exchange.core2.core.common.api.reports.SingleUserReportQuery;
import exchange.core2.core.common.api.reports.SingleUserReportResult;
import exchange.core2.core.common.api.reports.TotalCurrencyBalanceReportQuery;
import exchange.core2.core.common.api.reports.TotalCurrencyBalanceReportResult;
import exchange.core2.core.common.cmd.CommandResultCode;
import exchange.core2.core.common.config.PerformanceConfiguration;
import exchange.core2.core.common.config.PipelineType;
import exchange.core2.tests.util.ExchangeTestContainer;
import org.junit.jupiter.api.DynamicTest;
import org.junit.jupiter.api.TestFactory;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.stream.Stream;

import static exchange.core2.tests.util.TestConstants.CURRENECY_USD;
import static exchange.core2.tests.util.TestConstants.UID_1;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;

/**
 * A client can queue many writes and reports before it reads any future. Each report must keep the values of the
 * commands that preceded its own query, also after the ring buffer slots have been reused.
 */
class ReportValuesAcrossRingReuseIntegrationTest {

    private static final int ITERATIONS = 64;

    @TestFactory
    Stream<DynamicTest> queuedReportsKeepTheirOwnValues() {
        return Arrays.stream(PipelineType.values())
                .map(type -> DynamicTest.dynamicTest(type.name(), () ->
                        assertTimeoutPreemptively(Duration.ofSeconds(30),
                                () -> queuedReportsKeepTheirOwnValues(type))));
    }

    private static void queuedReportsKeepTheirOwnValues(final PipelineType pipelineType) throws Exception {
        final PerformanceConfiguration configuration = PerformanceConfiguration.baseBuilder()
                .pipelineType(pipelineType)
                .ringBufferSize(32)
                .msgsInGroupLimit(4)
                .matchingEnginesNum(2)
                .riskEnginesNum(2)
                .build();

        try (ExchangeTestContainer container = ExchangeTestContainer.create(configuration)) {
            final ExchangeApi api = container.getApi();
            assertEquals(CommandResultCode.SUCCESS,
                    api.submitCommandAsync(ApiAddUser.builder().uid(UID_1).build()).get(3, SECONDS));

            final List<CompletableFuture<CommandResultCode>> writes = new ArrayList<>();
            final List<CompletableFuture<SingleUserReportResult>> users = new ArrayList<>();
            final List<CompletableFuture<TotalCurrencyBalanceReportResult>> totals = new ArrayList<>();
            // nothing is read inside the loop, so the publisher wraps the ring several times
            for (int i = 1; i <= ITERATIONS; i++) {
                writes.add(api.submitCommandAsync(new ApiAdjustUserBalance(UID_1, CURRENECY_USD, 1, i)));
                users.add(api.processReport(new SingleUserReportQuery(UID_1), 2 * i));
                totals.add(api.processReport(new TotalCurrencyBalanceReportQuery(), 2 * i + 1));
            }

            // read in reverse order, so the oldest results are read after the newest have been produced
            for (int i = ITERATIONS; i >= 1; i--) {
                final int n = i;
                assertEquals(CommandResultCode.SUCCESS, writes.get(i - 1).get(5, SECONDS), () -> "write " + n);
                assertEquals(i, users.get(i - 1).get(5, SECONDS).getAccounts().get(CURRENECY_USD), () -> "user report " + n);
                assertEquals(i, totals.get(i - 1).get(5, SECONDS).getAccountBalances().get(CURRENECY_USD), () -> "total report " + n);
            }
        }
    }
}
