/*
 * Copyright 2026 Maksim Zheravin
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

import exchange.core2.core.common.api.ApiAddUser;
import exchange.core2.core.common.api.ApiAdjustUserBalance;
import exchange.core2.core.common.api.binary.BatchAddAccountsCommand;
import exchange.core2.core.common.api.reports.TotalCurrencyBalanceReportResult;
import exchange.core2.core.common.config.PerformanceConfiguration;
import exchange.core2.tests.util.ExchangeTestContainer;
import org.eclipse.collections.impl.map.mutable.primitive.IntLongHashMap;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.List;
import java.util.Map;

import static exchange.core2.core.common.cmd.CommandResultCode.SUCCESS;
import static exchange.core2.core.common.cmd.CommandResultCode.USER_MGMT_ACCOUNT_BALANCE_ADJUSTMENT_ALREADY_APPLIED_MANY;
import static exchange.core2.core.common.cmd.CommandResultCode.USER_MGMT_ACCOUNT_BALANCE_ADJUSTMENT_ALREADY_APPLIED_SAME;
import static exchange.core2.tests.util.TestConstants.CURRENECY_GBP;
import static exchange.core2.tests.util.TestConstants.CURRENECY_USD;
import static exchange.core2.tests.util.TestConstants.UID_1;
import static exchange.core2.tests.util.TestConstants.UID_2;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.junit.jupiter.api.Assertions.assertEquals;

public final class BatchAddAccountsMultiCurrencyIntegrationTest {

    @Test
    @Timeout(30)
    void batchCreditsEveryCurrencyWhenHigherCodeIsIteratedFirst() throws Exception {
        for (final int shards : List.of(1, 2)) {
            final PerformanceConfiguration cfg = PerformanceConfiguration.baseBuilder().riskEnginesNum(shards).build();
            try (ExchangeTestContainer container = ExchangeTestContainer.create(cfg)) {
                final IntLongHashMap funding = IntLongHashMap.newWithKeysValues(CURRENECY_GBP, 100L, CURRENECY_USD, 200L);
                assertEquals(CURRENECY_USD, funding.keySet().toArray()[0],
                        "the higher currency code should be visited first");

                assertEquals(SUCCESS, container.getApi()
                        .submitBinaryDataAsync(new BatchAddAccountsCommand(Map.of(UID_1, funding)))
                        .get(5, SECONDS));

                final IntLongHashMap accounts = container.getUserProfile(UID_1).getAccounts();
                assertEquals(200L, accounts.get(CURRENECY_USD));
                assertEquals(100L, accounts.get(CURRENECY_GBP));
                assertEquals(2, accounts.size());

                final TotalCurrencyBalanceReportResult totals = container.totalBalanceReport();
                assertEquals(200L, totals.getAccountBalances().get(CURRENECY_USD));
                assertEquals(100L, totals.getAccountBalances().get(CURRENECY_GBP));
                assertEquals(-200L, totals.getAdjustments().get(CURRENECY_USD));
                assertEquals(-100L, totals.getAdjustments().get(CURRENECY_GBP));
            }
        }
    }

    @Test
    @Timeout(30)
    void ordinaryBalanceAdjustmentsKeepDuplicateTransactionProtection() throws Exception {
        final PerformanceConfiguration cfg = PerformanceConfiguration.baseBuilder().riskEnginesNum(1).build();
        try (ExchangeTestContainer container = ExchangeTestContainer.create(cfg)) {
            assertEquals(SUCCESS, container.getApi()
                    .submitCommandAsync(ApiAddUser.builder().uid(UID_2).build()).get(5, SECONDS));
            assertEquals(SUCCESS, container.getApi().submitCommandAsync(ApiAdjustUserBalance.builder()
                    .uid(UID_2).currency(CURRENECY_USD).amount(300L).transactionId(5L).build()).get(5, SECONDS));
            assertEquals(USER_MGMT_ACCOUNT_BALANCE_ADJUSTMENT_ALREADY_APPLIED_SAME,
                    container.getApi().submitCommandAsync(ApiAdjustUserBalance.builder()
                            .uid(UID_2).currency(CURRENECY_USD).amount(300L).transactionId(5L).build()).get(5, SECONDS));
            assertEquals(USER_MGMT_ACCOUNT_BALANCE_ADJUSTMENT_ALREADY_APPLIED_MANY,
                    container.getApi().submitCommandAsync(ApiAdjustUserBalance.builder()
                            .uid(UID_2).currency(CURRENECY_USD).amount(50L).transactionId(4L).build()).get(5, SECONDS));
            assertEquals(300L, container.getUserProfile(UID_2).getAccounts().get(CURRENECY_USD));
        }
    }
}
