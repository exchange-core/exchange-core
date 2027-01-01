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

import exchange.core2.core.common.BalanceAdjustmentType;
import exchange.core2.core.common.api.ApiAddUser;
import exchange.core2.core.common.api.ApiAdjustUserBalance;
import exchange.core2.core.common.cmd.CommandResultCode;
import exchange.core2.core.common.config.PerformanceConfiguration;
import exchange.core2.core.common.config.PipelineType;
import exchange.core2.tests.util.ExchangeTestContainer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import static exchange.core2.core.common.BalanceAdjustmentType.ADJUSTMENT;
import static exchange.core2.core.common.BalanceAdjustmentType.SUSPEND;
import static exchange.core2.core.common.cmd.CommandResultCode.SUCCESS;
import static exchange.core2.core.common.cmd.CommandResultCode.USER_MGMT_ACCOUNT_BALANCE_ADJUSTMENT_ALREADY_APPLIED_SAME;
import static exchange.core2.core.common.cmd.CommandResultCode.USER_MGMT_ACCOUNT_BALANCE_ADJUSTMENT_NSF;
import static exchange.core2.tests.util.TestConstants.CURRENECY_USD;
import static exchange.core2.tests.util.TestConstants.UID_1;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.junit.jupiter.api.Assertions.assertEquals;

public final class SuspendedFundsIntegrationTest {

    @Test
    @Timeout(60)
    void suspendedFundsStayInTheReportThroughDuplicatesAndRetries() throws Exception {
        for (final PipelineType pipelineType : PipelineType.values()) {
            final PerformanceConfiguration cfg = PerformanceConfiguration.baseBuilder().pipelineType(pipelineType).build();
            try (ExchangeTestContainer container = ExchangeTestContainer.create(cfg)) {
                assertEquals(SUCCESS, container.getApi()
                        .submitCommandAsync(ApiAddUser.builder().uid(UID_1).build()).get(5, SECONDS), pipelineType.name());

                adjust(container, 1_000L, 1L, ADJUSTMENT, SUCCESS);
                assertBalances(container, 1_000L, 0L, pipelineType + " after deposit");

                adjust(container, -400L, 2L, SUSPEND, SUCCESS);
                assertBalances(container, 600L, 400L, pipelineType + " after suspend");

                adjust(container, -400L, 2L, SUSPEND, USER_MGMT_ACCOUNT_BALANCE_ADJUSTMENT_ALREADY_APPLIED_SAME);
                assertBalances(container, 600L, 400L, pipelineType + " after duplicate");

                adjust(container, -601L, 3L, SUSPEND, USER_MGMT_ACCOUNT_BALANCE_ADJUSTMENT_NSF);
                assertBalances(container, 600L, 400L, pipelineType + " after rejected suspend");

                // the rejected command did not use up transaction id 3
                adjust(container, 400L, 3L, SUSPEND, SUCCESS);
                assertBalances(container, 1_000L, 0L, pipelineType + " after release");
            }
        }
    }

    private static void adjust(final ExchangeTestContainer container,
                               final long amount,
                               final long transactionId,
                               final BalanceAdjustmentType type,
                               final CommandResultCode expected) throws Exception {
        final ApiAdjustUserBalance command = ApiAdjustUserBalance.builder()
                .uid(UID_1)
                .currency(CURRENECY_USD)
                .amount(amount)
                .transactionId(transactionId)
                .adjustmentType(type)
                .build();
        assertEquals(expected, container.getApi().submitCommandAsync(command).get(5, SECONDS),
                type + " " + amount + " id " + transactionId);
    }

    private static void assertBalances(final ExchangeTestContainer container,
                                       final long account,
                                       final long suspended,
                                       final String step) throws Exception {
        assertEquals(account, container.getUserProfile(UID_1).getAccounts().get(CURRENECY_USD), step);

        final var totals = container.totalBalanceReport();
        assertEquals(account, totals.getAccountBalances().get(CURRENECY_USD), step);
        assertEquals(suspended, totals.getSuspends().get(CURRENECY_USD), step);
        assertEquals(-1_000L, totals.getAdjustments().get(CURRENECY_USD), step);
        assertEquals(0L, totals.getFees().get(CURRENECY_USD), step);
        assertEquals(0L, totals.getOrdersBalances().get(CURRENECY_USD), step);
        assertEquals(1_000L, totals.getClientsBalancesSum().get(CURRENECY_USD), step);
        assertEquals(0L, totals.getGlobalBalancesSum().get(CURRENECY_USD), step);
    }
}
