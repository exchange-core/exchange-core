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

import exchange.core2.core.common.api.binary.BatchAddAccountsCommand;
import exchange.core2.core.common.cmd.CommandResultCode;
import exchange.core2.core.common.config.PerformanceConfiguration;
import exchange.core2.core.processors.RiskEngine;
import exchange.core2.tests.util.ExchangeTestContainer;
import exchange.core2.tests.util.TestConstants;
import org.eclipse.collections.impl.map.mutable.primitive.IntLongHashMap;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

import static exchange.core2.tests.util.TestConstants.CURRENECY_EUR;
import static exchange.core2.tests.util.TestConstants.CURRENECY_USD;
import static exchange.core2.tests.util.TestConstants.UID_1;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.junit.jupiter.api.Assertions.assertEquals;

public final class BatchAddAccountsIntegrationTest {

    @Test
    @Timeout(30)
    void singleUserBatchIsCreditedOnceWithOneAndMultipleRiskEngines() throws Exception {
        for (final int shards : List.of(1, 2, 3)) {
            final PerformanceConfiguration cfg = PerformanceConfiguration.baseBuilder().riskEnginesNum(shards).build();
            try (ExchangeTestContainer container = ExchangeTestContainer.create(cfg)) {
                final IntLongHashMap balances = IntLongHashMap.newWithKeysValues(CURRENECY_USD, 100L);
                assertEquals(CommandResultCode.SUCCESS, container.getApi()
                        .submitBinaryDataAsync(new BatchAddAccountsCommand(Map.of(UID_1, balances))).get(5, SECONDS));

                assertEquals(100L, container.getUserProfile(UID_1).getAccounts().get(CURRENECY_USD), "shards=" + shards);
                final var totals = container.totalBalanceReport();
                assertEquals(100L, totals.getAccountBalances().get(CURRENECY_USD), "shards=" + shards);
                assertEquals(-100L, totals.getAdjustments().get(CURRENECY_USD), "shards=" + shards);
            }
        }
    }

    @Test
    @Timeout(30)
    void batchSpanningRiskShardsCreditsEachUserOnceAndKeepsExistingUsers() throws Exception {
        for (final int shards : List.of(2, 3)) {
            final List<UUID> users = usersAcrossShards(shards, 3);
            final UUID existingUser = users.get(0);
            final UUID secondUser = users.get(1);
            final UUID thirdUser = users.get(2);
            final UUID newUser = TestConstants.uidOf(9_999_001L);

            final Map<UUID, IntLongHashMap> firstBatch = new HashMap<>();
            firstBatch.put(existingUser, IntLongHashMap.newWithKeysValues(CURRENECY_USD, 100L));
            firstBatch.put(secondUser, IntLongHashMap.newWithKeysValues(CURRENECY_USD, 200L, CURRENECY_EUR, 50L));
            firstBatch.put(thirdUser, IntLongHashMap.newWithKeysValues(CURRENECY_USD, 300L));

            try (ExchangeTestContainer container = ExchangeTestContainer.create(
                    PerformanceConfiguration.baseBuilder().riskEnginesNum(shards).build())) {
                assertEquals(CommandResultCode.SUCCESS, container.getApi()
                        .submitBinaryDataAsync(new BatchAddAccountsCommand(firstBatch)).get(5, SECONDS));

                assertEquals(100L, container.getUserProfile(existingUser).getAccounts().get(CURRENECY_USD), "shards=" + shards);
                assertEquals(200L, container.getUserProfile(secondUser).getAccounts().get(CURRENECY_USD), "shards=" + shards);
                assertEquals(50L, container.getUserProfile(secondUser).getAccounts().get(CURRENECY_EUR), "shards=" + shards);
                assertEquals(300L, container.getUserProfile(thirdUser).getAccounts().get(CURRENECY_USD), "shards=" + shards);

                var totals = container.totalBalanceReport();
                assertEquals(600L, totals.getAccountBalances().get(CURRENECY_USD), "shards=" + shards);
                assertEquals(50L, totals.getAccountBalances().get(CURRENECY_EUR), "shards=" + shards);
                assertEquals(-600L, totals.getAdjustments().get(CURRENECY_USD), "shards=" + shards);
                assertEquals(-50L, totals.getAdjustments().get(CURRENECY_EUR), "shards=" + shards);

                final Map<UUID, IntLongHashMap> secondBatch = new HashMap<>();
                secondBatch.put(existingUser, IntLongHashMap.newWithKeysValues(CURRENECY_USD, 999L));
                secondBatch.put(newUser, IntLongHashMap.newWithKeysValues(CURRENECY_USD, 700L));
                assertEquals(CommandResultCode.SUCCESS, container.getApi()
                        .submitBinaryDataAsync(new BatchAddAccountsCommand(secondBatch)).get(5, SECONDS));

                assertEquals(100L, container.getUserProfile(existingUser).getAccounts().get(CURRENECY_USD), "shards=" + shards);
                assertEquals(700L, container.getUserProfile(newUser).getAccounts().get(CURRENECY_USD), "shards=" + shards);

                totals = container.totalBalanceReport();
                assertEquals(1300L, totals.getAccountBalances().get(CURRENECY_USD), "shards=" + shards);
                assertEquals(50L, totals.getAccountBalances().get(CURRENECY_EUR), "shards=" + shards);
                assertEquals(-1300L, totals.getAdjustments().get(CURRENECY_USD), "shards=" + shards);
                assertEquals(-50L, totals.getAdjustments().get(CURRENECY_EUR), "shards=" + shards);
            }
        }
    }

    private static List<UUID> usersAcrossShards(final int shards, final int count) {
        final List<UUID> users = new ArrayList<>(count);
        final Set<Integer> shardIds = new HashSet<>();
        for (long n = 20_000; users.size() < count; n++) {
            final UUID uid = TestConstants.uidOf(n);
            final int shard = RiskEngine.uidShardForCount(uid.getMostSignificantBits(), uid.getLeastSignificantBits(), shards);
            if (users.size() < shards) {
                if (shardIds.add(shard)) {
                    users.add(uid);
                }
            } else {
                users.add(uid);
            }
        }
        return users;
    }
}
