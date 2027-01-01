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
package exchange.core2.tests.util;

import exchange.core2.core.common.api.ApiCommand;
import exchange.core2.core.common.api.ApiPersistState;
import exchange.core2.core.common.api.reports.TotalCurrencyBalanceReportResult;
import exchange.core2.core.common.cmd.CommandResultCode;
import exchange.core2.core.common.config.InitialStateConfiguration;
import exchange.core2.core.common.config.PerformanceConfiguration;
import exchange.core2.core.common.config.SerializationConfiguration;
import org.hamcrest.core.Is;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.function.Consumer;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.is;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class PersistenceTestsModule {

    private static final Logger log = LoggerFactory.getLogger(PersistenceTestsModule.class);

    public static void persistenceTestImpl(final PerformanceConfiguration performanceConfiguration,
                                           final TestDataParameters testDataParameters,
                                           final int iterations) throws InterruptedException, ExecutionException {
        persistenceTestImpl(performanceConfiguration, testDataParameters, iterations, SerializationConfiguration.DISK_SNAPSHOT_ONLY);
    }

    /** @param serializationConfiguration snapshot-only storage, for example in an isolated directory */
    public static void persistenceTestImpl(final PerformanceConfiguration performanceConfiguration,
                                           final TestDataParameters testDataParameters,
                                           final int iterations,
                                           final SerializationConfiguration serializationConfiguration) throws InterruptedException, ExecutionException {

        for (int iteration = 0; iteration < iterations; iteration++) {

            log.debug(" ----------- persistence test --- iteration {} of {} ----", iteration, iterations);

            final long stateId;
            final int iterationNumber = iteration;

//            long t = System.currentTimeMillis();

            final ExchangeTestContainer.TestDataFutures testDataFutures = ExchangeTestContainer.prepareTestDataAsync(testDataParameters, iteration);

            final String exchangeId = String.format("%012X", System.currentTimeMillis());
            final InitialStateConfiguration firstStartConfig = InitialStateConfiguration.cleanStart(exchangeId);

            final long originalPrefillStateHash;
            final float originalPerfMt;
            final TotalCurrencyBalanceReportResult originalFinalBalances;

            try (final ExchangeTestContainer container = ExchangeTestContainer.create(performanceConfiguration, firstStartConfig, serializationConfiguration)) {

                container.loadSymbolsUsersAndPrefillOrders(testDataFutures);

                log.info("Creating snapshot...");
                stateId = System.currentTimeMillis() * 1000 + iteration;
                final ApiPersistState apiPersistState = ApiPersistState.builder().dumpId(stateId).build();
                try (ExecutionTime ignore = new ExecutionTime(t -> log.debug("Snapshot {} created in {}", stateId, t))) {
                    final CommandResultCode resultCode = container.getApi().submitCommandAsync(apiPersistState).get();
                    assertThat(resultCode, Is.is(CommandResultCode.SUCCESS));
                }

                log.info("Requesting state hash...");
                originalPrefillStateHash = container.requestStateHash();

                log.info("Benchmarking original state...");

                originalPerfMt = container.executeTestingThreadPerfMtps(() -> {
                    final List<ApiCommand> apiCommandsBenchmark = testDataFutures.genResult.get().getApiCommandsBenchmark().join();
                    container.getApi().submitCommandsSync(apiCommandsBenchmark);
                    return apiCommandsBenchmark.size();
                });

                // both reports are requested outside the timed sections
                originalFinalBalances = container.totalBalanceReport();
                assertTrue(originalFinalBalances.isGlobalBalancesAllZero(), () -> "original run, iteration " + iterationNumber);

                log.info("{}. original throughput: {} MT/s", iteration, String.format("%.3f", originalPerfMt));
            }


            System.gc();
            Thread.sleep(200);

            final InitialStateConfiguration fromSnapshotConfig = InitialStateConfiguration.fromSnapshotOnly(exchangeId, stateId, 0);

            log.debug("Creating new exchange from persisted state...");
            final long tLoad = System.currentTimeMillis();
            try (final ExchangeTestContainer recreatedContainer = ExchangeTestContainer.create(performanceConfiguration, fromSnapshotConfig, serializationConfiguration)) {

                // simple sync query in order to wait until core is started to respond
                recreatedContainer.totalBalanceReport();

                float loadTimeSec = (float) (System.currentTimeMillis() - tLoad) / 1000.0f;
                log.debug("Load+start time: {}s", String.format("%.3f", loadTimeSec));

                log.info("Requesting state hash...");
                final long restoredPrefillStateHash = recreatedContainer.requestStateHash();
                assertThat(restoredPrefillStateHash, is(originalPrefillStateHash));

                assertTrue(recreatedContainer.totalBalanceReport().isGlobalBalancesAllZero());
                log.info("Restored snapshot is valid, benchmarking original state...");

                final float perfMt = recreatedContainer.executeTestingThreadPerfMtps(() -> {
                    final List<ApiCommand> apiCommandsBenchmark = testDataFutures.genResult.get().getApiCommandsBenchmark().join();
                    recreatedContainer.getApi().submitCommandsSync(apiCommandsBenchmark);
                    return apiCommandsBenchmark.size();
                });

                final TotalCurrencyBalanceReportResult restoredFinalBalances = recreatedContainer.totalBalanceReport();
                assertTrue(restoredFinalBalances.isGlobalBalancesAllZero(), () -> "restored run, iteration " + iterationNumber);
                assertEquals(originalFinalBalances, restoredFinalBalances, () -> "final balances differ, iteration " + iterationNumber);

                final float perfRatioPerc = perfMt / originalPerfMt * 100f;
                log.info("{}. restored throughput: {} MT/s ({}%)", iteration, String.format("%.3f", perfMt), String.format("%.1f", perfRatioPerc));
            }

            System.gc();
            Thread.sleep(200);
        }

    }


    private static final Consumer<? super Object> IGNORING_CONSUMER = x -> {
    };

}
