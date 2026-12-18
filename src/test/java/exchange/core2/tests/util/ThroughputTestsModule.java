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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import exchange.core2.core.common.config.InitialStateConfiguration;
import exchange.core2.core.common.config.PerformanceConfiguration;
import exchange.core2.core.common.config.SerializationConfiguration;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.stream.IntStream;

public class ThroughputTestsModule {

    private static final Logger log = LoggerFactory.getLogger(ThroughputTestsModule.class);

    private static final boolean VERIFY_EVERY_ITERATION =
            Boolean.parseBoolean(System.getProperty("perf.verify.everyIteration", "true"));

    public static void throughputTestImpl(final PerformanceConfiguration performanceCfg,
                                          final TestDataParameters testDataParameters,
                                          final InitialStateConfiguration initialStateCfg,
                                          final SerializationConfiguration serializationCfg,
                                          final int iterations) {

        final ExchangeTestContainer.TestDataFutures testDataFutures = ExchangeTestContainer.prepareTestDataAsync(testDataParameters, 1);

        try (final ExchangeTestContainer container = ExchangeTestContainer.create(performanceCfg, initialStateCfg, serializationCfg)) {

            final float avgMt = container.executeTestingThread(
                    () -> (float) IntStream.range(0, iterations)
                            .mapToObj(j -> {
                                container.loadSymbolsUsersAndPrefillOrdersNoLog(testDataFutures);

                                // collect the prefill garbage now, so that no young pause falls into the measured phase
                                if (!LatencyTestsModule.isEpsilonGc()) {
                                    System.gc();
                                }

                                final float perfMt = container.benchmarkMtps(testDataFutures.getGenResult().join().apiCommandsBenchmark.join());
                                log.info("{}. {} MT/s", j, String.format("%.3f", perfMt));

                                if (VERIFY_EVERY_ITERATION || j == 0 || j == iterations - 1) {
                                    assertTrue(container.totalBalanceReport().isGlobalBalancesAllZero());

                                    // Check the final L2 order book for each symbol.
                                    testDataFutures.coreSymbolSpecifications.join().forEach(
                                            symbol -> assertEquals(
                                                    testDataFutures.getGenResult().join().getGenResults().get(symbol.symbolId).getFinalOrderBookSnapshot(),
                                                    container.requestCurrentOrderBook(symbol.symbolId)));
                                }

                                // TODO compare matcher events, per-account balances and positions.

                                container.resetExchangeCore();

                                if (!LatencyTestsModule.isEpsilonGc()) {
                                    System.gc();
                                }

                                return perfMt;
                            })
                            .mapToDouble(x -> x)
                            .average().orElse(0));

            log.info("Average: {} MT/s", avgMt);
        }
    }

}
