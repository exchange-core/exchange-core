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
package exchange.core2.tests.perf;

import exchange.core2.core.common.config.InitialStateConfiguration;
import exchange.core2.core.common.config.PerformanceConfiguration;
import exchange.core2.core.common.config.SerializationConfiguration;
import exchange.core2.tests.util.TestDataParameters;
import org.junit.jupiter.api.Test;

import static exchange.core2.tests.util.LatencyTestsModule.latencyTestImpl;

/**
 * Samples latency from scheduled command submission to the result callback across increasing offered rates.
 */
public final class PerfLatency {

    /**
     * Single-symbol margin latency test.
     * - 1K users with 2K currency accounts
     * - 1K limit orders targeted for prefill
     * - 3M benchmark commands per offered rate, 16 warmup cycles
     * - 1 RE / 1 ME
     */
    @Test
    public void testLatencyMargin() {
        latencyTestImpl(
                PerformanceConfiguration.latencyPerformanceBuilder()
                        .ringBufferSize(2 * 1024)
                        .matchingEnginesNum(1)
                        .riskEnginesNum(1)
                        .msgsInGroupLimit(256)
                        .build(),
                TestDataParameters.singlePairMarginBuilder().build(),
                InitialStateConfiguration.CLEAN_TEST,
                SerializationConfiguration.DEFAULT,
                16);
    }

    /**
     * Margin latency at high rates, the latency-throughput profile: one symbol of equal load per matching engine shard
     * (four). Every order has its own arrival time; the publisher sends the orders that have arrived by now encoded in
     * one batch, at most 32.
     * - 1K users with 2K currency accounts
     * - 1K limit orders targeted for prefill
     * - 3M benchmark commands per offered rate from 1M to 30M, 16 warmup cycles
     * - 1 RE / 4 ME
     * {@code -Dperf.latency.batch}, {@code -Dperf.latency.ring}, {@code -Dperf.latency.groupLimit},
     * {@code -Dperf.latency.groupNs}, {@code -Dperf.latency.me} (shards and symbols), {@code -Dperf.latency.re} and
     * {@code -Dperf.latency.tx} override the profile for experiments.
     * <p>
     * Quick run, about 40 s instead of 5 min for 1M to 30M in 0.1M steps: {@code -Dperf.latency.refine=true
     * -Dperf.latency.gcPauseMs=50 -Dperf.latency.warmupRate=1000000,10000000,24000000}. It finds the limit in 0.1M steps
     * too. On an EPYC 9R05 both gave the same limit on average (6 JVMs each), and medians within 17% up to 23M/s.
     * Compare limits only between runs with the same {@code perf.latency.tx}: 12M commands per rate gave about 1M/s less
     * than 3M.
     */
    @Test
    public void testLatencyThroughput() {
        latencyAtHighRates(PerformanceConfiguration.latencyThroughputPerformanceBuilder());
    }

    /**
     * As {@link #testLatencyThroughput()} with the balanced profile: 1 RE / 3 ME, three symbols of equal load. Give it
     * six CPUs of one L3 cache with {@code -Daffinity.reserved}, for example {@code fc0} for CPUs 6 to 11.
     */
    @Test
    public void testLatencyBalanced() {
        latencyAtHighRates(PerformanceConfiguration.balancedPerformanceBuilder());
    }

    private static void latencyAtHighRates(final PerformanceConfiguration.PerformanceConfigurationBuilder cfg) {
        final Integer ring = Integer.getInteger("perf.latency.ring");
        if (ring != null) {
            cfg.ringBufferSize(ring);
        }
        final Integer groupLimit = Integer.getInteger("perf.latency.groupLimit");
        if (groupLimit != null) {
            cfg.msgsInGroupLimit(groupLimit);
        }
        final Integer groupNs = Integer.getInteger("perf.latency.groupNs");
        if (groupNs != null) {
            cfg.maxGroupDurationNs(groupNs);
        }
        final Integer shards = Integer.getInteger("perf.latency.me");
        if (shards != null) {
            cfg.matchingEnginesNum(shards);
        }
        final Integer riskShards = Integer.getInteger("perf.latency.re");
        if (riskShards != null) {
            cfg.riskEnginesNum(riskShards);
        }
        final PerformanceConfiguration perfCfg = cfg.build();
        latencyTestImpl(
                perfCfg,
                TestDataParameters.singlePairMarginBuilder()
                        // one symbol per matching engine shard
                        .numSymbols(perfCfg.getMatchingEnginesNum())
                        .uniformSymbols(true)
                        .totalTransactionsNumber(Integer.getInteger("perf.latency.tx", 3_000_000))
                        .build(),
                InitialStateConfiguration.CLEAN_TEST,
                SerializationConfiguration.DEFAULT,
                16,
                new int[]{1_000_000, 2_000_000, 4_000_000, 6_000_000, 8_000_000, 10_000_000, 12_000_000, 14_000_000,
                        16_000_000, 18_000_000, 20_000_000, 21_000_000, 22_000_000, 23_000_000, 24_000_000, 24_500_000,
                        25_000_000, 25_500_000, 26_000_000, 26_500_000, 27_000_000, 27_500_000, 28_000_000, 29_000_000,
                        30_000_000},
                32);
    }

    /**
     * Single-symbol spot latency test.
     * - 1K users with 2K currency accounts
     * - 1K limit orders targeted for prefill
     * - 3M benchmark commands per offered rate, 16 warmup cycles
     * - 1 RE / 1 ME
     */
    @Test
    public void testLatencyExchange() {
        latencyTestImpl(
                PerformanceConfiguration.latencyPerformanceBuilder()
                        .ringBufferSize(2 * 1024)
                        .matchingEnginesNum(1)
                        .riskEnginesNum(1)
                        .msgsInGroupLimit(256)
                        .build(),
                TestDataParameters.singlePairExchangeBuilder().build(),
                InitialStateConfiguration.CLEAN_TEST,
                SerializationConfiguration.DEFAULT,
                16);
    }

    /**
     * Medium latency test.
     * - About 1M generated users with 3.3M currency accounts
     * - 1M limit orders targeted for prefill across 10K symbols
     * - 3M benchmark commands per offered rate, 8 warmup cycles
     * - Reference load of 1M commands/s with a p99.99 goal below 1 ms
     * - 2 RE / 4 ME
     * A reference run used 12 hardware threads and a 24 GiB JVM heap.
     */
    @Test
    public void testLatencyMultiSymbolMedium() {
        latencyTestImpl(
                PerformanceConfiguration.latencyPerformanceBuilder()
                        .ringBufferSize(32 * 1024)
                        .matchingEnginesNum(4)
                        .riskEnginesNum(2)
                        .msgsInGroupLimit(256)
                        .build(),
                TestDataParameters.mediumBuilder().build(),
                InitialStateConfiguration.CLEAN_TEST,
                SerializationConfiguration.DEFAULT,
                8);
    }

    /**
     * Large latency test.
     * - About 3M generated users with 10M currency accounts
     * - 3M limit orders targeted for prefill across 50K symbols
     * - 3M benchmark commands per offered rate, 4 warmup cycles
     * - Reference load of 1M commands/s with a p99.99 goal below 1 ms
     * - 2 RE / 4 ME
     */
    @Test
    public void testLatencyMultiSymbolLarge() {
        latencyTestImpl(
                PerformanceConfiguration.latencyPerformanceBuilder()
                        .ringBufferSize(32 * 1024)
                        .matchingEnginesNum(4)
                        .riskEnginesNum(2)
                        .msgsInGroupLimit(256)
                        .build(),
                TestDataParameters.largeBuilder().build(),
                InitialStateConfiguration.CLEAN_TEST,
                SerializationConfiguration.DEFAULT,
                4);
    }

    /**
     * Huge latency test.
     * - About 10M generated users with 33M currency accounts
     * - 30M limit orders targeted for prefill across 100K symbols
     * - 10M benchmark commands per offered rate, 2 warmup cycles
     * - Reference load of 1M commands/s
     * - 2 RE / 4 ME
     */
    @Test
    public void testLatencyMultiSymbolHuge() {
        latencyTestImpl(
                PerformanceConfiguration.latencyPerformanceBuilder()
                        .ringBufferSize(64 * 1024)
                        .matchingEnginesNum(4)
                        .riskEnginesNum(2)
                        .msgsInGroupLimit(256)
                        .build(),
                TestDataParameters.hugeBuilder().build(),
                InitialStateConfiguration.CLEAN_TEST,
                SerializationConfiguration.DEFAULT,
                2);
    }

}
