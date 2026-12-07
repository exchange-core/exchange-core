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
package exchange.core2.tests.perf;

import exchange.core2.core.common.config.PerformanceConfiguration;
import exchange.core2.tests.util.SnapshotLatencyTestsModule;
import exchange.core2.tests.util.TestDataParameters;
import org.junit.jupiter.api.Test;

/**
 * Benchmarks disk snapshotting speed, direct {@code ApiPersistState} command latency,
 * and order latency degradation under sustained 1M commands/s load.
 */
public final class PerfSnapshotLatency {

    private static final int TARGET_TPS = 1_000_000;
    private static final double SNAPSHOT_TRIGGER_FRACTION = 0.25;

    /**
     * Medium multi-symbol snapshot latency benchmark at 1M commands/s (snapshot only, no journaling).
     * - About 1M generated users with 3.3M currency accounts
     * - 1M limit orders targeted for prefill across 10K symbols (~78 MB compressed snapshot, ~0.35-0.6s)
     * - 4M benchmark commands per iteration (1.0s baseline before snapshot, 3.0s for snapshot + backlog drain)
     * - 4 warmup cycles, 5 measured iterations
     * - 2 RE / 4 ME
     */
    @Test
    public void testSnapshotLatencyMultiSymbolMedium() {
        SnapshotLatencyTestsModule.snapshotLatencyTestImpl(
                PerformanceConfiguration.latencyPerformanceBuilder()
                        .ringBufferSize(32 * 1024)
                        .matchingEnginesNum(4)
                        .riskEnginesNum(2)
                        .msgsInGroupLimit(256)
                        .build(),
                TestDataParameters.mediumBuilder()
                        .totalTransactionsNumber(4_000_000)
                        .build(),
                false,
                TARGET_TPS,
                SNAPSHOT_TRIGGER_FRACTION,
                4,
                5);
    }

    /**
     * Medium multi-symbol snapshot latency benchmark at 1M commands/s with disk journaling enabled.
     * Exercises concurrent disk journaling and journal file rotation on {@code PERSIST_STATE_RISK}.
     */
    @Test
    public void testSnapshotLatencyMultiSymbolMediumJournaling() {
        SnapshotLatencyTestsModule.snapshotLatencyTestImpl(
                PerformanceConfiguration.latencyPerformanceBuilder()
                        .ringBufferSize(32 * 1024)
                        .matchingEnginesNum(4)
                        .riskEnginesNum(2)
                        .msgsInGroupLimit(256)
                        .build(),
                TestDataParameters.mediumBuilder()
                        .totalTransactionsNumber(4_000_000)
                        .build(),
                true,
                TARGET_TPS,
                SNAPSHOT_TRIGGER_FRACTION,
                4,
                5);
    }

    /**
     * Large multi-symbol snapshot latency benchmark at 1M commands/s (snapshot only, no journaling).
     * - About 3M generated users with 10M currency accounts
     * - 3M limit orders targeted for prefill across 50K symbols
     * - 5M benchmark commands per iteration (snapshot triggered after 1M commands)
     * - 2 warmup cycles, 3 measured iterations
     * - 2 RE / 4 ME
     */
    @Test
    public void testSnapshotLatencyMultiSymbolLarge() {
        SnapshotLatencyTestsModule.snapshotLatencyTestImpl(
                PerformanceConfiguration.latencyPerformanceBuilder()
                        .ringBufferSize(32 * 1024)
                        .matchingEnginesNum(4)
                        .riskEnginesNum(2)
                        .msgsInGroupLimit(256)
                        .build(),
                TestDataParameters.largeBuilder()
                        .totalTransactionsNumber(5_000_000)
                        .build(),
                false,
                TARGET_TPS,
                0.20,
                2,
                3);
    }
}
