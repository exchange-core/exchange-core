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
package exchange.core2.tests.util;

import exchange.core2.core.common.config.PerformanceConfiguration;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

final class SnapshotLatencyTestsModuleTest {

    @Test
    void measuresSnapshotLatencyAndCleansUpSnapshotOnly(@TempDir Path storageDir) throws IOException {
        verifySnapshotBenchmark(storageDir, false);
    }

    @Test
    void measuresSnapshotLatencyAndCleansUpWithJournaling(@TempDir Path storageDir) throws IOException {
        verifySnapshotBenchmark(storageDir, true);
    }

    private static void verifySnapshotBenchmark(final Path storageDir, final boolean enableJournaling) throws IOException {
        final TestDataParameters params = TestDataParameters.singlePairExchangeBuilder()
                .totalTransactionsNumber(10_000)
                .targetOrderBookOrdersTotal(500)
                .numAccounts(200)
                .build();

        final List<SnapshotLatencyTestsModule.IterationMetrics> results = SnapshotLatencyTestsModule.snapshotLatencyTestImpl(
                PerformanceConfiguration.DEFAULT,
                params,
                enableJournaling,
                200_000,
                0.25,
                1,
                2,
                storageDir);

        assertEquals(2, results.size());
        for (SnapshotLatencyTestsModule.IterationMetrics m : results) {
            assertFalse(m.warmup());
            assertTrue(m.persistTotalLatencyNs() > 0L);
            assertTrue(m.persistTotalLatencyNs() >= m.persistMatchingLatencyNs());
            assertTrue(m.persistTotalExecNs() > 0L);
            assertTrue(m.meSnapshotBytes() > 0L);
            assertTrue(m.reSnapshotBytes() > 0L);
            assertTrue(m.snapshotThroughputMBs() > 0.0);
            assertTrue(m.preCount() > 0L);
            assertTrue(m.duringCount() > 0L);
            assertEquals(m.preCount() + m.duringCount() + m.postCount(), m.overallHistogram().getTotalCount());
        }

        try (Stream<Path> remaining = Files.list(storageDir)) {
            assertFalse(remaining.findAny().isPresent(), "Temporary snapshot/journal files were not cleaned up");
        }
    }
}
