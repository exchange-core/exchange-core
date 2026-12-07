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
import org.HdrHistogram.Histogram;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.TimeUnit;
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

    @Test
    void recoveryTrackerWaitsForFirstThresholdViolationBeforeCountingRecovery() {
        final SnapshotLatencyTestsModule.RecoveryTracker tracker = new SnapshotLatencyTestsModule.RecoveryTracker();
        final long submitNs = 1_000_000L;
        final long persistDoneNs = 2_000_000L;

        // Clean streak BEFORE any violation must not mark recovery prematurely.
        for (int i = 0; i < SnapshotLatencyTestsModule.RECOVERY_STREAK_LENGTH + 100; i++) {
            tracker.record(TimeUnit.MICROSECONDS.toNanos(100), submitNs + i * 1_000L);
        }
        assertTrue(tracker.isRecovered());
        assertEquals(0L, tracker.impactDurationNs(submitNs));

        // Now a delayed spike hits.
        final long spikeDoneNs = 10_000_000L;
        tracker.record(TimeUnit.MILLISECONDS.toNanos(5), spikeDoneNs);
        assertEquals(1L, tracker.delayedOver1Ms);
        assertEquals(0L, tracker.delayedOver10Ms);
        assertFalse(tracker.isRecovered());
        assertEquals(-1L, tracker.impactDurationNs(submitNs));

        // Incomplete recovery streak keeps tracker unrecovered.
        for (int i = 0; i < SnapshotLatencyTestsModule.RECOVERY_STREAK_LENGTH - 1; i++) {
            tracker.record(TimeUnit.MICROSECONDS.toNanos(100), spikeDoneNs + 1_000L + i * 1_000L);
        }
        assertFalse(tracker.isRecovered());

        // One more clean sample completes recovery anchored at the start of the post-spike streak.
        tracker.record(TimeUnit.MICROSECONDS.toNanos(100), spikeDoneNs + 2_000_000L);
        assertTrue(tracker.isRecovered());
        assertEquals((spikeDoneNs + 1_000L) - submitNs, tracker.impactDurationNs(submitNs));
        assertEquals((spikeDoneNs + 1_000L) - persistDoneNs, tracker.drainAfterSnapshotNs(persistDoneNs));
    }

    @Test
    void summaryExcludesEmptyHistogramsAndReportsNaWhenAllEmpty() {
        final TestDataParameters params = TestDataParameters.singlePairExchangeBuilder().build();

        // 1. Mix of empty and non-empty during/post histograms: empty ones must not drag median to 0.
        final Histogram pre1 = histogramWith(TimeUnit.MICROSECONDS.toNanos(10));
        final Histogram pre2 = histogramWith(TimeUnit.MICROSECONDS.toNanos(10));
        final Histogram pre3 = histogramWith(TimeUnit.MICROSECONDS.toNanos(10));
        final Histogram duringNonEmpty = histogramWith(TimeUnit.MILLISECONDS.toNanos(4));
        final Histogram postNonEmpty = histogramWith(TimeUnit.MICROSECONDS.toNanos(50));
        final Histogram empty = new Histogram(TimeUnit.SECONDS.toNanos(60), 3);

        final List<SnapshotLatencyTestsModule.IterationMetrics> mixed = List.of(
                metrics(1, pre1, empty, empty),
                metrics(2, pre2, empty, empty),
                metrics(3, pre3, duringNonEmpty, postNonEmpty));

        final String expectedDuring = LatencyTools.formatNanos(duringNonEmpty.getMaxValue());
        final String expectedPost = LatencyTools.formatNanos(postNonEmpty.getMaxValue());
        final String mixedSummary = String.join("\n",
                SnapshotLatencyTestsModule.formatSummaryLines(mixed, PerformanceConfiguration.DEFAULT, params, false));
        assertTrue(mixedSummary.contains(
                        String.format("During-snapshot orders : p50=%s p99=%s p99.9=%s p99.99=%s max=%s (minMax=%s, maxMax=%s)",
                                expectedDuring, expectedDuring, expectedDuring, expectedDuring, expectedDuring, expectedDuring, expectedDuring)),
                mixedSummary);
        assertTrue(mixedSummary.contains(
                        String.format("Post-snapshot orders   : p50=%s p99=%s max=%s",
                                expectedPost, expectedPost, expectedPost)),
                mixedSummary);

        // 2. All empty during/post histograms: report N/A instead of 0ns or crashing.
        final List<SnapshotLatencyTestsModule.IterationMetrics> allEmpty = List.of(
                metrics(1, pre1, empty, empty),
                metrics(2, pre2, empty, empty));
        final String emptySummary = String.join("\n",
                SnapshotLatencyTestsModule.formatSummaryLines(allEmpty, PerformanceConfiguration.DEFAULT, params, false));
        assertTrue(emptySummary.contains("During-snapshot orders : p50=N/A p99=N/A p99.9=N/A p99.99=N/A max=N/A (minMax=N/A, maxMax=N/A)"),
                emptySummary);
        assertTrue(emptySummary.contains("Post-snapshot orders   : p50=N/A p99=N/A max=N/A"),
                emptySummary);
        assertTrue(emptySummary.contains("Latency degradation    : during-vs-pre p99 N/A, max N/A"),
                emptySummary);
    }

    private static Histogram histogramWith(final long valueNs) {
        final Histogram h = new Histogram(TimeUnit.SECONDS.toNanos(60), 3);
        h.recordValue(valueNs);
        return h;
    }

    private static SnapshotLatencyTestsModule.IterationMetrics metrics(final int iter,
                                                                       final Histogram pre,
                                                                       final Histogram during,
                                                                       final Histogram post) {
        final Histogram overall = new Histogram(TimeUnit.SECONDS.toNanos(60), 3);
        overall.add(pre);
        overall.add(during);
        overall.add(post);
        return new SnapshotLatencyTestsModule.IterationMetrics(
                iter, false, 200_000, 0.2,
                1_000L, 1_000L, 500_000L, 400_000L, 1_000_000L, 900_000L,
                1024L, 1024L, 0L, 0L, 0L, true, 0L, 0L,
                pre.getTotalCount(), during.getTotalCount(), post.getTotalCount(),
                pre, during, post, overall);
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
