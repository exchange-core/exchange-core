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

import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import exchange.core2.core.common.config.PerformanceConfiguration;
import org.HdrHistogram.Histogram;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertTrue;

class SnapshotLatencySummaryTest {

    @Test
    void ignoresEmptyIterationsInMediansAndExtrema() {
        final String summary = summary(
                iteration(hist(1000), hist(), hist()),
                iteration(hist(1000), hist(), hist()),
                iteration(hist(1000), hist(2000), hist(2000)));

        assertTrue(summary.contains("During-snapshot orders : p50=2.0µs p99=2.0µs p99.9=2.0µs p99.99=2.0µs max=2.0µs (minMax=2.0µs, maxMax=2.0µs)"), summary);
        assertTrue(summary.contains("Post-snapshot orders   : p50=2.0µs p99=2.0µs max=2.0µs"), summary);
        assertTrue(summary.contains("during-vs-pre p99 +1.0µs, max +1.0µs"), summary);
    }

    @Test
    void distinguishesAnEmptyPhaseFromZeroLatency() {
        final String summary = summary(iteration(hist(), hist(), hist()));

        assertTrue(summary.contains("Pre-snapshot baseline  : empty"), summary);
        assertTrue(summary.contains("During-snapshot orders : empty"), summary);
        assertTrue(summary.contains("Post-snapshot orders   : empty"), summary);
        assertTrue(summary.contains("Overall run orders     : empty"), summary);
        assertTrue(summary.contains("during-vs-pre unavailable"), summary);
    }

    @Test
    void includesGenuineZeroAndUsesMedianAcrossIterationsRatherThanPooling() {
        final String summary = summary(
                iteration(hist(0, 0, 0), hist(0), hist(0)),
                iteration(hist(2000), hist(2000), hist(2000)));

        assertTrue(summary.contains("Pre-snapshot baseline  : p50=1.0µs p99=1.0µs"), summary);
        assertTrue(summary.contains("max=1.0µs (minMax=0.0µs, maxMax=2.0µs)"), summary);
        assertTrue(summary.contains("Post-snapshot orders   : p50=1.0µs p99=1.0µs max=1.0µs"), summary);
        assertTrue(summary.contains("during-vs-pre p99 +0.0µs, max +0.0µs"), summary);
    }

    private static Histogram hist(long... samples) {
        final Histogram histogram = new Histogram(3);
        for (long sample : samples) {
            histogram.recordValue(sample);
        }
        return histogram;
    }

    private static SnapshotLatencyTestsModule.IterationMetrics iteration(Histogram pre, Histogram during, Histogram post) {
        final Histogram overall = pre.copy();
        overall.add(during);
        overall.add(post);
        return new SnapshotLatencyTestsModule.IterationMetrics(1, false, 100, 0, 0, 0, 0, 0, 0, 0,
                0, 0, 0, 0, 0, true, 0, 0,
                pre.getTotalCount(), during.getTotalCount(), post.getTotalCount(), pre, during, post, overall);
    }

    private static String summary(SnapshotLatencyTestsModule.IterationMetrics... iterations) {
        final Logger logger = (Logger) LoggerFactory.getLogger(SnapshotLatencyTestsModule.class);
        final ListAppender<ILoggingEvent> events = new ListAppender<>();
        events.start();
        logger.addAppender(events);
        try {
            SnapshotLatencyTestsModule.logSummary(List.of(iterations), PerformanceConfiguration.DEFAULT,
                    TestDataParameters.builder().build(), false);
            return String.join("\n", events.list.stream().map(ILoggingEvent::getFormattedMessage).toList());
        } finally {
            logger.detachAppender(events);
            events.stop();
        }
    }
}
