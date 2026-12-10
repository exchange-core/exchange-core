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
package exchange.core2.tests.util;

import org.slf4j.Logger;

import java.lang.management.GarbageCollectorMXBean;
import java.lang.management.ManagementFactory;
import java.lang.management.ThreadInfo;
import java.util.ArrayList;
import java.util.List;

/**
 * Watches one measured window of a perf test without touching the hot path: GC collections and their time from the
 * GC MXBeans, and the bytes allocated by every live thread (HotSpot {@code com.sun.management.ThreadMXBean}),
 * read once before and once after the window. Threads started inside the window are not counted.
 * <p>
 * A collection inside a window means the measured result includes a GC pause. Such a window is logged as a warning,
 * and with {@code -Dperf.gc.strict=true} it fails the test. The allocation per command shows garbage on the hot path
 * before it grows into a pause.
 */
public final class PerfWindowMonitor {

    public static final boolean STRICT = Boolean.getBoolean("perf.gc.strict");

    private static final int TOP_THREADS = 3;

    private final List<GarbageCollectorMXBean> gcs = ManagementFactory.getGarbageCollectorMXBeans();
    private final long[] gcCounts = new long[gcs.size()];
    private final long[] gcTimesMs = new long[gcs.size()];
    private final com.sun.management.ThreadMXBean threads;
    private final long[] threadIds;
    private final long[] allocatedAtStart;

    private PerfWindowMonitor() {
        final java.lang.management.ThreadMXBean bean = ManagementFactory.getThreadMXBean();
        if (bean instanceof com.sun.management.ThreadMXBean hotspot
                && hotspot.isThreadAllocatedMemorySupported() && hotspot.isThreadAllocatedMemoryEnabled()) {
            threads = hotspot;
            threadIds = hotspot.getAllThreadIds();
        } else {
            threads = null;
            threadIds = new long[0];
        }
        for (int i = 0; i < gcs.size(); i++) {
            gcCounts[i] = gcs.get(i).getCollectionCount();
            gcTimesMs[i] = gcs.get(i).getCollectionTime();
        }
        // last, so that the monitor's own setup is not counted
        allocatedAtStart = threads != null ? threads.getThreadAllocatedBytes(threadIds) : new long[0];
    }

    /**
     * Starts a window: call right before the first measured command.
     */
    public static PerfWindowMonitor start() {
        return new PerfWindowMonitor();
    }

    /**
     * Ends the window: call right after the last measured result.
     *
     * @param commands commands processed in the window, for the per-command allocation
     */
    public Result stop(final long commands) {
        // first, so that the monitor's own work is not counted
        final long[] allocatedAtEnd = threads != null ? threads.getThreadAllocatedBytes(threadIds) : new long[0];

        long collections = 0;
        long gcTimeMs = 0;
        final StringBuilder gcDetail = new StringBuilder();
        for (int i = 0; i < gcs.size(); i++) {
            final long count = gcs.get(i).getCollectionCount() - gcCounts[i];
            final long timeMs = gcs.get(i).getCollectionTime() - gcTimesMs[i];
            if (count > 0) {
                collections += count;
                gcTimeMs += timeMs;
                gcDetail.append(gcDetail.isEmpty() ? "" : ", ").append(gcs.get(i).getName()).append(' ').append(count);
            }
        }

        long allocated = 0;
        final List<ThreadAllocation> perThread = new ArrayList<>();
        for (int i = 0; i < allocatedAtEnd.length; i++) {
            // -1: the thread has ended
            if (allocatedAtStart[i] >= 0 && allocatedAtEnd[i] >= 0 && allocatedAtEnd[i] > allocatedAtStart[i]) {
                final long bytes = allocatedAtEnd[i] - allocatedAtStart[i];
                allocated += bytes;
                perThread.add(new ThreadAllocation(threadIds[i], bytes));
            }
        }
        perThread.sort((a, b) -> Long.compare(b.bytes, a.bytes));
        final StringBuilder top = new StringBuilder();
        for (int i = 0; i < Math.min(TOP_THREADS, perThread.size()); i++) {
            final ThreadAllocation t = perThread.get(i);
            final ThreadInfo info = threads.getThreadInfo(t.threadId);
            top.append(i == 0 ? "" : ", ")
                    .append(info != null ? info.getThreadName() : "tid " + t.threadId)
                    .append(' ').append(mib(t.bytes));
        }

        return new Result(collections, gcTimeMs, gcDetail.toString(), threads != null, allocated, commands, top.toString());
    }

    private static String mib(final long bytes) {
        return String.format("%.1f MB", bytes / 1_048_576.0);
    }

    private record ThreadAllocation(long threadId, long bytes) {
    }

    /**
     * What happened in one measured window.
     *
     * @param collections        GC collections (all collectors)
     * @param gcTimeMs           their accumulated time as the MXBeans report it
     * @param gcDetail           collector names with counts, empty without collections
     * @param allocationMeasured false when the JVM cannot measure per-thread allocation
     * @param allocatedBytes     bytes allocated by the threads alive at the start of the window
     * @param commands           commands processed in the window
     * @param topThreads         the threads that allocated most, with their bytes
     */
    public record Result(long collections,
                         long gcTimeMs,
                         String gcDetail,
                         boolean allocationMeasured,
                         long allocatedBytes,
                         long commands,
                         String topThreads) {

        public double bytesPerCommand() {
            return commands > 0 ? (double) allocatedBytes / commands : 0.0;
        }

        /**
         * Logs a warning when the window had a collection, and fails in strict mode.
         *
         * @param window name of the window for the messages, e.g. "iteration 3"
         * @param strict whether a collection fails the test (normally {@link #STRICT}; false for warm-up windows)
         */
        public Result check(final Logger log, final String window, final boolean strict) {
            if (collections > 0) {
                final String message = "GC inside the measured window (" + window + "): " + this;
                if (strict) {
                    throw new IllegalStateException(message + " (perf.gc.strict=true)");
                }
                log.warn(message);
            }
            return this;
        }

        public Result check(final Logger log, final String window) {
            return check(log, window, STRICT);
        }

        /**
         * One line without braces, so that it can follow a latency report on the same line.
         */
        @Override
        public String toString() {
            final StringBuilder sb = new StringBuilder("gc ").append(collections);
            if (collections > 0) {
                sb.append(" (").append(gcTimeMs).append(" ms: ").append(gcDetail).append(')');
            }
            if (allocationMeasured) {
                sb.append(", alloc ").append(String.format("%.1f", bytesPerCommand())).append(" B/cmd (").append(mib(allocatedBytes));
                if (!topThreads.isEmpty()) {
                    sb.append(": ").append(topThreads);
                }
                sb.append(')');
            }
            return sb.toString();
        }
    }
}
