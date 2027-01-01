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

import exchange.core2.core.ExchangeApi;
import exchange.core2.core.common.MatcherTradeEvent;
import exchange.core2.core.common.OrderType;
import exchange.core2.core.common.api.ApiCommand;
import exchange.core2.core.common.api.ApiMoveOrder;
import exchange.core2.core.common.api.ApiPlaceOrder;
import exchange.core2.core.common.cmd.CommandResultCode;
import exchange.core2.core.common.config.InitialStateConfiguration;
import exchange.core2.core.common.config.PerformanceConfiguration;
import exchange.core2.core.common.config.SerializationConfiguration;
import exchange.core2.core.pipeline.OrderCommandFrame;
import org.HdrHistogram.Histogram;
import org.agrona.collections.MutableInteger;
import org.eclipse.collections.impl.map.mutable.primitive.LongLongHashMap;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.PrintStream;
import java.io.PrintWriter;
import java.io.UncheckedIOException;
import java.lang.management.GarbageCollectorMXBean;
import java.lang.management.ManagementFactory;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.util.*;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Function;
import java.util.function.IntFunction;
import java.util.function.IntPredicate;
import java.util.stream.IntStream;

public class LatencyTestsModule {

    private static final Logger log = LoggerFactory.getLogger(LatencyTestsModule.class);

    private static final boolean WRITE_HDR_HISTOGRAMS = false;

    private static final boolean VERIFY_EVERY_ITERATION =
            Boolean.parseBoolean(System.getProperty("perf.verify.everyIteration", "true"));

    private static final boolean EPSILON_GC = detectEpsilonGc();

    private static boolean detectEpsilonGc() {
        final List<GarbageCollectorMXBean> gcs = ManagementFactory.getGarbageCollectorMXBeans();
        return gcs.isEmpty() || gcs.stream().allMatch(gc -> gc.getName().toLowerCase(Locale.ROOT).contains("epsilon"));
    }

    static boolean isEpsilonGc() {
        return EPSILON_GC;
    }

    /** Offered rates of the measured sweep, commands/s, comma separated; overrides the rates of the test. */
    private static final String SWEEP_RATES_PROPERTY = "perf.latency.rates";

    /** Largest batch, overrides the batch of the test: 0 submits command objects one by one. */
    private static final int BATCH = Integer.getInteger("perf.latency.batch", -1);

    /**
     * Offered rates of the warmup cycles, commands/s, comma separated and used in turn. A low and a high rate together
     * warm up both ways the code runs: single orders and full batches.
     */
    private static final String WARMUP_RATE_PROPERTY = "perf.latency.warmupRate";

    private static final String DEFAULT_WARMUP_RATE = "1000000";

    /** Pause after the System.gc() between two rates, ms. */
    private static final int GC_PAUSE_MS = Integer.getInteger("perf.latency.gcPauseMs", 500);

    /**
     * If true, the sweep rates are a coarse grid: at the first rate with p99 of 1 ms or more, the rates between the last
     * good one and this one are measured in 100K steps. The sweep ends after two such rates of the grid in a row, so a
     * single stall does not end it.
     */
    private static final boolean REFINE = Boolean.getBoolean("perf.latency.refine");

    private static final long REFINE_P99_NS = 1_000_000;

    /** If set, every measured rate writes its histogram to {@code <dir>/<rate>.csv} as {@code latency_ns,count}. */
    private static final String HISTOGRAM_DIR = System.getProperty("perf.latency.histogramDir");

    /**
     * Parses a comma separated list of offered rates, commands/s. Keeps the order, repeated rates and whitespace around
     * the numbers.
     *
     * @param setting name of the setting, for the error message
     * @param rates   the value; null or blank means no override
     * @return the rates, or null if there is no override
     * @throws IllegalArgumentException for an empty entry, a malformed or too large number or a rate that is not positive
     */
    static int[] parseRates(final String setting, final String rates) {
        if (rates == null || rates.isBlank()) {
            return null;
        }
        final String[] entries = rates.split(",", -1);
        final int[] parsed = new int[entries.length];
        for (int i = 0; i < entries.length; i++) {
            final String entry = entries[i].trim();
            try {
                parsed[i] = Integer.parseInt(entry);
            } catch (final NumberFormatException ex) {
                throw new IllegalArgumentException(setting + " must be a comma separated list of positive integers, "
                        + "but has '" + entry + "' in '" + rates + "'", ex);
            }
        }
        return requireValidRates(setting, parsed);
    }

    /** Checks that the rates are not empty and all positive. */
    static int[] requireValidRates(final String setting, final int[] rates) {
        if (rates != null) {
            if (rates.length == 0) {
                throw new IllegalArgumentException(setting + " must have at least one rate");
            }
            for (final int rate : rates) {
                if (rate <= 0) {
                    throw new IllegalArgumentException(setting + " must have positive rates, but has " + rate
                            + " in " + Arrays.toString(rates));
                }
            }
        }
        return rates;
    }

    /** Warmup rates: the setting, or 1,000,000 commands/s if it is absent or blank. */
    static int[] parseWarmupRates(final String value) {
        return parseRates(WARMUP_RATE_PROPERTY, value != null && !value.isBlank() ? value : DEFAULT_WARMUP_RATE);
    }

    private static void writeHistogramCsv(final Path file, final Histogram histogram) {
        try {
            Files.createDirectories(file.getParent());
            try (PrintWriter out = new PrintWriter(Files.newBufferedWriter(file))) {
                out.println("latency_ns,count");
                histogram.recordedValues().forEach(
                        v -> out.println(v.getValueIteratedTo() + "," + v.getCountAtValueIteratedTo()));
            }
        } catch (final IOException ex) {
            throw new UncheckedIOException(ex);
        }
    }

    /**
     * Sweep of 200K, 300K, ... commands/s until the median latency reaches 10 ms, commands submitted one by one.
     */
    public static void latencyTestImpl(final PerformanceConfiguration performanceCfg,
                                       final TestDataParameters testDataParameters,
                                       final InitialStateConfiguration initialStateCfg,
                                       final SerializationConfiguration serializationCfg,
                                       final int warmupCycles) {
        latencyTestImpl(performanceCfg, testDataParameters, initialStateCfg, serializationCfg, warmupCycles, null, 0);
    }

    /**
     * Latency from the planned arrival time of a command to its result, at constant offered rates. The sweep ends
     * after the given rates or once the median latency reaches 10 ms.
     *
     * @param rates offered rates, commands/s; null for 200K, 300K, ... in 100K steps
     * @param batch 0 submits command objects one by one; N submits the orders encoded, all that are due by now and at
     *              most N per {@link ExchangeApi#submitEncodedOrders} call, as a network reader sends whatever has
     *              arrived. Batches are single orders at low rates and grow when the publisher is behind. Every order
     *              has its own planned time in both cases.
     */
    public static void latencyTestImpl(final PerformanceConfiguration performanceCfg,
                                       final TestDataParameters testDataParameters,
                                       final InitialStateConfiguration initialStateCfg,
                                       final SerializationConfiguration serializationCfg,
                                       final int warmupCycles,
                                       final int[] rates,
                                       final int batch) {

        // Validate before any test data is prepared
        final int[] sweepOverride = parseRates(SWEEP_RATES_PROPERTY, System.getProperty(SWEEP_RATES_PROPERTY));
        final int[] sweepRates = sweepOverride != null ? sweepOverride : requireValidRates("rates", rates);
        final int[] warmupRates = parseWarmupRates(System.getProperty(WARMUP_RATE_PROPERTY));
        final int maxBatch = BATCH >= 0 ? BATCH : batch;
        final int firstTps = sweepRates != null ? sweepRates[0] : 200_000;
        final int targetTpsStep = 100_000;

        final ExchangeTestContainer.TestDataFutures testDataFutures = ExchangeTestContainer.prepareTestDataAsync(testDataParameters, 1);

        try (final ExchangeTestContainer container = ExchangeTestContainer.create(performanceCfg, initialStateCfg, serializationCfg)) {

            final ExchangeApi api = container.getApi();
            final TestOrdersGenerator.MultiSymbolGenResult genResult = testDataFutures.genResult.join();
            final List<ApiCommand> benchmarkCommands = genResult.getApiCommandsBenchmark().join();
            final long[] plannedNs = new long[benchmarkCommands.size()];
            final Histogram histogram = new Histogram(Integer.MAX_VALUE, 2);
            final long[] frames = maxBatch > 0 ? ExchangeApi.encodeOrders(benchmarkCommands) : null;
            final boolean[] measuring = {false};
            final long[] lastP99 = {0};
            log.info("Offered rates {}, {}", sweepRates != null ? Arrays.toString(sweepRates) : "from 200K in 100K steps",
                    maxBatch > 0 ? "orders encoded, all due at once, at most " + maxBatch + " per batch"
                            : "commands one by one");

            final IntFunction<Boolean> testIteration = tps -> {
                try {
                    container.loadSymbolsUsersAndPrefillOrdersNoLog(testDataFutures);

                    // Only the results thread writes to the histogram, and await() hands it back to this thread.
                    histogram.reset();
                    // Counted down once, by the last result: a countDown per result costs the results thread a CAS.
                    final CountDownLatch latchBenchmark = new CountDownLatch(1);
                    final MutableInteger received = new MutableInteger(0);
                    final MutableInteger failedOrders = new MutableInteger(0);

                    container.setConsumer((cmd, seq) -> {
                        final long latency = System.nanoTime() - plannedNs[received.value++];
                        histogram.recordValue(Math.min(latency, Integer.MAX_VALUE));
                        if (cmd.resultCode != CommandResultCode.SUCCESS) {
                            failedOrders.value++;
                        }
                        if (received.value == plannedNs.length) {
                            latchBenchmark.countDown();
                        }
                    });

                    final long startTimeNs = System.nanoTime();

                    if (maxBatch == 0) {
                        sendOneByOne(api, benchmarkCommands, plannedNs, tps);
                    } else {
                        sendWhenDue(api, frames, plannedNs, tps, maxBatch);
                    }

                    latchBenchmark.await();
                    container.setConsumer((cmd, seq) -> {
                    });

                    final long processingTimeNs = System.nanoTime() - startTimeNs;
                    assertEquals(0, failedOrders.value, "Benchmark commands returned non-SUCCESS result codes");
                    final float perfMt = plannedNs.length * 1000.0f / processingTimeNs;
                    String tag = String.format("%.3f MT/s", perfMt);
                    log.info("{} {}", tag, LatencyTools.createLatencyReportFast(histogram));

                    // With reduced verification, still check the first rate and the saturation point.
                    final boolean belowLimit = histogram.getValueAtPercentile(50.0) < 10_000_000;
                    if (VERIFY_EVERY_ITERATION || tps == firstTps || !belowLimit) {
                        testDataFutures.coreSymbolSpecifications.join().forEach(
                                symbol -> assertEquals(
                                        genResult.getGenResults().get(symbol.symbolId).getFinalOrderBookSnapshot(),
                                        container.requestCurrentOrderBook(symbol.symbolId)));
                    }

                    // TODO compare events, balances, positions

                    if (measuring[0] && HISTOGRAM_DIR != null) {
                        writeHistogramCsv(Path.of(HISTOGRAM_DIR, tps + ".csv"), histogram);
                    }

                    if (WRITE_HDR_HISTOGRAMS) {
                        try (PrintStream out = new PrintStream(new File(System.currentTimeMillis() + "-" + perfMt + ".perc"))) {
                            histogram.outputPercentileDistribution(out, 1000.0);
                        }
                    }

                    container.resetExchangeCore();

                    if (!EPSILON_GC) {
                        System.gc();
                        Thread.sleep(GC_PAUSE_MS);
                    }

                    lastP99[0] = histogram.getValueAtPercentile(99.0);

                    // End the measured sweep when median latency reaches 10 ms.
                    return belowLimit;

                } catch (InterruptedException | FileNotFoundException ex) {
                    throw new IllegalStateException(ex);
                }
            };

            container.executeTestingThread(() -> {
                log.debug("Warming up {} cycles...", warmupCycles);
                IntStream.range(0, warmupCycles)
                        .forEach(i -> testIteration.apply(warmupRates[i % warmupRates.length]));
                log.debug("Warmup done, starting tests");
                measuring[0] = true;

                if (REFINE && sweepRates != null) {
                    return refinedSweep(sweepRates, targetTpsStep, rate -> {
                        testIteration.apply(rate);
                        return lastP99[0] < REFINE_P99_NS;
                    });
                }

                final IntStream sweep = sweepRates != null
                        ? Arrays.stream(sweepRates)
                        : IntStream.range(0, 10000).map(i -> firstTps + targetTpsStep * i);
                return sweep
                        .mapToObj(testIteration::apply)
                        .allMatch(x -> x);
            });
        }
    }

    // The two send loops are methods of their own: inside the lambda of the iteration their C2 code is dropped with it,
    // when the first measured rates take a branch the warmup never took, and the next rate runs on slow C1 code.

    private static void sendOneByOne(final ExchangeApi api, final List<ApiCommand> commands, final long[] plannedNs,
                                     final int tps) {
        final long firstTimestamp = System.nanoTime();
        for (int i = 0; i < plannedNs.length; i++) {
            final long plannedTimestamp = firstTimestamp + plannedOffsetNs(i, tps);
            while (System.nanoTime() < plannedTimestamp) {
                // spin until its time to send next command
            }
            plannedNs[i] = plannedTimestamp;
            api.submitCommand(commands.get(i));
        }
    }

    /**
     * Planned time of a command after the first one, ns. Computed from the index, not by adding a rounded interval, so
     * that both send loops offer the same rate: 3,000 commands at 30M/s take 100,000 ns.
     */
    static long plannedOffsetNs(final long index, final int tps) {
        return index * 1_000_000_000L / tps;
    }

    private static void sendWhenDue(final ExchangeApi api, final long[] frames, final long[] plannedNs, final int tps,
                                    final int maxBatch) {
        final double nsPerCmd = 1e9 / tps;
        final long firstTimestamp = System.nanoTime();
        for (int i = 0; i < plannedNs.length; ) {
            final long plannedTimestamp = firstTimestamp + plannedOffsetNs(i, tps);
            long now;
            while ((now = System.nanoTime()) < plannedTimestamp) {
                // spin until the next order arrives
            }
            // orders 0..due-1 have arrived by now
            final long due = Math.min((long) ((now - firstTimestamp) / nsPerCmd) + 1, plannedNs.length);
            final int count = (int) Math.min(Math.max(due - i, 1), maxBatch);
            for (int k = i; k < i + count; k++) {
                plannedNs[k] = firstTimestamp + plannedOffsetNs(k, tps);
            }
            api.submitEncodedOrders(frames, i * OrderCommandFrame.PAYLOAD_LONGS, count);
            i += count;
        }
    }

    /** @return true if no measured rate of the grid was bad; see {@link #REFINE} */
    static boolean refinedSweep(final int[] grid, final int fineStep, final IntPredicate goodAt) {
        int lastGood = 0;
        boolean previousBad = false;
        boolean allGood = true;
        for (final int rate : grid) {
            if (goodAt.test(rate)) {
                lastGood = rate;
                previousBad = false;
                continue;
            }
            allGood = false;
            if (previousBad) {
                break;
            }
            previousBad = true;
            if (lastGood > 0) {
                for (int fine = lastGood + fineStep; fine < rate; fine += fineStep) {
                    goodAt.test(fine);
                }
            }
        }
        return allGood;
    }

    public static void individualLatencyTest(final PerformanceConfiguration performanceConfiguration,
                                             final TestDataParameters testDataParameters,
                                             final InitialStateConfiguration initialStateConfiguration) {

        final ExchangeTestContainer.TestDataFutures testDataFutures = ExchangeTestContainer.prepareTestDataAsync(testDataParameters, 1);

        final Map<Class<? extends ApiCommand>, Histogram> commandsClassLatencies = new HashMap<>();
        final Histogram placeIocLatencies = new Histogram(Integer.MAX_VALUE, 2);
        final Histogram placeGtcLatencies = new Histogram(Integer.MAX_VALUE, 2);
        final Histogram moveOrderEvts0 = new Histogram(Integer.MAX_VALUE, 2);
        final Histogram moveOrderEvts1 = new Histogram(Integer.MAX_VALUE, 2);
        final Histogram moveOrderEvts2 = new Histogram(Integer.MAX_VALUE, 2);
        final Histogram minLatenciesHdr = new Histogram(Integer.MAX_VALUE, 2);
        final int slowestLimit = 100;
        final PriorityQueue<SlowCommandRecord> slowestHeap = new PriorityQueue<>(slowestLimit + 1, COMPARATOR_LATENCY_ASC);

        try (final ExchangeTestContainer container = ExchangeTestContainer.create(performanceConfiguration, initialStateConfiguration, SerializationConfiguration.DEFAULT)) {

            final List<ApiCommand> apiCommandsBenchmark = testDataFutures.genResult.join().getApiCommandsBenchmark().join();
            final int cmdCount = apiCommandsBenchmark.size();
            final int[] minLatencies = new int[cmdCount];
            Arrays.fill(minLatencies, Integer.MAX_VALUE);
            final int[] latencies = new int[cmdCount];
            final int[] matcherEvents = new int[cmdCount];
            final long[] submittedNs = new long[cmdCount];

            final Function<Integer, Boolean> testIteration = (step) -> {

                try {
                    final ExchangeApi api = container.getApi();

                    container.loadSymbolsUsersAndPrefillOrdersNoLog(testDataFutures);

                    final MutableInteger counter = new MutableInteger(0);
                    final MutableInteger failedOrders = new MutableInteger(0);
                    final AtomicLong orderProgressCounter = new AtomicLong(0);
                    container.setConsumer((cmd, seq) -> {
                        final int i = counter.value++;
                        final long latency = System.nanoTime() - submittedNs[i];
                        latencies[i] = (int) Math.min(latency, Integer.MAX_VALUE);

                        int count = 0;
                        for (MatcherTradeEvent event = cmd.matcherEvent; event != null; event = event.nextEvent) {
                            count++;
                        }
                        matcherEvents[i] = count;
                        if (cmd.resultCode != CommandResultCode.SUCCESS) {
                            failedOrders.value++;
                        }
                        // The sender can read the arrays as soon as it sees this index.
                        orderProgressCounter.lazySet(i + 1);
                    });

                    for (int i = 0; i < submittedNs.length; i++) {
                        submittedNs[i] = System.nanoTime();
                        api.submitCommand(apiCommandsBenchmark.get(i));
                        while (orderProgressCounter.get() != i + 1) {
                            // spin until command is processed
                        }
                    }

                    container.setConsumer((cmd, seq) -> {
                    });

                    assertEquals(0, failedOrders.value, "Benchmark commands returned non-SUCCESS result codes");
                    slowestHeap.clear();

                    for (int i = 0; i < cmdCount; i++) {
                        final int latency = latencies[i];
                        final int minLatency = Math.min(minLatencies[i], latency);
                        minLatencies[i] = minLatency;
                        minLatenciesHdr.recordValue(minLatency);

                        final int matcherEventsNum = matcherEvents[i];
                        final ApiCommand apiCommand = apiCommandsBenchmark.get(i);
                        final Class<? extends ApiCommand> aClass = apiCommand.getClass();
                        commandsClassLatencies.computeIfAbsent(aClass, _ -> new Histogram(Integer.MAX_VALUE, 2))
                                .recordValue(minLatency);

                        if (slowestHeap.size() < slowestLimit) {
                            slowestHeap.add(new SlowCommandRecord(minLatency, i, apiCommand, matcherEventsNum));
                        } else if (minLatency > slowestHeap.peek().minLatency) {
                            final SlowCommandRecord reused = slowestHeap.poll();
                            reused.minLatency = minLatency;
                            reused.seqNumber = i;
                            reused.apiCommand = apiCommand;
                            reused.eventsNum = matcherEventsNum;
                            slowestHeap.add(reused);
                        }

                        if (apiCommand instanceof ApiPlaceOrder) {
                            if (((ApiPlaceOrder) apiCommand).orderType == OrderType.GTC) {
                                placeGtcLatencies.recordValue(minLatency);
                            } else {
                                placeIocLatencies.recordValue(minLatency);
                            }
                        } else if (apiCommand instanceof ApiMoveOrder) {
                            if (matcherEventsNum == 0) {
                                moveOrderEvts0.recordValue(minLatency);
                            } else if (matcherEventsNum == 1) {
                                moveOrderEvts1.recordValue(minLatency);
                            } else {
                                moveOrderEvts2.recordValue(minLatency);
                            }
                        }

                    }
                    log.info("command independent latencies:");
                    reportAndReset("Theoretical", minLatenciesHdr);
                    commandsClassLatencies.forEach((cls, hdr) -> reportAndReset(cls.getSimpleName(), hdr));
                    reportAndReset("Place GTC", placeGtcLatencies);
                    reportAndReset("Place IOC", placeIocLatencies);
                    reportAndReset("Move 0  evt", moveOrderEvts0);
                    reportAndReset("Move 1  evt", moveOrderEvts1);
                    reportAndReset("Move 2+ evt", moveOrderEvts2);

                    final List<SlowCommandRecord> slowCommands = new ArrayList<>(slowestHeap);
                    slowCommands.sort(COMPARATOR_LATENCY_DESC);

                    log.info("Slowest commands (theoretical):");
                    slowCommands.forEach(
                            p -> log.info("{}. {} {} events:{} {}",
                                    String.format("%06X", p.seqNumber), LatencyTools.formatNanos(p.minLatency), p.apiCommand, p.eventsNum,
                                    p.eventsNum > 1 ? String.format("(%dns per matching)", p.minLatency / p.eventsNum) : ""));

                    container.resetExchangeCore();

                    if (!EPSILON_GC) {
                        System.gc();
                        Thread.sleep(500);
                    }

                    return true;

                } catch (InterruptedException ex) {
                    throw new IllegalStateException(ex);
                }
            };

            // running tests
            container.executeTestingThread(() -> IntStream.range(0, 32).mapToObj(testIteration::apply).allMatch(x -> x));
        }
    }

    private static void reportAndReset(String label, Histogram histogram) {
        log.info("  {} {}", label, LatencyTools.createLatencyReportFast(histogram));
        histogram.reset();
    }

    private static class SlowCommandRecord {
        int minLatency;
        int seqNumber;
        ApiCommand apiCommand;
        int eventsNum;

        public SlowCommandRecord(int minLatency, int seqNumber, ApiCommand apiCommand, int eventsNum) {
            this.minLatency = minLatency;
            this.seqNumber = seqNumber;
            this.apiCommand = apiCommand;
            this.eventsNum = eventsNum;
        }
    }

    private static final Comparator<SlowCommandRecord> COMPARATOR_LATENCY_ASC = Comparator.comparingInt(c -> c.minLatency);
    private static final Comparator<SlowCommandRecord> COMPARATOR_LATENCY_DESC = COMPARATOR_LATENCY_ASC.reversed();


    static final class HiccupRecorder {
        final LongLongHashMap delays = new LongLongHashMap(10000);
        private final long thresholdNs;
        private long lastRecoveryNs;

        HiccupRecorder(long thresholdNs) {
            this.thresholdNs = thresholdNs;
        }

        void record(long plannedNs, long completedNs) {
            // Commands scheduled during the same stall belong to its first delayed command.
            final long delay = completedNs - plannedNs;
            if (delay > thresholdNs && (delays.isEmpty() || plannedNs >= lastRecoveryNs)) {
                delays.put(plannedNs, delay);
                lastRecoveryNs = completedNs;
            }
        }
    }

    public static void hiccupTestImpl(final PerformanceConfiguration performanceConfiguration,
                                      final TestDataParameters testDataParameters,
                                      final InitialStateConfiguration initialStateConfiguration,
                                      final int warmupCycles) {

        final int targetTps = 500_000; // transactions per second

        // Record delays above 0.2 ms. Delays in the same millisecond are merged below.
        final long hiccupThresholdNs = 200_000;

        final ExchangeTestContainer.TestDataFutures testDataFutures = ExchangeTestContainer.prepareTestDataAsync(testDataParameters, 1);

        try (final ExchangeTestContainer container = ExchangeTestContainer.create(performanceConfiguration, initialStateConfiguration, SerializationConfiguration.DEFAULT)) {

            final ExchangeApi api = container.getApi();
            final List<ApiCommand> benchmarkCommands = testDataFutures.genResult.join().getApiCommandsBenchmark().join();
            final long[] plannedNs = new long[benchmarkCommands.size()];
            final HiccupRecorder hiccups = new HiccupRecorder(hiccupThresholdNs);

            final IntFunction<TreeMap<ZonedDateTime, Long>> testIteration = tps -> {
                try {
                    container.loadSymbolsUsersAndPrefillOrdersNoLog(testDataFutures);

                    hiccups.delays.clear();
                    final CountDownLatch latchBenchmark = new CountDownLatch(plannedNs.length);
                    final MutableInteger received = new MutableInteger(0);
                    container.setConsumer((cmd, seq) -> {
                        hiccups.record(plannedNs[received.value++], System.nanoTime());
                        latchBenchmark.countDown();
                    });

                    final long startTimeNs = System.nanoTime();
                    final long startTimeMs = System.currentTimeMillis();
                    final int nanosPerCmd = 1_000_000_000 / tps;

                    long plannedTimestamp = System.nanoTime();

                    for (int i = 0; i < plannedNs.length; i++) {
                        // spin until its time to send next command
                        while (System.nanoTime() < plannedTimestamp) ;

                        plannedNs[i] = plannedTimestamp;
                        api.submitCommand(benchmarkCommands.get(i));
                        plannedTimestamp += nanosPerCmd;
                    }

                    latchBenchmark.await();

                    container.setConsumer((cmd, seq) -> {
                    });

                    final TreeMap<ZonedDateTime, Long> sorted = new TreeMap<>();
                    // convert nanosecond timestamp into Instant
                    // not very precise, but for 1ms resolution is ok (0,05% accuracy is required)...
                    // delay (nanoseconds) merging as max value
                    hiccups.delays.forEachKeyValue(
                            (eventTimestampNs, delay) -> sorted.merge(
                                    ZonedDateTime.ofInstant(Instant.ofEpochMilli(startTimeMs + (eventTimestampNs - startTimeNs) / 1_000_000), ZoneId.systemDefault()),
                                    delay,
                                    Math::max));

                    container.resetExchangeCore();

                    if (!EPSILON_GC) {
                        System.gc();
                        Thread.sleep(500);
                    }

                    return sorted;

                } catch (InterruptedException ex) {
                    throw new IllegalStateException(ex);
                }
            };

            container.executeTestingThread(() -> {

                log.debug("Warming up {} cycles...", warmupCycles);
                IntStream.range(0, warmupCycles)
                        .mapToObj(i -> testIteration.apply(targetTps))
                        .forEach(res -> log.debug("warming up ({} hiccups)", res.size()));

                log.debug("Warmup done, starting tests");
                IntStream.range(0, 10000)
                        .mapToObj(i -> testIteration.apply(targetTps))
                        .forEach(res -> {
                            if (res.isEmpty()) {
                                log.debug("no hiccups");
                            } else {
                                log.debug("------------------ {} hiccups -------------------", res.size());
                                res.forEach((timestamp, delay) -> log.debug("{}: {}µs", timestamp.toLocalTime(), delay / 1000));
                            }
                        });

                return null;
            });
        }
    }

}


