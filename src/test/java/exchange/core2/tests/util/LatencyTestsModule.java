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
import org.HdrHistogram.Histogram;
import org.HdrHistogram.SingleWriterRecorder;
import org.agrona.collections.MutableInteger;
import org.agrona.collections.MutableLong;
import org.eclipse.collections.impl.map.mutable.primitive.LongLongHashMap;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.io.FileNotFoundException;
import java.io.PrintStream;
import java.lang.management.GarbageCollectorMXBean;
import java.lang.management.ManagementFactory;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.util.*;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BiFunction;
import java.util.function.Function;
import java.util.function.IntFunction;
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

    public static void latencyTestImpl(final PerformanceConfiguration performanceCfg,
                                       final TestDataParameters testDataParameters,
                                       final InitialStateConfiguration initialStateCfg,
                                       final SerializationConfiguration serializationCfg,
                                       final int warmupCycles) {

        final int targetTps = 200_000; // transactions per second
        final int targetTpsStep = 100_000;

        final int warmupTps = 1_000_000;

        final ExchangeTestContainer.TestDataFutures testDataFutures = ExchangeTestContainer.prepareTestDataAsync(testDataParameters, 1);

        try (final ExchangeTestContainer container = ExchangeTestContainer.create(performanceCfg, initialStateCfg, serializationCfg)) {

            final ExchangeApi api = container.getApi();
            final SingleWriterRecorder hdrRecorder = new SingleWriterRecorder(Integer.MAX_VALUE, 2);
            final Histogram reusableHistogram = new Histogram(Integer.MAX_VALUE, 2);
            final long[][] plannedNsHolder = new long[1][];
            final boolean[] verifiedOnce = new boolean[1];

            // TODO validate each command's result code.

            final BiFunction<Integer, Boolean, Boolean> testIteration = (tps, warmup) -> {
                try {
                    container.loadSymbolsUsersAndPrefillOrdersNoLog(testDataFutures);

                    final TestOrdersGenerator.MultiSymbolGenResult genResult = testDataFutures.genResult.join();

                    final CountDownLatch latchBenchmark = new CountDownLatch(genResult.getBenchmarkCommandsSize());

                    // The exchange assigns cmd.timestamp, so the planned send times are kept here, by command index:
                    // results arrive in the order of submission.
                    final List<ApiCommand> benchmarkCommands = genResult.getApiCommandsBenchmark().join();
                    long[] plannedNs = plannedNsHolder[0];
                    if (plannedNs == null || plannedNs.length != benchmarkCommands.size()) {
                        plannedNs = new long[benchmarkCommands.size()];
                        plannedNsHolder[0] = plannedNs;
                    }
                    final long[] plannedNsRef = plannedNs;
                    final MutableInteger received = new MutableInteger(0);

                    container.setConsumer((cmd, seq) -> {
                        final long latency = System.nanoTime() - plannedNsRef[received.value++];
                        hdrRecorder.recordValue(Math.min(latency, Integer.MAX_VALUE));
                        latchBenchmark.countDown();
                    });

                    final int nanosPerCmd = 1_000_000_000 / tps;
                    final long startTimeMs = System.currentTimeMillis();

                    long plannedTimestamp = System.nanoTime();

                    for (int i = 0; i < plannedNsRef.length; i++) {
                        while (System.nanoTime() < plannedTimestamp) {
                            // spin until its time to send next command
                        }
                        plannedNsRef[i] = plannedTimestamp;
                        api.submitCommand(benchmarkCommands.get(i));
                        plannedTimestamp += nanosPerCmd;
                    }

                    latchBenchmark.await();
                    container.setConsumer((cmd, seq) -> {
                    });

                    final long processingTimeMs = System.currentTimeMillis() - startTimeMs;
                    final float perfMt = (float) genResult.getBenchmarkCommandsSize() / (float) processingTimeMs / 1000.0f;
                    String tag = String.format("%.3f MT/s", perfMt);
                    hdrRecorder.getIntervalHistogramInto(reusableHistogram);
                    log.info("{} {}", tag, LatencyTools.createLatencyReportFast(reusableHistogram));

                    // Check the final L2 order book for each symbol (skip redundant checks during warm-up).
                    if (!warmup && (VERIFY_EVERY_ITERATION || !verifiedOnce[0])) {
                        verifiedOnce[0] = true;
                        testDataFutures.coreSymbolSpecifications.join().forEach(
                                symbol -> assertEquals(
                                        testDataFutures.getGenResult().join().getGenResults().get(symbol.symbolId).getFinalOrderBookSnapshot(),
                                        container.requestCurrentOrderBook(symbol.symbolId)));
                    }

                    // TODO compare events, balances, positions

                    if (WRITE_HDR_HISTOGRAMS) {
                        final PrintStream printStream = new PrintStream(new File(System.currentTimeMillis() + "-" + perfMt + ".perc"));
                        //log.info("HDR 50%:{}", hdr.getValueAtPercentile(50));
                        reusableHistogram.outputPercentileDistribution(printStream, 1000.0);
                    }

                    container.resetExchangeCore();

                    if (!EPSILON_GC) {
                        System.gc();
                        Thread.sleep(500);
                    }

                    // End the measured sweep when median latency reaches 10 ms.
                    return warmup || reusableHistogram.getValueAtPercentile(50.0) < 10_000_000;

                } catch (InterruptedException | FileNotFoundException ex) {
                    throw new IllegalStateException(ex);
                }
            };

            container.executeTestingThread(() -> {
                log.debug("Warming up {} cycles...", warmupCycles);
                IntStream.range(0, warmupCycles)
                        .forEach(i -> testIteration.apply(warmupTps, true));
                log.debug("Warmup done, starting tests");

                return IntStream.range(0, 10000)
                        .map(i -> targetTps + targetTpsStep * i)
                        .mapToObj(tps -> testIteration.apply(tps, false))
                        .allMatch(x -> x);
            });
        }
    }

    public static void individualLatencyTest(final PerformanceConfiguration performanceConfiguration,
                                             final TestDataParameters testDataParameters,
                                             final InitialStateConfiguration initialStateConfiguration) {

        final ExchangeTestContainer.TestDataFutures testDataFutures = ExchangeTestContainer.prepareTestDataAsync(testDataParameters, 1);

        final int[][] minLatenciesHolder = new int[1][];
        final int[][] latenciesHolder = new int[1][];
        final int[][] matcherEventsHolder = new int[1][];
        final long[][] submittedNsHolder = new long[1][];

        final Map<Class<? extends ApiCommand>, SingleWriterRecorder> commandsClassLatencies = new HashMap<>();
        final SingleWriterRecorder placeIocLatencies = new SingleWriterRecorder(Integer.MAX_VALUE, 2);
        final SingleWriterRecorder placeGtcLatencies = new SingleWriterRecorder(Integer.MAX_VALUE, 2);
        final SingleWriterRecorder moveOrderEvts0 = new SingleWriterRecorder(Integer.MAX_VALUE, 2);
        final SingleWriterRecorder moveOrderEvts1 = new SingleWriterRecorder(Integer.MAX_VALUE, 2);
        final SingleWriterRecorder moveOrderEvts2 = new SingleWriterRecorder(Integer.MAX_VALUE, 2);
        final SingleWriterRecorder minLatenciesHdr = new SingleWriterRecorder(Integer.MAX_VALUE, 2);
        final Histogram reusableHistogram = new Histogram(Integer.MAX_VALUE, 2);
        final int slowestLimit = 100;
        final PriorityQueue<SlowCommandRecord> slowestHeap = new PriorityQueue<>(slowestLimit + 1, COMPARATOR_LATENCY_ASC);

        try (final ExchangeTestContainer container = ExchangeTestContainer.create(performanceConfiguration, initialStateConfiguration, SerializationConfiguration.DEFAULT)) {

            final Function<Integer, Boolean> testIteration = (step) -> {

                try {
                    final ExchangeApi api = container.getApi();

                    container.loadSymbolsUsersAndPrefillOrdersNoLog(testDataFutures);

                    final TestOrdersGenerator.MultiSymbolGenResult genResult = testDataFutures.genResult.join();

                    final List<ApiCommand> apiCommandsBenchmark = genResult.getApiCommandsBenchmark().join();
                    final int cmdCount = apiCommandsBenchmark.size();
                    if (minLatenciesHolder[0] == null || minLatenciesHolder[0].length != cmdCount) {
                        minLatenciesHolder[0] = new int[cmdCount];
                        Arrays.fill(minLatenciesHolder[0], Integer.MAX_VALUE);
                        latenciesHolder[0] = new int[cmdCount];
                        matcherEventsHolder[0] = new int[cmdCount];
                        submittedNsHolder[0] = new long[cmdCount];
                    } else {
                        Arrays.fill(matcherEventsHolder[0], 0);
                    }
                    final int[] minLatencies = minLatenciesHolder[0];
                    final int[] latencies = latenciesHolder[0];
                    final int[] matcherEvents = matcherEventsHolder[0];
                    // send times by command index; the exchange assigns cmd.timestamp
                    final long[] submittedNs = submittedNsHolder[0];
                    MutableInteger counter = new MutableInteger(0);

                    final AtomicLong orderProgressCounter = new AtomicLong(0);
                    container.setConsumer((cmd, seq) -> {

                        int i = counter.value++;
                        orderProgressCounter.lazySet(i + 1);

                        final long latency = System.nanoTime() - submittedNs[i];
                        long lat = Math.min(latency, Integer.MAX_VALUE);

                        latencies[i] = (int) lat;


                        MatcherTradeEvent matcherEvent = cmd.matcherEvent;
                        while (matcherEvent != null) {
                            matcherEvent = matcherEvent.nextEvent;
                            matcherEvents[i]++;
                        }

                        if (cmd.resultCode != CommandResultCode.SUCCESS) {
                            throw new IllegalStateException();
                        }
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

                    slowestHeap.clear();

                    for (int i = 0; i < cmdCount; i++) {
                        final int latency = latencies[i];
                        final int minLatency = Math.min(minLatencies[i], latency);
                        minLatencies[i] = minLatency;
                        minLatenciesHdr.recordValue(minLatency);

                        final int matcherEventsNum = matcherEvents[i];
                        final ApiCommand apiCommand = apiCommandsBenchmark.get(i);
                        final Class<? extends ApiCommand> aClass = apiCommand.getClass();
                        SingleWriterRecorder hdrSvr = commandsClassLatencies.get(aClass);
                        if (hdrSvr == null) {
                            hdrSvr = new SingleWriterRecorder(Integer.MAX_VALUE, 2);
                            commandsClassLatencies.put(aClass, hdrSvr);
                        }
                        hdrSvr.recordValue(minLatency);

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
                    minLatenciesHdr.getIntervalHistogramInto(reusableHistogram);
                    log.info("  Theoretical {}", LatencyTools.createLatencyReportFast(reusableHistogram));
                    commandsClassLatencies.forEach((cls, hdr) -> {
                        hdr.getIntervalHistogramInto(reusableHistogram);
                        log.info("  {} {}", cls.getSimpleName(), LatencyTools.createLatencyReportFast(reusableHistogram));
                    });
                    placeGtcLatencies.getIntervalHistogramInto(reusableHistogram);
                    log.info("  Place GTC   {}", LatencyTools.createLatencyReportFast(reusableHistogram));
                    placeIocLatencies.getIntervalHistogramInto(reusableHistogram);
                    log.info("  Place IOC   {}", LatencyTools.createLatencyReportFast(reusableHistogram));
                    moveOrderEvts0.getIntervalHistogramInto(reusableHistogram);
                    log.info("  Move 0  evt {}", LatencyTools.createLatencyReportFast(reusableHistogram));
                    moveOrderEvts1.getIntervalHistogramInto(reusableHistogram);
                    log.info("  Move 1  evt {}", LatencyTools.createLatencyReportFast(reusableHistogram));
                    moveOrderEvts2.getIntervalHistogramInto(reusableHistogram);
                    log.info("  Move 2+ evt {}", LatencyTools.createLatencyReportFast(reusableHistogram));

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
            final long[][] plannedNsHolder = new long[1][];

            final IntFunction<TreeMap<ZonedDateTime, Long>> testIteration = tps -> {
                try {
                    container.loadSymbolsUsersAndPrefillOrdersNoLog(testDataFutures);

                    final TestOrdersGenerator.MultiSymbolGenResult genResult = testDataFutures.genResult.join();

                    final LongLongHashMap hiccupTimestampsNs = new LongLongHashMap(10000);
                    final CountDownLatch latchBenchmark = new CountDownLatch(genResult.getBenchmarkCommandsSize());

                    final MutableLong nextHiccupAcceptTimestampNs = new MutableLong(0);

                    // planned send times by command index; the exchange assigns cmd.timestamp
                    final List<ApiCommand> benchmarkCommands = genResult.getApiCommandsBenchmark().join();
                    long[] plannedNs = plannedNsHolder[0];
                    if (plannedNs == null || plannedNs.length != benchmarkCommands.size()) {
                        plannedNs = new long[benchmarkCommands.size()];
                        plannedNsHolder[0] = plannedNs;
                    }
                    final long[] plannedNsRef = plannedNs;
                    final MutableInteger received = new MutableInteger(0);

                    container.setConsumer((cmd, seq) -> {
                        final long sentNs = plannedNsRef[received.value++];
                        latchBenchmark.countDown();
                        long now = System.nanoTime();
                        // skip other messages in delayed group
                        if (now < nextHiccupAcceptTimestampNs.value) {
                            return;
                        }
                        long diffNs = now - sentNs;
                        // register hiccup timestamps
                        if (diffNs > hiccupThresholdNs) {
                            hiccupTimestampsNs.put(sentNs, diffNs);
                            nextHiccupAcceptTimestampNs.value = sentNs + diffNs;
                        }
                    });

                    final long startTimeNs = System.nanoTime();
                    final long startTimeMs = System.currentTimeMillis();
                    final int nanosPerCmd = 1_000_000_000 / tps;

                    long plannedTimestamp = System.nanoTime();

                    for (int i = 0; i < plannedNsRef.length; i++) {
                        // spin until its time to send next command
                        while (System.nanoTime() < plannedTimestamp) ;

                        plannedNsRef[i] = plannedTimestamp;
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
                    hiccupTimestampsNs.forEachKeyValue(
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

                log.debug("Warming up {} cycles...", 3_000_000);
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


