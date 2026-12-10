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

            // TODO validate each command's result code.

            final BiFunction<Integer, Boolean, Boolean> testIteration = (tps, warmup) -> {
                try {
                    container.loadSymbolsUsersAndPrefillOrdersNoLog(testDataFutures);

                    // collect the prefill garbage now, so that no young pause falls into the measured phase
                    System.gc();

                    final TestOrdersGenerator.MultiSymbolGenResult genResult = testDataFutures.genResult.join();

                    final CountDownLatch latchBenchmark = new CountDownLatch(genResult.getBenchmarkCommandsSize());

                    // The exchange assigns cmd.timestamp, so the planned send times are kept here, by command index:
                    // results arrive in the order of submission.
                    final List<ApiCommand> benchmarkCommands = genResult.getApiCommandsBenchmark().join();
                    final long[] plannedNs = new long[benchmarkCommands.size()];
                    final MutableInteger received = new MutableInteger(0);

                    container.setConsumer((cmd, seq) -> {
                        final long latency = System.nanoTime() - plannedNs[received.value++];
                        hdrRecorder.recordValue(Math.min(latency, Integer.MAX_VALUE));
                        latchBenchmark.countDown();
                    });

                    final int nanosPerCmd = 1_000_000_000 / tps;
                    final PerfWindowMonitor window = PerfWindowMonitor.start();
                    final long startTimeMs = System.currentTimeMillis();

                    long plannedTimestamp = System.nanoTime();

                    for (int i = 0; i < plannedNs.length; i++) {
                        while (System.nanoTime() < plannedTimestamp) {
                            // spin until its time to send next command
                        }
                        plannedNs[i] = plannedTimestamp;
                        api.submitCommand(benchmarkCommands.get(i));
                        plannedTimestamp += nanosPerCmd;
                    }

                    latchBenchmark.await();
                    final PerfWindowMonitor.Result windowResult = window.stop(plannedNs.length);
                    container.setConsumer((cmd, seq) -> {
                    });

                    final long processingTimeMs = System.currentTimeMillis() - startTimeMs;
                    final float perfMt = (float) genResult.getBenchmarkCommandsSize() / (float) processingTimeMs / 1000.0f;
                    String tag = String.format("%.3f MT/s", perfMt);
                    final Histogram histogram = hdrRecorder.getIntervalHistogram();
                    log.info("{} {} | {}", tag, LatencyTools.createLatencyReportFast(histogram), windowResult);
                    windowResult.check(log, (warmup ? "warm-up at " : "") + tps + " cmd/s", PerfWindowMonitor.STRICT && !warmup);

                    // Check the final L2 order book for each symbol.
                    testDataFutures.coreSymbolSpecifications.join().forEach(
                            symbol -> assertEquals(
                                    testDataFutures.getGenResult().join().getGenResults().get(symbol.symbolId).getFinalOrderBookSnapshot(),
                                    container.requestCurrentOrderBook(symbol.symbolId)));

                    // TODO compare events, balances, positions

                    if (WRITE_HDR_HISTOGRAMS) {
                        final PrintStream printStream = new PrintStream(new File(System.currentTimeMillis() + "-" + perfMt + ".perc"));
                        //log.info("HDR 50%:{}", hdr.getValueAtPercentile(50));
                        histogram.outputPercentileDistribution(printStream, 1000.0);
                    }

                    container.resetExchangeCore();

                    System.gc();
                    Thread.sleep(500);

                    // End the measured sweep when median latency reaches 10 ms.
                    return warmup || histogram.getValueAtPercentile(50.0) < 10_000_000;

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

        // minimum latency per command index over all steps; sized by the benchmark list on the first step,
        // because the generator can add commands beyond totalTransactionsNumber
        final int[][] minLatenciesHolder = new int[1][];

        try (final ExchangeTestContainer container = ExchangeTestContainer.create(performanceConfiguration, initialStateConfiguration, SerializationConfiguration.DEFAULT)) {

            final Function<Integer, Boolean> testIteration = (step) -> {

                try {
                    final ExchangeApi api = container.getApi();

                    container.loadSymbolsUsersAndPrefillOrdersNoLog(testDataFutures);

                    // collect the prefill garbage now, so that no young pause falls into the measured phase
                    System.gc();

                    final TestOrdersGenerator.MultiSymbolGenResult genResult = testDataFutures.genResult.join();

                    final List<ApiCommand> apiCommandsBenchmark = genResult.getApiCommandsBenchmark().join();
                    if (minLatenciesHolder[0] == null) {
                        minLatenciesHolder[0] = new int[apiCommandsBenchmark.size()];
                        Arrays.fill(minLatenciesHolder[0], Integer.MAX_VALUE);
                    }
                    final int[] minLatencies = minLatenciesHolder[0];
                    final int[] latencies = new int[apiCommandsBenchmark.size()];
                    final int[] matcherEvents = new int[apiCommandsBenchmark.size()];
                    // send times by command index; the exchange assigns cmd.timestamp
                    final long[] submittedNs = new long[apiCommandsBenchmark.size()];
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

                    final PerfWindowMonitor window = PerfWindowMonitor.start();
                    for (int i = 0; i < submittedNs.length; i++) {
                        submittedNs[i] = System.nanoTime();
                        api.submitCommand(apiCommandsBenchmark.get(i));
                        while (orderProgressCounter.get() != i + 1) {
                            // spin until command is processed
                        }
                    }
                    final PerfWindowMonitor.Result windowResult = window.stop(submittedNs.length);

                    container.setConsumer((cmd, seq) -> {
                    });

                    final Map<Class<? extends ApiCommand>, SingleWriterRecorder> commandsClassLatencies = new HashMap<>();

                    SingleWriterRecorder placeIocLatencies = new SingleWriterRecorder(Integer.MAX_VALUE, 2);
                    SingleWriterRecorder placeGtcLatencies = new SingleWriterRecorder(Integer.MAX_VALUE, 2);
                    SingleWriterRecorder moveOrderEvts0 = new SingleWriterRecorder(Integer.MAX_VALUE, 2);
                    SingleWriterRecorder moveOrderEvts1 = new SingleWriterRecorder(Integer.MAX_VALUE, 2);
                    SingleWriterRecorder moveOrderEvts2 = new SingleWriterRecorder(Integer.MAX_VALUE, 2);

                    SingleWriterRecorder minLatenciesHdr = new SingleWriterRecorder(Integer.MAX_VALUE, 2);

                    // TODO change to case based
                    List<SlowCommandRecord> slowCommands = new ArrayList<>(apiCommandsBenchmark.size());

                    for (int i = 0; i < apiCommandsBenchmark.size(); i++) {
                        final int latency = latencies[i];
                        final int minLatency = Math.min(minLatencies[i], latency);
                        minLatencies[i] = minLatency;
                        minLatenciesHdr.recordValue(minLatency);

                        final int matcherEventsNum = matcherEvents[i];
                        final ApiCommand apiCommand = apiCommandsBenchmark.get(i);
                        final Class<? extends ApiCommand> aClass = apiCommand.getClass();
                        final SingleWriterRecorder hdrSvr = commandsClassLatencies.compute(aClass, (k, v) -> v == null
                                ? (new SingleWriterRecorder(Integer.MAX_VALUE, 2))
                                : v);
                        hdrSvr.recordValue(minLatency);

                        slowCommands.add(new SlowCommandRecord(minLatency, i, apiCommand, matcherEventsNum));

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
                    log.info("step {}: {}", step, windowResult);
                    windowResult.check(log, "step " + step);
                    log.info("command independent latencies:");
                    log.info("  Theoretical {}", LatencyTools.createLatencyReportFast(minLatenciesHdr.getIntervalHistogram()));
                    commandsClassLatencies.forEach((cls, hdr) -> {
                        log.info("  {} {}", cls.getSimpleName(), LatencyTools.createLatencyReportFast(hdr.getIntervalHistogram()));
                    });
                    log.info("  Place GTC   {}", LatencyTools.createLatencyReportFast(placeGtcLatencies.getIntervalHistogram()));
                    log.info("  Place IOC   {}", LatencyTools.createLatencyReportFast(placeIocLatencies.getIntervalHistogram()));
                    log.info("  Move 0  evt {}", LatencyTools.createLatencyReportFast(moveOrderEvts0.getIntervalHistogram()));
                    log.info("  Move 1  evt {}", LatencyTools.createLatencyReportFast(moveOrderEvts1.getIntervalHistogram()));
                    log.info("  Move 2+ evt {}", LatencyTools.createLatencyReportFast(moveOrderEvts2.getIntervalHistogram()));

                    slowCommands.sort(COMPARATOR_LATENCY_DESC);

                    log.info("Slowest commands (theoretical):");
                    slowCommands.stream().limit(100).forEach(
                            p -> log.info("{}. {} {} events:{} {}",
                                    String.format("%06X", p.seqNumber), LatencyTools.formatNanos(p.minLatency), p.apiCommand, p.eventsNum,
                                    p.eventsNum > 1 ? String.format("(%dns per matching)", p.minLatency / p.eventsNum) : ""));

                    container.resetExchangeCore();

                    System.gc();
                    Thread.sleep(500);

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

    private static Comparator<SlowCommandRecord> COMPARATOR_LATENCY_DESC = Comparator.<SlowCommandRecord>comparingInt(c -> c.minLatency).reversed();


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

            final IntFunction<HiccupIteration> testIteration = tps -> {
                try {
                    container.loadSymbolsUsersAndPrefillOrdersNoLog(testDataFutures);

                    // collect the prefill garbage now, so that a pause in the measured phase comes from the exchange
                    System.gc();

                    final TestOrdersGenerator.MultiSymbolGenResult genResult = testDataFutures.genResult.join();

                    final LongLongHashMap hiccupTimestampsNs = new LongLongHashMap(10000);
                    final CountDownLatch latchBenchmark = new CountDownLatch(genResult.getBenchmarkCommandsSize());

                    final MutableLong nextHiccupAcceptTimestampNs = new MutableLong(0);

                    // planned send times by command index; the exchange assigns cmd.timestamp
                    final List<ApiCommand> benchmarkCommands = genResult.getApiCommandsBenchmark().join();
                    final long[] plannedNs = new long[benchmarkCommands.size()];
                    final MutableInteger received = new MutableInteger(0);

                    container.setConsumer((cmd, seq) -> {
                        final long sentNs = plannedNs[received.value++];
                        final long now = System.nanoTime();
                        // messages of an already registered delayed group are not registered again,
                        // but every message counts down, otherwise the latch never opens after a hiccup
                        if (now >= nextHiccupAcceptTimestampNs.value) {
                            final long diffNs = now - sentNs;
                            if (diffNs > hiccupThresholdNs) {
                                hiccupTimestampsNs.put(sentNs, diffNs);
                                nextHiccupAcceptTimestampNs.value = sentNs + diffNs;
                            }
                        }
                        latchBenchmark.countDown();
                    });

                    final PerfWindowMonitor window = PerfWindowMonitor.start();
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
                    final PerfWindowMonitor.Result windowResult = window.stop(plannedNs.length);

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

                    System.gc();
                    Thread.sleep(500);

                    return new HiccupIteration(sorted, windowResult);

                } catch (InterruptedException ex) {
                    throw new IllegalStateException(ex);
                }
            };

            // about 6 s per iteration at 500K commands/s; the default runs for hours
            final int iterations = Integer.getInteger("exchange.hiccups.iterations", 10000);

            container.executeTestingThread(() -> {

                log.debug("Warming up {} cycles...", warmupCycles);
                IntStream.range(0, warmupCycles)
                        .mapToObj(i -> testIteration.apply(targetTps))
                        .forEach(res -> log.debug("warming up ({} hiccups) | {}", res.hiccups().size(), res.window()));

                log.debug("Warmup done, starting {} iterations", iterations);
                IntStream.range(0, iterations)
                        .mapToObj(i -> testIteration.apply(targetTps))
                        .forEach(res -> {
                            // a pause in this window is a hiccup to report, so it is never a failure here
                            res.window().check(log, "hiccup iteration", false);
                            if (res.hiccups().isEmpty()) {
                                log.debug("no hiccups | {}", res.window());
                            } else {
                                log.debug("------------------ {} hiccups ------------------- | {}", res.hiccups().size(), res.window());
                                res.hiccups().forEach((timestamp, delay) -> log.debug("{}: {}µs", timestamp.toLocalTime(), delay / 1000));
                            }
                        });

                return null;
            });
        }
    }

    private record HiccupIteration(TreeMap<ZonedDateTime, Long> hiccups, PerfWindowMonitor.Result window) {
    }

}


