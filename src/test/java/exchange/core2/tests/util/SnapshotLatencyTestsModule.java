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

import exchange.core2.core.ExchangeApi;
import exchange.core2.core.common.api.ApiCommand;
import exchange.core2.core.common.api.ApiPersistState;
import exchange.core2.core.common.cmd.CommandResultCode;
import exchange.core2.core.common.cmd.OrderCommandType;
import exchange.core2.core.common.config.InitialStateConfiguration;
import exchange.core2.core.common.config.PerformanceConfiguration;
import exchange.core2.core.common.config.SerializationConfiguration;
import exchange.core2.core.processors.journaling.DiskSerializationProcessor;
import exchange.core2.core.processors.journaling.DiskSerializationProcessorConfiguration;
import org.HdrHistogram.Histogram;
import org.agrona.collections.MutableInteger;
import org.agrona.collections.MutableLong;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.function.Predicate;
import java.util.function.ToLongFunction;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Measures order latency degradation and direct {@link ApiPersistState} command latency
 * while taking a disk snapshot under sustained open-loop load.
 */
public final class SnapshotLatencyTestsModule {

    private static final Logger log = LoggerFactory.getLogger(SnapshotLatencyTestsModule.class);

    public static final String STORAGE_FOLDER_PROPERTY = "exchange.snapshot.folder";
    public static final String TARGET_TPS_PROPERTY = "exchange.snapshot.targetTps";
    public static final String WARMUP_CYCLES_PROPERTY = "exchange.snapshot.warmupCycles";
    public static final String MEASURED_ITERATIONS_PROPERTY = "exchange.snapshot.iterations";

    private static final long HIGHEST_TRACKABLE_NS = TimeUnit.SECONDS.toNanos(60);
    private static final int HISTOGRAM_SIG_DIGITS = 3;

    private static final long DEGRADED_THRESHOLD_NS = TimeUnit.MILLISECONDS.toNanos(1);
    private static final long SEVERE_THRESHOLD_NS = TimeUnit.MILLISECONDS.toNanos(10);
    static final int RECOVERY_STREAK_LENGTH = 1_024;

    private SnapshotLatencyTestsModule() {
    }

    static final class RecoveryTracker {
        long delayedOver1Ms;
        long delayedOver10Ms;
        private int cleanStreak;
        private long streakStartDoneNs;
        private long recoveredDoneNs;
        private boolean recovered;

        void record(final long latencyNs, final long doneNs) {
            if (latencyNs > DEGRADED_THRESHOLD_NS) {
                delayedOver1Ms++;
                if (latencyNs > SEVERE_THRESHOLD_NS) {
                    delayedOver10Ms++;
                }
                if (!recovered) {
                    cleanStreak = 0;
                }
            } else if (delayedOver1Ms > 0L && !recovered) {
                if (cleanStreak == 0) {
                    streakStartDoneNs = doneNs;
                }
                if (++cleanStreak >= RECOVERY_STREAK_LENGTH) {
                    recovered = true;
                    recoveredDoneNs = streakStartDoneNs;
                }
            }
        }

        boolean isRecovered() {
            return delayedOver1Ms == 0L || recovered;
        }

        long impactDurationNs(final long snapshotSubmitNs) {
            if (delayedOver1Ms == 0L) {
                return 0L;
            }
            return recovered ? Math.max(0L, recoveredDoneNs - snapshotSubmitNs) : -1L;
        }

        long drainAfterSnapshotNs(final long persistRiskDoneNs) {
            if (delayedOver1Ms == 0L) {
                return 0L;
            }
            return recovered ? Math.max(0L, recoveredDoneNs - persistRiskDoneNs) : -1L;
        }
    }

    public record IterationMetrics(
            int iteration,
            boolean warmup,
            int targetTps,
            double achievedMtps,
            long snapshotPublishNs,
            long snapshotQueueWaitNs,
            long persistMatchingLatencyNs,
            long persistMatchingExecNs,
            long persistTotalLatencyNs,
            long persistTotalExecNs,
            long meSnapshotBytes,
            long reSnapshotBytes,
            long delayedOver1Ms,
            long delayedOver10Ms,
            long latencyOverflowCount,
            boolean recovered,
            long impactDurationNs,
            long drainAfterSnapshotNs,
            long preCount,
            long duringCount,
            long postCount,
            Histogram preSnapshotHistogram,
            Histogram duringSnapshotHistogram,
            Histogram postSnapshotHistogram,
            Histogram overallHistogram) {

        public long totalSnapshotBytes() {
            return meSnapshotBytes + reSnapshotBytes;
        }

        public double snapshotThroughputMBs() {
            final long durationNs = persistTotalExecNs > 0L ? persistTotalExecNs : persistTotalLatencyNs;
            if (durationNs <= 0L) {
                return 0.0;
            }
            return (totalSnapshotBytes() / (1024.0 * 1024.0)) / (durationNs / 1_000_000_000.0);
        }
    }

    public static List<IterationMetrics> snapshotLatencyTestImpl(
            final PerformanceConfiguration performanceCfg,
            final TestDataParameters testDataParameters,
            final boolean enableJournaling,
            final int defaultTargetTps,
            final double snapshotTriggerFraction,
            final int defaultWarmupCycles,
            final int defaultMeasuredIterations) {

        final int targetTps = Integer.getInteger(TARGET_TPS_PROPERTY, defaultTargetTps);
        final int warmupCycles = Integer.getInteger(WARMUP_CYCLES_PROPERTY, defaultWarmupCycles);
        final int measuredIterations = Integer.getInteger(MEASURED_ITERATIONS_PROPERTY, defaultMeasuredIterations);
        final Path storageDir = Paths.get(System.getProperty(
                STORAGE_FOLDER_PROPERTY,
                DiskSerializationProcessorConfiguration.DEFAULT_FOLDER));

        return snapshotLatencyTestImpl(
                performanceCfg,
                testDataParameters,
                enableJournaling,
                targetTps,
                snapshotTriggerFraction,
                warmupCycles,
                measuredIterations,
                storageDir);
    }

    public static List<IterationMetrics> snapshotLatencyTestImpl(
            final PerformanceConfiguration performanceCfg,
            final TestDataParameters testDataParameters,
            final boolean enableJournaling,
            final int targetTps,
            final double snapshotTriggerFraction,
            final int warmupCycles,
            final int measuredIterations,
            final Path storageDir) {

        if (targetTps <= 0) {
            throw new IllegalArgumentException("targetTps must be positive: " + targetTps);
        }
        if (snapshotTriggerFraction <= 0.0 || snapshotTriggerFraction >= 1.0) {
            throw new IllegalArgumentException("snapshotTriggerFraction must be in (0, 1): " + snapshotTriggerFraction);
        }
        if (warmupCycles < 0 || measuredIterations <= 0) {
            throw new IllegalArgumentException(
                    "Invalid iteration counts: warmupCycles=" + warmupCycles + ", measuredIterations=" + measuredIterations);
        }

        ensureDirectoryExists(storageDir);

        final String exchangeId = "SNAPLAT_" + ExchangeTestContainer.timeBasedExchangeId();
        final InitialStateConfiguration initStateCfg = enableJournaling
                ? InitialStateConfiguration.cleanStartJournaling(exchangeId)
                : InitialStateConfiguration.cleanStart(exchangeId);

        final DiskSerializationProcessorConfiguration diskCfg = DiskSerializationProcessorConfiguration.builder()
                .storageFolder(storageDir.toString())
                .snapshotLz4CompressorFactory(DiskSerializationProcessorConfiguration.LZ4_FAST)
                .journalFileMaxSize(4000L * 1024 * 1024)
                .journalBufferSize(256 * 1024)
                .journalBatchCompressThreshold(2048)
                .journalLz4CompressorFactory(DiskSerializationProcessorConfiguration.LZ4_FAST)
                .build();

        final SerializationConfiguration serializationCfg = SerializationConfiguration.builder()
                .enableJournaling(enableJournaling)
                .serializationProcessorFactory(exchangeCfg -> new DiskSerializationProcessor(exchangeCfg, diskCfg))
                .build();

        log.info("Preparing test data: symbols={}, accounts={}, targetOrders={}, benchmarkCmds={}, targetTps={}, warmup={}, measured={}, pipeline={}, journaling={}",
                testDataParameters.numSymbols,
                testDataParameters.numAccounts,
                testDataParameters.targetOrderBookOrdersTotal,
                testDataParameters.totalTransactionsNumber,
                targetTps,
                warmupCycles,
                measuredIterations,
                performanceCfg.getPipelineType(),
                enableJournaling);

        final ExchangeTestContainer.TestDataFutures testDataFutures = ExchangeTestContainer.prepareTestDataAsync(testDataParameters, 1);
        final List<IterationMetrics> measuredResults = new ArrayList<>(measuredIterations);

        try {
            try (ExchangeTestContainer container = ExchangeTestContainer.create(performanceCfg, initStateCfg, serializationCfg)) {
                final ExchangeApi api = container.getApi();
                final long baseSnapshotId = System.currentTimeMillis() * 1000L;
                final int totalIterations = warmupCycles + measuredIterations;

                container.executeTestingThread(() -> {
                    long previousJournalSnapshotId = 0L;
                    for (int iter = 0; iter < totalIterations; iter++) {
                        final boolean warmup = iter < warmupCycles;
                        final int displayIndex = warmup ? iter + 1 : (iter - warmupCycles) + 1;
                        final long snapshotId = baseSnapshotId + iter + 1;

                        final IterationMetrics metrics = runSingleIteration(
                                container,
                                api,
                                performanceCfg,
                                testDataFutures,
                                storageDir,
                                exchangeId,
                                snapshotId,
                                targetTps,
                                snapshotTriggerFraction,
                                displayIndex,
                                warmup,
                                iter == 0);

                        if (enableJournaling) {
                            // Journal files for previousJournalSnapshotId were closed when PERSIST_STATE_RISK rotated to snapshotId.
                            deleteJournalFiles(storageDir, exchangeId, previousJournalSnapshotId);
                            previousJournalSnapshotId = snapshotId;
                        }

                        logIteration(metrics, warmup ? warmupCycles : measuredIterations);

                        if (!warmup) {
                            measuredResults.add(metrics);
                        }
                    }
                    return null;
                });
            }
        } finally {
            deleteExchangeFiles(storageDir, exchangeId);
        }

        if (!measuredResults.isEmpty()) {
            logSummary(measuredResults, performanceCfg, testDataParameters, enableJournaling);
        }

        return measuredResults;
    }

    private static IterationMetrics runSingleIteration(
            final ExchangeTestContainer container,
            final ExchangeApi api,
            final PerformanceConfiguration performanceCfg,
            final ExchangeTestContainer.TestDataFutures testDataFutures,
            final Path storageDir,
            final String exchangeId,
            final long snapshotId,
            final int targetTps,
            final double snapshotTriggerFraction,
            final int displayIndex,
            final boolean warmup,
            final boolean logLoad) {

        try {
            if (logLoad) {
                container.loadSymbolsUsersAndPrefillOrders(testDataFutures);
            } else {
                container.loadSymbolsUsersAndPrefillOrdersNoLog(testDataFutures);
            }

            // Collect prefill garbage before starting the open-loop latency measurement window.
            System.gc();
            Thread.sleep(200);

            final TestOrdersGenerator.MultiSymbolGenResult genResult = testDataFutures.genResult.join();
            final List<ApiCommand> benchmarkCommands = genResult.getApiCommandsBenchmark().join();
            final int totalCommands = benchmarkCommands.size();
            final int snapshotTriggerIdx = Math.max(1, Math.min(totalCommands - 1, (int) (totalCommands * snapshotTriggerFraction)));

            final long[] plannedNs = new long[totalCommands];
            final CountDownLatch latchBenchmark = new CountDownLatch(totalCommands);

            final Histogram preHist = new Histogram(HIGHEST_TRACKABLE_NS, HISTOGRAM_SIG_DIGITS);
            final Histogram duringHist = new Histogram(HIGHEST_TRACKABLE_NS, HISTOGRAM_SIG_DIGITS);
            final Histogram postHist = new Histogram(HIGHEST_TRACKABLE_NS, HISTOGRAM_SIG_DIGITS);

            final MutableLong snapshotSubmitNs = new MutableLong(0L);
            final MutableLong prevCmdDoneNs = new MutableLong(0L);
            final MutableLong persistMatchingDoneNs = new MutableLong(0L);
            final MutableLong persistRiskDoneNs = new MutableLong(0L);
            final CommandResultCode[] persistMatchingResult = new CommandResultCode[1];
            final CommandResultCode[] persistRiskResult = new CommandResultCode[1];

            final MutableInteger received = new MutableInteger(0);
            final MutableLong failedOrders = new MutableLong(0L);
            final MutableLong overflowCount = new MutableLong(0L);
            final RecoveryTracker recoveryTracker = new RecoveryTracker();

            container.setConsumer((cmd, seq) -> {
                final long nowNs = System.nanoTime();
                final OrderCommandType cmdType = cmd.command;

                if (cmdType == OrderCommandType.PERSIST_STATE_MATCHING) {
                    persistMatchingDoneNs.value = nowNs;
                    persistMatchingResult[0] = cmd.resultCode;
                    return;
                }
                if (cmdType == OrderCommandType.PERSIST_STATE_RISK) {
                    persistRiskDoneNs.value = nowNs;
                    persistRiskResult[0] = cmd.resultCode;
                    return;
                }

                final int idx = received.value++;
                if (cmd.resultCode != CommandResultCode.SUCCESS) {
                    failedOrders.value++;
                }

                final long sentNs = plannedNs[idx];
                long latencyNs = nowNs - sentNs;
                if (latencyNs < 0L) {
                    latencyNs = 0L;
                } else if (latencyNs > HIGHEST_TRACKABLE_NS) {
                    overflowCount.value++;
                    latencyNs = HIGHEST_TRACKABLE_NS;
                }

                if (idx < snapshotTriggerIdx) {
                    preHist.recordValue(latencyNs);
                    if (idx == snapshotTriggerIdx - 1) {
                        prevCmdDoneNs.value = nowNs;
                    }
                } else {
                    if (sentNs <= persistRiskDoneNs.value) {
                        duringHist.recordValue(latencyNs);
                    } else {
                        postHist.recordValue(latencyNs);
                    }

                    recoveryTracker.record(latencyNs, nowNs);
                }

                latchBenchmark.countDown();
            });

            final double nanosPerCmd = 1_000_000_000.0 / targetTps;
            final ApiPersistState persistCmd = ApiPersistState.builder().dumpId(snapshotId).build();

            final long runStartNs = System.nanoTime();
            long snapshotPublishNs = 0L;

            for (int i = 0; i < totalCommands; i++) {
                final long plannedTimestamp = runStartNs + (long) (i * nanosPerCmd);
                while (System.nanoTime() < plannedTimestamp) {
                    Thread.onSpinWait();
                }

                if (i == snapshotTriggerIdx) {
                    final long submitNs = System.nanoTime();
                    snapshotSubmitNs.value = submitNs;
                    api.submitCommand(persistCmd);
                    snapshotPublishNs = System.nanoTime() - submitNs;
                }

                plannedNs[i] = plannedTimestamp;
                api.submitCommand(benchmarkCommands.get(i));
            }

            latchBenchmark.await();
            final long runDurationNs = System.nanoTime() - runStartNs;

            container.setConsumer((cmd, seq) -> {
            });

            assertEquals(totalCommands, received.value, "Received benchmark command count mismatch");
            assertEquals(0L, failedOrders.value, "Benchmark order commands returned non-SUCCESS result codes");
            assertNotNull(persistMatchingResult[0], "PERSIST_STATE_MATCHING did not complete");
            assertNotNull(persistRiskResult[0], "PERSIST_STATE_RISK did not complete");
            assertEquals(CommandResultCode.ACCEPTED, persistMatchingResult[0], "PERSIST_STATE_MATCHING failed");
            assertEquals(CommandResultCode.SUCCESS, persistRiskResult[0], "PERSIST_STATE_RISK failed");

            final long persistMatchingLatencyNs = Math.max(0L, persistMatchingDoneNs.value - snapshotSubmitNs.value);
            final long persistTotalLatencyNs = Math.max(0L, persistRiskDoneNs.value - snapshotSubmitNs.value);
            final long snapshotExecStartNs = Math.max(snapshotSubmitNs.value, prevCmdDoneNs.value);
            final long snapshotQueueWaitNs = snapshotExecStartNs - snapshotSubmitNs.value;
            final long persistMatchingExecNs = Math.max(0L, persistMatchingDoneNs.value - snapshotExecStartNs);
            final long persistTotalExecNs = Math.max(0L, persistRiskDoneNs.value - snapshotExecStartNs);

            final long meBytes = measureAndValidateShardFiles(
                    storageDir, exchangeId, snapshotId, "ME", performanceCfg.getMatchingEnginesNum());
            final long reBytes = measureAndValidateShardFiles(
                    storageDir, exchangeId, snapshotId, "RE", performanceCfg.getRiskEnginesNum());

            // Delete snapshot shard files right after measuring so repeated runs do not fill disk.
            deleteSnapshotFiles(storageDir, exchangeId, snapshotId);

            // Validate post-run accounting and order books.
            assertTrue(container.totalBalanceReport().isGlobalBalancesAllZero(), "Global balance invariant failed after live snapshot");
            testDataFutures.coreSymbolSpecifications.join().forEach(
                    symbol -> assertEquals(
                            genResult.getGenResults().get(symbol.symbolId).getFinalOrderBookSnapshot(),
                            container.requestCurrentOrderBook(symbol.symbolId),
                            "Final order book mismatch for symbol " + symbol.symbolId));

            final Histogram overallHist = new Histogram(HIGHEST_TRACKABLE_NS, HISTOGRAM_SIG_DIGITS);
            overallHist.add(preHist);
            overallHist.add(duringHist);
            overallHist.add(postHist);

            final boolean isRecovered = recoveryTracker.isRecovered();
            final long impactDurationNs = recoveryTracker.impactDurationNs(snapshotSubmitNs.value);
            final long drainAfterSnapshotNs = recoveryTracker.drainAfterSnapshotNs(persistRiskDoneNs.value);

            final double achievedMtps = totalCommands / (runDurationNs / 1_000_000_000.0) / 1_000_000.0;

            container.resetExchangeCore();
            System.gc();
            Thread.sleep(300);

            return new IterationMetrics(
                    displayIndex,
                    warmup,
                    targetTps,
                    achievedMtps,
                    snapshotPublishNs,
                    snapshotQueueWaitNs,
                    persistMatchingLatencyNs,
                    persistMatchingExecNs,
                    persistTotalLatencyNs,
                    persistTotalExecNs,
                    meBytes,
                    reBytes,
                    recoveryTracker.delayedOver1Ms,
                    recoveryTracker.delayedOver10Ms,
                    overflowCount.value,
                    isRecovered,
                    impactDurationNs,
                    drainAfterSnapshotNs,
                    preHist.getTotalCount(),
                    duringHist.getTotalCount(),
                    postHist.getTotalCount(),
                    preHist,
                    duringHist,
                    postHist,
                    overallHist);

        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(ex);
        }
    }

    private static void logIteration(final IterationMetrics m, final int phaseTotal) {
        final String phase = m.warmup() ? "WARMUP" : "MEASURED";
        final String recoveryText = !m.recovered()
                ? "NOT_RECOVERED"
                : String.format(Locale.US, "%s (drain %s)",
                        LatencyTools.formatNanos(m.impactDurationNs()),
                        LatencyTools.formatNanos(m.drainAfterSnapshotNs()));

        log.info("[{} {}/{}] rate={} MT/s (target {} MT/s) | snapshotCmd={} (exec={}, ME={}, queue={}, pub={}) | size={} MB (ME={}, RE={}, {} MB/s) | >1ms={} >10ms={} recovery={}{}",
                phase,
                m.iteration(),
                phaseTotal,
                String.format(Locale.US, "%.3f", m.achievedMtps()),
                String.format(Locale.US, "%.2f", m.targetTps() / 1_000_000.0),
                LatencyTools.formatNanos(m.persistTotalLatencyNs()),
                LatencyTools.formatNanos(m.persistTotalExecNs()),
                LatencyTools.formatNanos(m.persistMatchingExecNs()),
                LatencyTools.formatNanos(m.snapshotQueueWaitNs()),
                LatencyTools.formatNanos(m.snapshotPublishNs()),
                String.format(Locale.US, "%.1f", m.totalSnapshotBytes() / (1024.0 * 1024.0)),
                String.format(Locale.US, "%.1f", m.meSnapshotBytes() / (1024.0 * 1024.0)),
                String.format(Locale.US, "%.1f", m.reSnapshotBytes() / (1024.0 * 1024.0)),
                String.format(Locale.US, "%.1f", m.snapshotThroughputMBs()),
                m.delayedOver1Ms(),
                m.delayedOver10Ms(),
                recoveryText,
                m.latencyOverflowCount() > 0 ? " OVERFLOW=" + m.latencyOverflowCount() : "");

        log.info("  pre-snap  (n={}): {}", m.preCount(), LatencyTools.createLatencyReportFast(m.preSnapshotHistogram()));
        log.info("  during    (n={}): {}", m.duringCount(),
                m.duringCount() > 0 ? LatencyTools.createLatencyReportFast(m.duringSnapshotHistogram()) : "empty");
        log.info("  post-snap (n={}): {}", m.postCount(),
                m.postCount() > 0 ? LatencyTools.createLatencyReportFast(m.postSnapshotHistogram()) : "empty");
        log.info("  overall   (n={}): {}", m.overallHistogram().getTotalCount(),
                LatencyTools.createLatencyReportFast(m.overallHistogram()));
    }

    private static void logSummary(final List<IterationMetrics> results,
                                   final PerformanceConfiguration performanceCfg,
                                   final TestDataParameters params,
                                   final boolean enableJournaling) {
        for (String line : formatSummaryLines(results, performanceCfg, params, enableJournaling)) {
            log.info(line);
        }
    }

    static List<String> formatSummaryLines(final List<IterationMetrics> results,
                                           final PerformanceConfiguration performanceCfg,
                                           final TestDataParameters params,
                                           final boolean enableJournaling) {
        final int n = results.size();
        final long[] snapTotal = results.stream().mapToLong(IterationMetrics::persistTotalLatencyNs).sorted().toArray();
        final long[] snapExec = results.stream().mapToLong(IterationMetrics::persistTotalExecNs).sorted().toArray();
        final long[] snapMe = results.stream().mapToLong(IterationMetrics::persistMatchingExecNs).sorted().toArray();
        final double[] snapMBs = results.stream().mapToDouble(IterationMetrics::snapshotThroughputMBs).sorted().toArray();

        final Predicate<IterationMetrics> hasPre = m -> m.preCount() > 0L;
        final Predicate<IterationMetrics> hasDuring = m -> m.duringCount() > 0L;
        final Predicate<IterationMetrics> hasPost = m -> m.postCount() > 0L;
        final Predicate<IterationMetrics> hasOverall = m -> m.overallHistogram().getTotalCount() > 0L;

        final long[] preP50 = sortedFilteredValues(results, hasPre, m -> m.preSnapshotHistogram().getValueAtPercentile(50.0));
        final long[] preP99 = sortedFilteredValues(results, hasPre, m -> m.preSnapshotHistogram().getValueAtPercentile(99.0));
        final long[] preP999 = sortedFilteredValues(results, hasPre, m -> m.preSnapshotHistogram().getValueAtPercentile(99.9));
        final long[] preP9999 = sortedFilteredValues(results, hasPre, m -> m.preSnapshotHistogram().getValueAtPercentile(99.99));
        final long[] preMax = sortedFilteredValues(results, hasPre, m -> m.preSnapshotHistogram().getMaxValue());

        final long[] duringP50 = sortedFilteredValues(results, hasDuring, m -> m.duringSnapshotHistogram().getValueAtPercentile(50.0));
        final long[] duringP99 = sortedFilteredValues(results, hasDuring, m -> m.duringSnapshotHistogram().getValueAtPercentile(99.0));
        final long[] duringP999 = sortedFilteredValues(results, hasDuring, m -> m.duringSnapshotHistogram().getValueAtPercentile(99.9));
        final long[] duringP9999 = sortedFilteredValues(results, hasDuring, m -> m.duringSnapshotHistogram().getValueAtPercentile(99.99));
        final long[] duringMax = sortedFilteredValues(results, hasDuring, m -> m.duringSnapshotHistogram().getMaxValue());

        final long[] postP50 = sortedFilteredValues(results, hasPost, m -> m.postSnapshotHistogram().getValueAtPercentile(50.0));
        final long[] postP99 = sortedFilteredValues(results, hasPost, m -> m.postSnapshotHistogram().getValueAtPercentile(99.0));
        final long[] postMax = sortedFilteredValues(results, hasPost, m -> m.postSnapshotHistogram().getMaxValue());

        final long[] overallP50 = sortedFilteredValues(results, hasOverall, m -> m.overallHistogram().getValueAtPercentile(50.0));
        final long[] overallP99 = sortedFilteredValues(results, hasOverall, m -> m.overallHistogram().getValueAtPercentile(99.0));
        final long[] overallP9999 = sortedFilteredValues(results, hasOverall, m -> m.overallHistogram().getValueAtPercentile(99.99));
        final long[] overallMax = sortedFilteredValues(results, hasOverall, m -> m.overallHistogram().getMaxValue());

        final long[] delayed1Ms = results.stream().mapToLong(IterationMetrics::delayedOver1Ms).sorted().toArray();
        final long[] delayed10Ms = results.stream().mapToLong(IterationMetrics::delayedOver10Ms).sorted().toArray();
        final long[] impactNs = results.stream().filter(IterationMetrics::recovered).mapToLong(IterationMetrics::impactDurationNs).sorted().toArray();
        final long[] drainNs = results.stream().filter(IterationMetrics::recovered).mapToLong(IterationMetrics::drainAfterSnapshotNs).sorted().toArray();

        final String p99Degradation = (duringP99.length > 0 && preP99.length > 0)
                ? "+" + LatencyTools.formatNanos(Math.max(0L, median(duringP99) - median(preP99)))
                : "N/A";
        final String maxDegradation = (duringMax.length > 0 && preMax.length > 0)
                ? "+" + LatencyTools.formatNanos(Math.max(0L, median(duringMax) - median(preMax)))
                : "N/A";

        final List<String> lines = new ArrayList<>(10);
        lines.add(String.format(Locale.US,
                "==================== SNAPSHOT LATENCY SUMMARY (%d measured iterations) ====================", n));
        lines.add(String.format(Locale.US,
                "Config: pipeline=%s, RE=%d, ME=%d, ring=%d, group=%d, journaling=%s, symbols=%d, accounts=%d, targetOrders=%d, targetTps=%d",
                performanceCfg.getPipelineType(),
                performanceCfg.getRiskEnginesNum(),
                performanceCfg.getMatchingEnginesNum(),
                performanceCfg.getRingBufferSize(),
                performanceCfg.getMsgsInGroupLimit(),
                enableJournaling,
                params.numSymbols,
                params.numAccounts,
                params.targetOrderBookOrdersTotal,
                results.getFirst().targetTps()));
        lines.add(String.format(Locale.US,
                "Snapshot command latency: total median=%s (min=%s, max=%s) | exec median=%s (ME median=%s) | speed median=%.1f MB/s",
                LatencyTools.formatNanos(median(snapTotal)),
                LatencyTools.formatNanos(snapTotal[0]),
                LatencyTools.formatNanos(snapTotal[n - 1]),
                LatencyTools.formatNanos(median(snapExec)),
                LatencyTools.formatNanos(median(snapMe)),
                median(snapMBs)));
        lines.add(String.format(Locale.US,
                "Pre-snapshot baseline  : p50=%s p99=%s p99.9=%s p99.99=%s max=%s (median across iterations)",
                formatMedianNanos(preP50),
                formatMedianNanos(preP99),
                formatMedianNanos(preP999),
                formatMedianNanos(preP9999),
                formatMedianNanos(preMax)));
        lines.add(String.format(Locale.US,
                "During-snapshot orders : p50=%s p99=%s p99.9=%s p99.99=%s max=%s (minMax=%s, maxMax=%s)",
                formatMedianNanos(duringP50),
                formatMedianNanos(duringP99),
                formatMedianNanos(duringP999),
                formatMedianNanos(duringP9999),
                formatMedianNanos(duringMax),
                duringMax.length > 0 ? LatencyTools.formatNanos(duringMax[0]) : "N/A",
                duringMax.length > 0 ? LatencyTools.formatNanos(duringMax[duringMax.length - 1]) : "N/A"));
        lines.add(String.format(Locale.US,
                "Post-snapshot orders   : p50=%s p99=%s max=%s",
                formatMedianNanos(postP50),
                formatMedianNanos(postP99),
                formatMedianNanos(postMax)));
        lines.add(String.format(Locale.US,
                "Overall run orders     : p50=%s p99=%s p99.99=%s max=%s",
                formatMedianNanos(overallP50),
                formatMedianNanos(overallP99),
                formatMedianNanos(overallP9999),
                formatMedianNanos(overallMax)));
        lines.add(String.format(Locale.US,
                "Latency degradation    : during-vs-pre p99 %s, max %s | >1ms median=%d, >10ms median=%d | %s",
                p99Degradation,
                maxDegradation,
                median(delayed1Ms),
                median(delayed10Ms),
                impactNs.length == n
                        ? String.format(Locale.US, "impactDuration median=%s (drain median=%s)",
                                LatencyTools.formatNanos(median(impactNs)),
                                LatencyTools.formatNanos(median(drainNs)))
                        : String.format(Locale.US, "recovered=%d/%d iterations", impactNs.length, n)));
        lines.add("==========================================================================================");
        return lines;
    }

    private static long[] sortedFilteredValues(final List<IterationMetrics> results,
                                               final Predicate<IterationMetrics> predicate,
                                               final ToLongFunction<IterationMetrics> extractor) {
        return results.stream().filter(predicate).mapToLong(extractor).sorted().toArray();
    }

    private static String formatMedianNanos(final long[] sorted) {
        return sorted.length == 0 ? "N/A" : LatencyTools.formatNanos(median(sorted));
    }

    private static long median(final long[] sorted) {
        final int mid = sorted.length / 2;
        if ((sorted.length & 1) == 1) {
            return sorted[mid];
        }
        return (sorted[mid - 1] + sorted[mid]) / 2L;
    }

    private static double median(final double[] sorted) {
        final int mid = sorted.length / 2;
        if ((sorted.length & 1) == 1) {
            return sorted[mid];
        }
        return (sorted[mid - 1] + sorted[mid]) / 2.0;
    }

    private static long measureAndValidateShardFiles(final Path storageDir,
                                                     final String exchangeId,
                                                     final long snapshotId,
                                                     final String moduleCode,
                                                     final int shardsNum) {
        long totalBytes = 0L;
        for (int shardId = 0; shardId < shardsNum; shardId++) {
            final Path path = storageDir.resolve(
                    String.format("%s_snapshot_%d_%s%d.ecs", exchangeId, snapshotId, moduleCode, shardId));
            assertTrue(Files.exists(path), "Missing snapshot file: " + path);
            try {
                final long size = Files.size(path);
                assertTrue(size > 0L, "Empty snapshot file: " + path);
                totalBytes += size;
            } catch (IOException ex) {
                throw new UncheckedIOException("Failed reading snapshot file size: " + path, ex);
            }
        }
        return totalBytes;
    }

    private static void deleteSnapshotFiles(final Path storageDir, final String exchangeId, final long snapshotId) {
        final String glob = String.format("%s_snapshot_%d_*.ecs", exchangeId, snapshotId);
        deleteMatchingFiles(storageDir, glob);
    }

    private static void deleteJournalFiles(final Path storageDir, final String exchangeId, final long snapshotId) {
        final String glob = String.format("%s_journal_%d_*.ecj", exchangeId, snapshotId);
        deleteMatchingFiles(storageDir, glob);
    }

    private static void deleteExchangeFiles(final Path storageDir, final String exchangeId) {
        deleteMatchingFiles(storageDir, exchangeId + "*");
    }

    private static void deleteMatchingFiles(final Path storageDir, final String glob) {
        if (!Files.isDirectory(storageDir)) {
            return;
        }
        try (DirectoryStream<Path> stream = Files.newDirectoryStream(storageDir, glob)) {
            for (Path file : stream) {
                Files.deleteIfExists(file);
            }
        } catch (IOException ex) {
            log.warn("Failed cleaning up temporary snapshot files '{}' in {}", glob, storageDir, ex);
        }
    }

    private static void ensureDirectoryExists(final Path dir) {
        try {
            Files.createDirectories(dir);
        } catch (IOException ex) {
            throw new UncheckedIOException("Failed creating snapshot storage directory: " + dir, ex);
        }
    }
}
