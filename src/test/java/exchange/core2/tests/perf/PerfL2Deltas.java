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

import com.sun.management.ThreadMXBean;
import exchange.core2.core.common.CoreSymbolSpecification;
import exchange.core2.core.common.api.ApiCommand;
import exchange.core2.core.common.api.ApiPlaceOrder;
import exchange.core2.core.common.cmd.CommandResultCode;
import exchange.core2.core.common.cmd.OrderCommand;
import exchange.core2.core.common.config.PerformanceConfiguration;
import exchange.core2.core.common.config.PipelineType;
import exchange.core2.tests.util.ExchangeTestContainer;
import exchange.core2.tests.util.TestConstants;
import exchange.core2.tests.util.TestDataParameters;
import org.HdrHistogram.Histogram;
import org.junit.jupiter.api.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.lang.management.ManagementFactory;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.CountDownLatch;

import static exchange.core2.core.common.OrderAction.ASK;
import static exchange.core2.core.common.OrderAction.BID;
import static exchange.core2.core.common.OrderType.GTC;
import static exchange.core2.core.common.OrderType.IOC;
import static exchange.core2.tests.util.TestConstants.CURRENECY_USD;
import static exchange.core2.tests.util.TestConstants.SYMBOLSPEC_EUR_USD;
import static exchange.core2.tests.util.TestConstants.SYMBOL_MARGIN;
import static exchange.core2.tests.util.TestConstants.UID_1;
import static exchange.core2.tests.util.TestConstants.UID_2;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Cost of the L2 delta feed through the whole Disruptor pipeline, 1 RE / 1 ME, one futures symbol, Direct book.
 * {@code -Dperf.l2.deltas=true} turns the feed on; the results consumer then reads every row.
 * <p>
 * Every pass logs one {@code L2_BENCH} line: throughput or latency, and the bytes all JVM threads allocated per command.
 * Latency runs from the planned arrival time of a command to its result, so waiting behind a slow command counts.
 */
public final class PerfL2Deltas {

    private static final Logger log = LoggerFactory.getLogger(PerfL2Deltas.class);

    private static final boolean DELTAS = Boolean.getBoolean("perf.l2.deltas");
    private static final int WARMUP = Integer.getInteger("perf.l2.warmup", 10);
    private static final int MEASURED = Integer.getInteger("perf.l2.measured", 10);

    /** Offered rates of {@link #testLatency()}, commands/s. */
    private static final int[] RATES = {500_000, 1_000_000};

    /** Levels taken by one order: the first fits the inline buffer, the others need overflow blocks. */
    private static final int[] SWEEP_DEPTHS = {4, 64, 1024};
    private static final int SWEEP_RATE = 500_000;
    private static final int SWEEP_COMMANDS = 500_000;

    private static final ThreadMXBean THREADS = (ThreadMXBean) ManagementFactory.getThreadMXBean();

    /** Normal trading, commands submitted as fast as the pipeline takes them. */
    @Test
    public void testThroughput() {
        final NormalTrading workload = new NormalTrading(3_000_000);
        try (ExchangeTestContainer container = container(PerformanceConfiguration.throughputPerformanceBuilder()
                .ringBufferSize(16 * 1024).matchingEnginesNum(1).riskEnginesNum(1))) {
            passes(container, List.of(new Run(workload, 0)));
        }
    }

    /** Normal trading at fixed offered rates. */
    @Test
    public void testLatency() {
        final NormalTrading workload = new NormalTrading(1_000_000);
        final List<Run> runs = new ArrayList<>();
        for (final int rate : RATES) {
            runs.add(new Run(workload, rate));
        }
        try (ExchangeTestContainer container = container(PerformanceConfiguration.latencyPerformanceBuilder())) {
            passes(container, runs);
        }
    }

    /** One order takes a whole book of single-order levels, then the book is filled again. Latency is of the sweeps. */
    @Test
    public void testDeepSweeps() {
        final List<Run> runs = new ArrayList<>();
        for (final int depth : SWEEP_DEPTHS) {
            final Sweeps workload = new Sweeps(depth);
            runs.add(new Run(workload, 0));
            runs.add(new Run(workload, SWEEP_RATE));
        }
        try (ExchangeTestContainer container = container(PerformanceConfiguration.latencyPerformanceBuilder())) {
            passes(container, runs);
        }
    }

    private static ExchangeTestContainer container(final PerformanceConfiguration.PerformanceConfigurationBuilder cfg) {
        return ExchangeTestContainer.create(cfg
                .pipelineType(PipelineType.DISRUPTOR)
                .sendL2Deltas(DELTAS)
                .build());
    }

    private static void passes(final ExchangeTestContainer container, final List<Run> runs) {
        container.executeTestingThread(() -> {
            for (int i = 0; i < WARMUP + MEASURED; i++) {
                for (final Run run : runs) {
                    pass(container, run, i >= WARMUP);
                }
            }
            return null;
        });
    }

    private static void pass(final ExchangeTestContainer container, final Run run, final boolean measured)
            throws InterruptedException {
        final Workload workload = run.workload;
        workload.prepare(container);
        System.gc();
        Thread.sleep(50);

        final Results results = new Results(workload);
        container.setConsumer(results::accept);
        final long bytesBefore = THREADS.getTotalThreadAllocatedBytes();
        final long startNs = System.nanoTime();
        send(container, workload.commands, results.plannedNs, run.rate);
        results.done.await();
        final long elapsedNs = System.nanoTime() - startNs;
        final long bytes = THREADS.getTotalThreadAllocatedBytes() - bytesBefore;
        container.setConsumer((cmd, seq) -> {
        });

        assertEquals(0, results.failed, "Benchmark commands returned non-SUCCESS result codes");
        workload.verify(container, results.rows);
        container.resetExchangeCore();

        final int count = workload.commands.size();
        final Histogram latency = results.latency;
        log.info(String.format(Locale.ROOT, "L2_BENCH workload=%s rate=%d deltas=%b measured=%b mtps=%.4f"
                        + " bytes_op=%.3f rows=%d p50=%d p99=%d p999=%d max=%d",
                workload.name, run.rate, DELTAS, measured, count * 1e3 / elapsedNs, (double) bytes / count, results.rows,
                latency.getValueAtPercentile(50), latency.getValueAtPercentile(99), latency.getValueAtPercentile(99.9),
                latency.getMaxValue()));
    }

    /** @param rate commands/s, 0 to send without a schedule */
    private static void send(final ExchangeTestContainer container, final List<ApiCommand> commands,
                             final long[] plannedNs, final int rate) {
        final long startNs = System.nanoTime();
        final double nsPerCommand = rate == 0 ? 0 : 1e9 / rate;
        for (int i = 0; i < plannedNs.length; i++) {
            final long planned = rate == 0 ? System.nanoTime() : startNs + (long) (i * nsPerCommand);
            while (System.nanoTime() < planned) {
                Thread.onSpinWait();
            }
            plannedNs[i] = planned;
            container.getApi().submitCommand(commands.get(i));
        }
    }

    private record Run(Workload workload, int rate) {
    }

    /** Written by the results thread only; {@link #done} hands it over to the test thread. */
    private static final class Results {
        final Workload workload;
        final long[] plannedNs;
        final Histogram latency = new Histogram(Integer.MAX_VALUE, 3);
        final CountDownLatch done = new CountDownLatch(1);
        int received;
        int failed;
        long rows;
        long checksum;

        Results(final Workload workload) {
            this.workload = workload;
            this.plannedNs = new long[workload.commands.size()];
        }

        void accept(final OrderCommand cmd, final long seq) {
            final long now = System.nanoTime();
            if (workload.isMeasured(cmd)) {
                latency.recordValue(Math.min(now - plannedNs[received], Integer.MAX_VALUE));
            }
            if (cmd.resultCode != CommandResultCode.SUCCESS) {
                failed++;
            }
            readDelta(cmd);
            if (++received == plannedNs.length) {
                done.countDown();
            }
        }

        private void readDelta(final OrderCommand cmd) {
            // <delta>
            final var delta = cmd.marketDataDelta;
            if (delta != null) {
                for (int i = 0; i < delta.askSize; i++) {
                    checksum += delta.askPrices[i] ^ delta.askVolumes[i] ^ delta.askOrders[i];
                }
                for (int i = 0; i < delta.bidSize; i++) {
                    checksum += delta.bidPrices[i] ^ delta.bidVolumes[i] ^ delta.bidOrders[i];
                }
                rows += delta.askSize + delta.bidSize;
            }
            // </delta>
        }
    }

    private abstract static class Workload {
        final String name;
        final List<ApiCommand> commands;

        Workload(final String name, final List<ApiCommand> commands) {
            this.name = name;
            this.commands = commands;
        }

        abstract void prepare(ExchangeTestContainer container);

        abstract boolean isMeasured(OrderCommand cmd);

        abstract void verify(ExchangeTestContainer container, long rows);
    }

    /** The generated order flow of {@link PerfThroughput#testThroughputMargin()}. */
    private static final class NormalTrading extends Workload {
        private final ExchangeTestContainer.TestDataFutures data;

        NormalTrading(final int commands) {
            this(ExchangeTestContainer.prepareTestDataAsync(
                    TestDataParameters.singlePairMarginBuilder().totalTransactionsNumber(commands).build(), 1));
        }

        private NormalTrading(final ExchangeTestContainer.TestDataFutures data) {
            super("normal", data.getGenResult().join().getApiCommandsBenchmark().join());
            this.data = data;
        }

        @Override
        void prepare(final ExchangeTestContainer container) {
            container.loadSymbolsUsersAndPrefillOrdersNoLog(data);
        }

        @Override
        boolean isMeasured(final OrderCommand cmd) {
            return true;
        }

        @Override
        void verify(final ExchangeTestContainer container, final long rows) {
            for (final CoreSymbolSpecification symbol : data.getCoreSymbolSpecifications().join()) {
                assertEquals(data.getGenResult().join().getGenResults().get(symbol.symbolId).getFinalOrderBookSnapshot(),
                        container.requestCurrentOrderBook(symbol.symbolId));
            }
        }
    }

    private static final class Sweeps extends Workload {
        private static final long FIRST_PRICE = 10_000;
        private final int depth;

        Sweeps(final int depth) {
            super("sweep" + depth, commands(depth));
            this.depth = depth;
        }

        private static List<ApiCommand> commands(final int depth) {
            final int sweeps = SWEEP_COMMANDS / (depth + 1);
            final List<ApiCommand> commands = new ArrayList<>(sweeps * (depth + 1));
            long orderId = 1;
            for (int s = 0; s < sweeps; s++) {
                for (int level = 0; level < depth; level++) {
                    commands.add(ApiPlaceOrder.builder().symbol(SYMBOL_MARGIN).uid(UID_1).action(ASK).orderType(GTC)
                            .orderId(TestConstants.orderIdOf(orderId++)).price(FIRST_PRICE + level).size(1).build());
                }
                final long limit = FIRST_PRICE + depth;
                commands.add(ApiPlaceOrder.builder().symbol(SYMBOL_MARGIN).uid(UID_2).action(BID).orderType(IOC)
                        .orderId(TestConstants.orderIdOf(orderId++)).price(limit).reservePrice(limit).size(depth).build());
            }
            return commands;
        }

        @Override
        void prepare(final ExchangeTestContainer container) {
            container.addSymbol(SYMBOLSPEC_EUR_USD);
            container.createUserWithMoney(UID_1, CURRENECY_USD, 1_000_000_000_000_000L);
            container.createUserWithMoney(UID_2, CURRENECY_USD, 1_000_000_000_000_000L);
        }

        @Override
        boolean isMeasured(final OrderCommand cmd) {
            return cmd.action == BID;
        }

        @Override
        void verify(final ExchangeTestContainer container, final long rows) {
            assertEquals(0, container.requestCurrentOrderBook(SYMBOL_MARGIN).askSize);
            // every level is added once and removed once
            final long expected = DELTAS ? 2L * depth * (commands.size() / (depth + 1)) : 0;
            assertEquals(expected, rows);
        }
    }
}
