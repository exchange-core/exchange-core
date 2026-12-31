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
package exchange.core2.core;

import exchange.core2.core.common.cmd.OrderCommand;
import exchange.core2.core.common.config.ExchangeConfiguration;
import exchange.core2.core.common.config.PerformanceConfiguration;
import exchange.core2.core.common.config.PipelineType;
import exchange.core2.core.common.config.SerializationConfiguration;
import exchange.core2.core.orderbook.IOrderBook;
import exchange.core2.core.pipeline.DisruptorExchangePipeline;
import exchange.core2.core.pipeline.IExchangePipeline;
import exchange.core2.core.pipeline.RevelatorExchangePipeline;
import exchange.core2.core.processors.MatchingEngineRouter;
import exchange.core2.core.processors.RiskEngine;
import exchange.core2.core.processors.SharedPool;
import exchange.core2.core.processors.journaling.ISerializationProcessor;
import exchange.core2.core.utils.AffinityThreadFactory;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;
import java.util.function.ObjLongConsumer;
import java.util.stream.IntStream;

/**
 * Main exchange core class.
 * Builds configuration and starts the configured messaging pipeline.
 */
public final class ExchangeCore {

    private static final Logger log = LoggerFactory.getLogger(ExchangeCore.class);

    private final IExchangePipeline pipeline;

    private final ExchangeApi api;

    private final ISerializationProcessor serializationProcessor;

    private final ExchangeConfiguration exchangeConfiguration;

    // core can be started and stopped only once
    private boolean started = false;
    private boolean stopped = false;

    // enable MatcherTradeEvent pooling
    public static final boolean EVENTS_POOLING = false;

    /**
     * Exchange core constructor.
     *
     * @param resultsConsumer       - custom consumer of processed commands
     * @param exchangeConfiguration - exchange configuration
     */
    public ExchangeCore(final ObjLongConsumer<OrderCommand> resultsConsumer,
                        final ExchangeConfiguration exchangeConfiguration) {

        log.debug("Building exchange core from configuration: {}", exchangeConfiguration);

        this.exchangeConfiguration = exchangeConfiguration;

        final PerformanceConfiguration perfCfg = exchangeConfiguration.getPerformanceCfg();
        final ThreadFactory threadFactory = perfCfg.getThreadFactory();
        final IOrderBook.OrderBookFactory orderBookFactory = perfCfg.getOrderBookFactory();

        final int matchingEnginesNum = perfCfg.getMatchingEnginesNum();
        final int riskEnginesNum = perfCfg.getRiskEnginesNum();

        final SerializationConfiguration serializationCfg = exchangeConfiguration.getSerializationCfg();

        // creating serialization processor
        serializationProcessor = serializationCfg.getSerializationProcessorFactory().apply(exchangeConfiguration);

        // creating shared objects pool
        final int poolInitialSize = (matchingEnginesNum + riskEnginesNum) * 8;
        final int chainLength = EVENTS_POOLING ? 1024 : 1;
        final SharedPool sharedPool = new SharedPool(poolInitialSize * 4, poolInitialSize, chainLength);

        // Initialize the engine shards on the same CPU socket as the pipeline.
        final ConcurrentLinkedQueue<Thread> loaderThreads = new ConcurrentLinkedQueue<>();
        final ThreadFactory loaderThreadFactory = threadFactory instanceof AffinityThreadFactory
                ? task -> {
                    final Thread thread = threadFactory.newThread(task);
                    loaderThreads.add(thread);
                    return thread;
                }
                : threadFactory;
        final ExecutorService loaderExecutor = Executors.newFixedThreadPool(matchingEnginesNum + riskEnginesNum, loaderThreadFactory);

        final List<MatchingEngineRouter> matchingEngines;
        final List<RiskEngine> riskEngines;
        try {
            final List<CompletableFuture<MatchingEngineRouter>> matchingEngineFutures = IntStream.range(0, matchingEnginesNum)
                    .mapToObj(shardId -> CompletableFuture.supplyAsync(
                            () -> new MatchingEngineRouter(shardId, matchingEnginesNum, serializationProcessor, orderBookFactory, sharedPool, exchangeConfiguration),
                            loaderExecutor))
                    .toList();

            final List<CompletableFuture<RiskEngine>> riskEngineFutures = IntStream.range(0, riskEnginesNum)
                    .mapToObj(shardId -> CompletableFuture.supplyAsync(
                            () -> new RiskEngine(shardId, riskEnginesNum, serializationProcessor, sharedPool, exchangeConfiguration),
                            loaderExecutor))
                    .toList();

            matchingEngines = matchingEngineFutures.stream().map(CompletableFuture::join).toList();
            riskEngines = riskEngineFutures.stream().map(CompletableFuture::join).toList();
        } finally {
            loaderExecutor.shutdown();
            try {
                loaderExecutor.awaitTermination(1, TimeUnit.SECONDS);
                // The executor can report termination before its thread wrappers release their CPU reservations.
                for (Thread loaderThread : loaderThreads) {
                    loaderThread.join();
                }
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
                throw new RuntimeException(ex);
            }
        }

        final PipelineType pipelineType = perfCfg.getPipelineType();
        this.pipeline = switch (pipelineType) {
            case DISRUPTOR -> new DisruptorExchangePipeline(
                    resultsConsumer, matchingEngines, riskEngines, serializationProcessor, sharedPool, exchangeConfiguration, false);
            case DISRUPTOR_SINGLE -> new DisruptorExchangePipeline(
                    resultsConsumer, matchingEngines, riskEngines, serializationProcessor, sharedPool, exchangeConfiguration, true);
            case REVELATOR -> new RevelatorExchangePipeline(
                    resultsConsumer, matchingEngines, riskEngines, serializationProcessor, exchangeConfiguration);
        };

        this.api = new ExchangeApi(pipeline, perfCfg.getBinaryCommandsLz4CompressorFactory().get());
        this.api.configureSnapshotIdGenerator(serializationProcessor::generateSnapshotId, serializationProcessor::registerSnapshotId);
        this.pipeline.attachApi(this.api);
    }

    /**
     * Drops report events and order book snapshots once results consumers and promises have seen them.
     * Otherwise the slot keeps them reachable until the ring wraps, which can take ringBufferSize large responses.
     * R2 runs in parallel but does not depend on either: it skips binary events and takes the best order book
     * prices from the price fields the matching engine fills.
     */
    static void releaseLargeResponse(final OrderCommand cmd) {
        IExchangePipeline.releaseLargeResponse(cmd);
    }

    public synchronized void startup() {
        if (!started) {
            pipeline.start();
            started = true;

            serializationProcessor.replayJournalFullAndThenEnableJouraling(exchangeConfiguration.getInitStateCfg(), api);
        }
    }

    /**
     * Provides ExchangeApi instance.
     *
     * @return ExchangeApi instance (always same object)
     */
    public ExchangeApi getApi() {
        return api;
    }

    /**
     * shut down exchange core pipeline
     */
    public synchronized void shutdown() {
        shutdown(-1, TimeUnit.MILLISECONDS);
    }

    /**
     * Will throw IllegalStateException if an exchange core can not stop gracefully.
     *
     * @param timeout  the amount of time to wait for all events to be processed. <code>-1</code> will give an infinite timeout
     * @param timeUnit the unit the timeOut is specified in
     */
    public synchronized void shutdown(final long timeout, final TimeUnit timeUnit) {
        if (!stopped) {
            stopped = true;
            pipeline.shutdown(timeout, timeUnit);
        }
    }

    public static ExchangeCoreBuilder builder() {
        return new ExchangeCoreBuilder();
    }

    public static class ExchangeCoreBuilder {
        private ObjLongConsumer<OrderCommand> resultsConsumer;
        private ExchangeConfiguration exchangeConfiguration;

        ExchangeCoreBuilder() {
        }

        /**
         * @param resultsConsumer - custom consumer of processed commands
         * @return {@code this}.
         */
        public ExchangeCoreBuilder resultsConsumer(ObjLongConsumer<OrderCommand> resultsConsumer) {
            this.resultsConsumer = resultsConsumer;
            return this;
        }

        /**
         * @param exchangeConfiguration - exchange configuration
         * @return {@code this}.
         */
        public ExchangeCoreBuilder exchangeConfiguration(ExchangeConfiguration exchangeConfiguration) {
            this.exchangeConfiguration = exchangeConfiguration;
            return this;
        }

        public ExchangeCore build() {
            return new ExchangeCore(this.resultsConsumer, this.exchangeConfiguration);
        }

        @Override
        public String toString() {
            return "ExchangeCore.ExchangeCoreBuilder(resultsConsumer=" + this.resultsConsumer
                    + ", exchangeConfiguration=" + this.exchangeConfiguration + ")";
        }
    }
}
