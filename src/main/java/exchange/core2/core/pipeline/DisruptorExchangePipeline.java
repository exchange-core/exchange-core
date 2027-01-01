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
package exchange.core2.core.pipeline;

import com.lmax.disruptor.EventHandler;
import com.lmax.disruptor.RingBuffer;
import com.lmax.disruptor.TimeoutException;
import com.lmax.disruptor.dsl.Disruptor;
import com.lmax.disruptor.dsl.EventHandlerGroup;
import com.lmax.disruptor.dsl.ProducerType;
import exchange.core2.core.ExchangeApi;
import exchange.core2.core.common.CoreWaitStrategy;
import exchange.core2.core.common.L2MarketDataDelta;
import exchange.core2.core.common.cmd.CommandResultCode;
import exchange.core2.core.common.cmd.OrderCommand;
import exchange.core2.core.common.cmd.OrderCommandType;
import exchange.core2.core.common.config.ExchangeConfiguration;
import exchange.core2.core.common.config.PerformanceConfiguration;
import exchange.core2.core.common.config.SerializationConfiguration;
import exchange.core2.core.processors.DisruptorExceptionHandler;
import exchange.core2.core.processors.GroupingProcessor;
import exchange.core2.core.processors.MatchingEngineRouter;
import exchange.core2.core.processors.ResultsHandler;
import exchange.core2.core.processors.RiskEngine;
import exchange.core2.core.processors.SharedPool;
import exchange.core2.core.processors.TwoStepMasterProcessor;
import exchange.core2.core.processors.TwoStepSlaveProcessor;
import exchange.core2.core.processors.journaling.ISerializationProcessor;
import org.agrona.collections.LongLongConsumer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.TimeUnit;
import java.util.function.BiConsumer;
import java.util.function.ObjLongConsumer;
import java.util.stream.IntStream;

/**
 * LMAX Disruptor implementation of {@link IExchangePipeline}.
 * Supports both {@code ProducerType.MULTI} (legacy default) and {@code ProducerType.SINGLE} (with single-producer lock).
 */
public final class DisruptorExchangePipeline implements IExchangePipeline {

    private static final Logger log = LoggerFactory.getLogger(DisruptorExchangePipeline.class);

    private static final ObjLongConsumer<OrderCommand> SHUTDOWN_SIGNAL_TRANSLATOR = (cmd, seq) -> {
        cmd.command = OrderCommandType.SHUTDOWN_SIGNAL;
        cmd.resultCode = CommandResultCode.NEW;
    };

    private final Disruptor<OrderCommand> disruptor;
    private final DisruptorCommandPublisher publisher;
    private volatile ExchangeApi api;

    public DisruptorExchangePipeline(final ObjLongConsumer<OrderCommand> resultsConsumer,
                                     final List<MatchingEngineRouter> matchingEngines,
                                     final List<RiskEngine> riskEngines,
                                     final ISerializationProcessor serializationProcessor,
                                     final SharedPool sharedPool,
                                     final ExchangeConfiguration exchangeConfiguration,
                                     final boolean singleProducer) {

        final PerformanceConfiguration perfCfg = exchangeConfiguration.getPerformanceCfg();
        final SerializationConfiguration serializationCfg = exchangeConfiguration.getSerializationCfg();
        final CoreWaitStrategy coreWaitStrategy = perfCfg.getWaitStrategy();

        this.disruptor = new Disruptor<>(
                OrderCommand::new,
                perfCfg.getRingBufferSize(),
                perfCfg.getThreadFactory(),
                singleProducer ? ProducerType.SINGLE : ProducerType.MULTI,
                coreWaitStrategy.getDisruptorWaitStrategyFactory().get());

        final RingBuffer<OrderCommand> ringBuffer = disruptor.getRingBuffer();
        this.publisher = new DisruptorCommandPublisher(ringBuffer, singleProducer, perfCfg.getPublisherThreads());

        final DisruptorExceptionHandler<OrderCommand> exceptionHandler = new DisruptorExceptionHandler<>("main", (ex, seq) -> {
            log.error("Exception thrown on sequence={}", seq, ex);
            final ExchangeApi currentApi = this.api;
            if (currentApi != null) {
                currentApi.failPendingPromises(ex);
            }
            publisher.stopAdmissionAndPublishFinal(SHUTDOWN_SIGNAL_TRANSLATOR);
            disruptor.shutdown();
        });

        disruptor.setDefaultExceptionHandler(exceptionHandler);

        final L2MarketDataDelta[] deltaBuffers = perfCfg.isSendL2Deltas()
                ? createDeltaBuffers(ringBuffer.getBufferSize()) : null;
        final int slotMask = ringBuffer.getBufferSize() - 1;
        final EventHandler<OrderCommand>[] matchingEngineHandlers = matchingEngines.stream()
                .map(mer -> deltaBuffers == null
                        ? (EventHandler<OrderCommand>) (cmd, seq, eob) -> mer.processOrder(seq, cmd)
                        : (EventHandler<OrderCommand>) (cmd, seq, eob) ->
                                mer.processOrder(seq, cmd, deltaBuffers[(int) seq & slotMask]))
                .toArray(DisruptorExchangePipeline::newEventHandlersArray);

        final int riskEnginesNum = riskEngines.size();
        final List<TwoStepMasterProcessor> procR1 = new ArrayList<>(riskEnginesNum);
        final List<TwoStepSlaveProcessor> procR2 = new ArrayList<>(riskEnginesNum);

        // 1. grouping processor (G)
        final EventHandlerGroup<OrderCommand> afterGrouping =
                disruptor.handleEventsWith((rb, bs) -> new GroupingProcessor(rb, rb.newBarrier(bs), perfCfg, coreWaitStrategy, sharedPool));

        // 2. [journaling (J)] in parallel with risk hold (R1) + matching engine (ME)
        final boolean enableJournaling = serializationCfg.isEnableJournaling();
        final EventHandler<OrderCommand> jh = enableJournaling ? serializationProcessor::writeToJournal : null;

        if (enableJournaling) {
            afterGrouping.handleEventsWith(jh);
        }

        // Compose the groups without registering the same master processors a second time.
        final EventHandlerGroup<OrderCommand> afterRisk = IntStream.range(0, riskEnginesNum)
                .mapToObj(idx -> afterGrouping.handleEventsWith((rb, bs) -> {
                    final RiskEngine riskEngine = riskEngines.get(idx);
                    final TwoStepMasterProcessor r1 = new TwoStepMasterProcessor(rb, rb.newBarrier(bs), riskEngine::preProcessCommand, exceptionHandler, coreWaitStrategy, "R1_" + idx);
                    procR1.add(r1);
                    return r1;
                }))
                .reduce(EventHandlerGroup::and)
                .orElseGet(() -> disruptor.after(new TwoStepMasterProcessor[0]));

        afterRisk.handleEventsWith(matchingEngineHandlers);

        // 3. risk release (R2) after matching engine (ME)
        final EventHandlerGroup<OrderCommand> afterMatchingEngine = disruptor.after(matchingEngineHandlers);

        IntStream.range(0, riskEnginesNum).forEach(idx -> afterMatchingEngine.handleEventsWith(
                (rb, bs) -> {
                    final RiskEngine riskEngine = riskEngines.get(idx);
                    final TwoStepSlaveProcessor r2 = new TwoStepSlaveProcessor(rb, rb.newBarrier(bs), riskEngine::handlerRiskRelease, exceptionHandler, "R2_" + idx);
                    procR2.add(r2);
                    return r2;
                }));

        // 4. results handler (E) after matching engine (ME) + [journaling (J)]
        final EventHandlerGroup<OrderCommand> mainHandlerGroup = enableJournaling
                ? disruptor.after(arraysAddHandler(matchingEngineHandlers, jh))
                : afterMatchingEngine;

        final ResultsHandler resultsHandler = new ResultsHandler(resultsConsumer);

        mainHandlerGroup.handleEventsWith((source, seq, eob) -> {
            final OrderCommand cmd = resultsHandler.publicResponse(source);
            try {
                resultsHandler.onEvent(cmd, seq, eob);
                final ExchangeApi currentApi = this.api;
                if (currentApi != null) {
                    currentApi.processResult(seq, cmd);
                }
                IExchangePipeline.releaseLargeResponse(cmd);
            } finally {
                if (source.marketDataDelta != null) {
                    source.marketDataDelta.releaseOverflow();
                    source.marketDataDelta = null;
                }
            }
        });

        // attach slave processors to master processor
        IntStream.range(0, riskEnginesNum).forEach(i -> procR1.get(i).setSlaveProcessor(procR2.get(i)));
    }

    private static L2MarketDataDelta[] createDeltaBuffers(int ringSize) {
        final L2MarketDataDelta.OverflowPool pool = new L2MarketDataDelta.OverflowPool();
        final L2MarketDataDelta[] buffers = new L2MarketDataDelta[ringSize];
        Arrays.setAll(buffers, index -> new L2MarketDataDelta(pool));
        return buffers;
    }

    @Override
    public void attachApi(final ExchangeApi api) {
        this.api = Objects.requireNonNull(api, "api");
    }

    @Override
    public int getBufferSize() {
        return publisher.getBufferSize();
    }

    @Override
    public long publish(final ObjLongConsumer<OrderCommand> translator) {
        return publisher.publish(translator);
    }

    @Override
    public <T> long publish(final BiConsumer<OrderCommand, T> translator, final T arg) {
        return publisher.publish(translator, arg);
    }

    @Override
    public void publishBatch(final int count, final BatchTranslator translator, final LongLongConsumer beforePublish) {
        publisher.publishBatch(count, translator, beforePublish);
    }

    @Override
    public void start() {
        log.debug("Starting disruptor...");
        disruptor.start();
    }

    @Override
    public void shutdown(final long timeout, final TimeUnit timeUnit) {
        try {
            log.info("Shutdown disruptor...");
            publisher.stopAdmissionAndPublishFinal(SHUTDOWN_SIGNAL_TRANSLATOR);
            disruptor.shutdown(timeout, timeUnit);
            log.info("Disruptor stopped");
        } catch (final TimeoutException e) {
            throw new IllegalStateException("could not stop a disruptor gracefully. Not all events may be executed.");
        }
    }

    private static EventHandler<OrderCommand>[] arraysAddHandler(EventHandler<OrderCommand>[] handlers, EventHandler<OrderCommand> extraHandler) {
        final EventHandler<OrderCommand>[] result = Arrays.copyOf(handlers, handlers.length + 1);
        result[handlers.length] = extraHandler;
        return result;
    }

    @SuppressWarnings("unchecked")
    private static EventHandler<OrderCommand>[] newEventHandlersArray(int size) {
        return new EventHandler[size];
    }
}
