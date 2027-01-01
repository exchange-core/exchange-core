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
package exchange.core2.tests.integration;

import exchange.core2.core.ExchangeApi;
import exchange.core2.core.ExchangeCore;
import exchange.core2.core.common.CoreSymbolSpecification;
import exchange.core2.core.common.L2MarketData;
import exchange.core2.core.common.L2MarketDataDelta;
import exchange.core2.core.common.SymbolType;
import exchange.core2.core.common.api.ApiCancelOrder;
import exchange.core2.core.common.api.ApiCommand;
import exchange.core2.core.common.api.ApiMoveOrder;
import exchange.core2.core.common.api.ApiNop;
import exchange.core2.core.common.api.ApiPlaceOrder;
import exchange.core2.core.common.api.ApiPersistState;
import exchange.core2.core.common.api.ApiReduceOrder;
import exchange.core2.core.common.api.ApiReset;
import exchange.core2.core.common.api.binary.RemoveSymbolCommand;
import exchange.core2.core.common.cmd.OrderCommand;
import exchange.core2.core.common.config.ExchangeConfiguration;
import exchange.core2.core.common.config.InitialStateConfiguration;
import exchange.core2.core.common.config.PerformanceConfiguration;
import exchange.core2.core.common.config.PipelineType;
import exchange.core2.core.common.config.SerializationConfiguration;
import exchange.core2.core.orderbook.IOrderBook;
import exchange.core2.core.orderbook.OrderBookDirectImpl;
import exchange.core2.core.orderbook.OrderBookNaiveImpl;
import exchange.core2.core.processors.journaling.DiskSerializationProcessor;
import exchange.core2.core.processors.journaling.DiskSerializationProcessorConfiguration;
import exchange.core2.tests.util.ExchangeTestContainer;
import exchange.core2.tests.util.L2BookReconstruction;
import exchange.core2.tests.util.TestConstants;
import org.junit.jupiter.api.DynamicTest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestFactory;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;
import java.util.stream.Stream;

import static exchange.core2.core.common.OrderAction.ASK;
import static exchange.core2.core.common.OrderAction.BID;
import static exchange.core2.core.common.OrderType.GTC;
import static exchange.core2.core.common.OrderType.IOC;
import static exchange.core2.core.common.cmd.CommandResultCode.MATCHING_ORDER_EXPIRED;
import static exchange.core2.core.common.cmd.CommandResultCode.SUCCESS;
import static exchange.core2.core.common.cmd.OrderCommandType.PLACE_ORDER;
import static exchange.core2.core.common.cmd.OrderCommandType.RESET;
import static exchange.core2.tests.util.TestConstants.*;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(20)
class L2DeltaIntegrationTest {

    // With margin trading, results of futures orders are delivered in a copy of the command.
    private static final List<CoreSymbolSpecification> SYMBOLS = List.of(SYMBOLSPEC_ETH_XBT, SYMBOLSPEC_EUR_USD);

    @TestFactory
    Stream<DynamicTest> overflowLivesThroughFullResponseAndIsReused() {
        return Stream.of(PipelineType.DISRUPTOR, PipelineType.DISRUPTOR_SINGLE)
                .flatMap(pipeline -> SYMBOLS.stream().map(spec -> DynamicTest.dynamicTest(pipeline + " " + spec.type,
                        () -> checkOverflowLifetime(pipeline, spec))));
    }

    private static void checkOverflowLifetime(PipelineType pipeline, CoreSymbolSpecification spec) throws Exception {
        final int symbol = spec.symbolId;
        final int ringSize = 32;
        final int levels = 48;
        final PerformanceConfiguration configuration = PerformanceConfiguration.baseBuilder()
                .pipelineType(pipeline).ringBufferSize(ringSize).msgsInGroupLimit(4).sendL2Deltas(true).build();

        try (ExchangeTestContainer container = ExchangeTestContainer.create(configuration)) {
            addSymbolAndTraders(container, spec);
            final ExchangeApi api = container.getApi();
            final AtomicReference<long[]> rawPrices = new AtomicReference<>();
            final AtomicReference<OrderCommand> rawSlot = new AtomicReference<>();
            final AtomicLong lastAskSeq = new AtomicLong();
            container.setConsumer((cmd, seq) -> {
                if (cmd.command == PLACE_ORDER && cmd.marketDataDelta != null) {
                    if (cmd.action == ASK) {
                        lastAskSeq.set(seq);
                    } else {
                        rawPrices.set(cmd.marketDataDelta.askPrices);
                        rawSlot.set(cmd);
                    }
                }
            });

            final L2MarketDataDelta first = sweep(api, symbol, levels, 1_600, 0);
            final long[] firstRawPrices = rawPrices.get();
            assertNotNull(firstRawPrices);
            assertNotSame(firstRawPrices, first.askPrices);
            assertEquals(lastAskSeq.get(), first.previousUpdateSeq);
            assertSweep(first, levels, 1_600);

            final OrderCommand firstRawSlot = rawSlot.get();
            final ApiNop nop = ApiNop.builder().build();
            for (int i = 0; i < ringSize; i++) {
                assertEquals(SUCCESS, api.submitCommandAsync(nop).get(3, SECONDS));
            }
            if (spec.type == SymbolType.CURRENCY_EXCHANGE_PAIR) {
                // Futures results reach the consumer in a shared copy of the command, not in the ring slot.
                assertNull(firstRawSlot.marketDataDelta);
            }

            final L2MarketDataDelta second = sweep(api, symbol, levels, 1_800, 100);
            assertSame(firstRawPrices, rawPrices.get());
            assertSweep(second, levels, 1_800);
            assertSweep(first, levels, 1_600);
        }
    }

    @TestFactory
    Stream<DynamicTest> reconstructsBookFromPublishedDeltas() {
        return Stream.of(PipelineType.DISRUPTOR, PipelineType.DISRUPTOR_SINGLE)
                .flatMap(pipeline -> SYMBOLS.stream().flatMap(spec -> Stream.of(
                        DynamicTest.dynamicTest(pipeline + " Naive " + spec.type,
                                () -> checkReconstruction(pipeline, OrderBookNaiveImpl::new, spec)),
                        DynamicTest.dynamicTest(pipeline + " Direct " + spec.type,
                                () -> checkReconstruction(pipeline, OrderBookDirectImpl::new, spec)))));
    }

    private static void checkReconstruction(PipelineType pipeline, IOrderBook.ConfiguredOrderBookFactory factory,
                                            CoreSymbolSpecification spec) throws Exception {
        final int symbol = spec.symbolId;
        final AtomicLong clock = new AtomicLong(1_000);
        final PerformanceConfiguration configuration = PerformanceConfiguration.baseBuilder()
                .pipelineType(pipeline).orderBookFactory(factory).ringBufferSize(32).msgsInGroupLimit(4)
                .epochNanoClock(clock::get).sendL2Deltas(true).build();

        try (ExchangeTestContainer container = ExchangeTestContainer.create(configuration)) {
            addSymbolAndTraders(container, spec);
            final ExchangeApi api = container.getApi();
            assertEquals(SUCCESS, api.submitCommandAsync(ask(symbol, 1, 1_600)).get(3, SECONDS));
            assertEquals(SUCCESS, api.submitCommandAsync(ApiPlaceOrder.builder()
                    .symbol(symbol).uid(UID_2).action(BID).orderType(GTC)
                    .orderId(TestConstants.orderIdOf(2)).price(1_590).reservePrice(1_590).size(2).build())
                    .get(3, SECONDS));

            final L2MarketData bootstrap = api.requestOrderBookAsync(symbol, -1).get(3, SECONDS);
            assertEquals(1, bootstrap.askSize);
            assertEquals(1, bootstrap.bidSize);
            final L2BookReconstruction consumerBook = new L2BookReconstruction(bootstrap);
            final Queue<DeltaUpdate> updates = new ConcurrentLinkedQueue<>();
            container.setConsumer((cmd, seq) -> {
                if (cmd.symbol == symbol && cmd.marketDataDelta != null) {
                    updates.add(new DeltaUpdate(seq, cmd.marketDataDelta.copy()));
                }
            });

            final List<ApiCommand> commands = new ArrayList<>(List.of(
                    ask(symbol, 3, 1_600),
                    restingAsk(symbol, 4, 1_610).size(3).build(),
                    restingAsk(symbol, 5, 1_590).orderType(IOC).build(),
                    bid(symbol, 6, 1_610, 3),
                    moveAsk(symbol, 4, 1_620),
                    moveAsk(symbol, 4, 1_620),
                    ApiReduceOrder.builder().symbol(symbol).uid(UID_1)
                            .orderId(TestConstants.orderIdOf(4)).reduceSize(1).build(),
                    ApiCancelOrder.builder().symbol(symbol).uid(UID_1)
                            .orderId(TestConstants.orderIdOf(4)).build()));
            for (int i = 0; i < 6; i++) {
                commands.add(ask(symbol, 10 + i, 1_630 + i));
            }
            commands.add(bid(symbol, 16, 1_635, 6));
            commands.add(restingAsk(symbol, 17, 1_640).expireAt(2_000).build());
            final ApiMoveOrder moveExpired = moveAsk(symbol, 17, 1_650);
            commands.add(moveExpired);

            long lastUpdateSeq = -1;
            long lastSnapshotSeq = bootstrap.referenceSeq;
            for (ApiCommand command : commands) {
                if (command == moveExpired) {
                    clock.set(3_000);
                }
                final String context = command.toString();
                assertEquals(command == moveExpired ? MATCHING_ORDER_EXPIRED : SUCCESS,
                        api.submitCommandAsync(command).get(3, SECONDS), context);

                // Use snapshots only as an oracle after the initial bootstrap.
                final L2MarketData snapshot = api.requestOrderBookAsync(symbol, -1).get(3, SECONDS);
                final DeltaUpdate update = updates.poll();
                assertTrue(updates.isEmpty(), context);
                if (update == null) {
                    consumerBook.assertMatches(snapshot, context);
                } else {
                    assertTrue(update.seq > lastSnapshotSeq && update.seq < snapshot.referenceSeq, context);
                    if (lastUpdateSeq == -1) {
                        assertTrue(update.delta.previousUpdateSeq <= bootstrap.referenceSeq, context);
                    } else {
                        assertEquals(lastUpdateSeq, update.delta.previousUpdateSeq, context);
                    }
                    consumerBook.applyAndCheck(update.delta, snapshot, context);
                    lastUpdateSeq = update.seq;
                }
                lastSnapshotSeq = snapshot.referenceSeq;
            }
        }
    }

    private record DeltaUpdate(long seq, L2MarketDataDelta delta) {
    }

    private static ApiMoveOrder moveAsk(int symbol, long id, long newPrice) {
        return ApiMoveOrder.builder().symbol(symbol).uid(UID_1)
                .orderId(TestConstants.orderIdOf(id)).newPrice(newPrice).build();
    }

    @Test
    void sequenceFollowsOnlyChangesOfTheCurrentBook() throws Exception {
        final PerformanceConfiguration configuration = PerformanceConfiguration.baseBuilder()
                .pipelineType(PipelineType.DISRUPTOR).matchingEnginesNum(2).sendL2Deltas(true).build();
        try (ExchangeTestContainer container = ExchangeTestContainer.create(configuration)) {
            container.addSymbol(SYMBOLSPEC_ETH_XBT);
            container.addSymbol(SYMBOLSPECFEE_XBT_LTC);
            container.createUserWithMoney(UID_1, CURRENECY_ETH, 100_000_000);
            container.createUserWithMoney(UID_2, CURRENECY_XBT, 100_000_000);
            final ExchangeApi api = container.getApi();
            final AtomicLong lastDeltaSeq = new AtomicLong();
            container.setConsumer((cmd, seq) -> {
                if (cmd.marketDataDelta != null) {
                    lastDeltaSeq.set(seq);
                }
            });

            final OrderCommand first = api.submitCommandAsyncFullResponse(ask(SYMBOL_EXCHANGE, 1, 1_600)).get(3, SECONDS);
            assertEquals(-1, first.marketDataDelta.previousUpdateSeq);
            final long firstSeq = lastDeltaSeq.get();

            final var other = ApiPlaceOrder.builder().symbol(SYMBOL_EXCHANGE_FEE).uid(UID_2)
                    .action(ASK).orderType(GTC).orderId(TestConstants.orderIdOf(2)).price(1_600).size(1).build();
            assertEquals(-1, api.submitCommandAsyncFullResponse(other).get(3, SECONDS).marketDataDelta.previousUpdateSeq);

            final var move = ApiMoveOrder.builder().symbol(SYMBOL_EXCHANGE).uid(UID_1)
                    .orderId(TestConstants.orderIdOf(1)).newPrice(1_600).build();
            final OrderCommand samePrice = api.submitCommandAsyncFullResponse(move).get(3, SECONDS);
            assertEquals(SUCCESS, samePrice.resultCode);
            assertNull(samePrice.marketDataDelta);
            final long snapshotSeq = api.requestOrderBookAsync(SYMBOL_EXCHANGE, -1).get(3, SECONDS).referenceSeq;
            assertTrue(snapshotSeq > firstSeq);

            final OrderCommand filled = api.submitCommandAsyncFullResponse(bid(SYMBOL_EXCHANGE, 3, 1_600, 1)).get(3, SECONDS);
            assertEquals(SUCCESS, filled.resultCode);
            assertEquals(firstSeq, filled.marketDataDelta.previousUpdateSeq);

            assertEquals(SUCCESS, api.submitBinaryDataAsync(new RemoveSymbolCommand(SYMBOL_EXCHANGE)).get(3, SECONDS));
            container.addSymbol(SYMBOLSPEC_ETH_XBT);
            assertEquals(-1, api.submitCommandAsyncFullResponse(ask(SYMBOL_EXCHANGE, 4, 1_600)).get(3, SECONDS).marketDataDelta.previousUpdateSeq);

            assertEquals(SUCCESS, api.submitCommandAsync(ApiReset.builder().build()).get(3, SECONDS));
            container.addSymbol(SYMBOLSPEC_ETH_XBT);
            container.createUserWithMoney(UID_1, CURRENECY_ETH, 100_000_000);
            assertEquals(-1, api.submitCommandAsyncFullResponse(ask(SYMBOL_EXCHANGE, 5, 1_600)).get(3, SECONDS).marketDataDelta.previousUpdateSeq);
        }
    }

    @Test
    void journalReplayRestoresLevelsWithoutDeliveringDeltas(@TempDir Path storage) throws Exception {
        final String exchangeId = "L2_REPLAY";
        final long snapshotId = 1L;
        final PerformanceConfiguration performance = PerformanceConfiguration.baseBuilder()
                .pipelineType(PipelineType.DISRUPTOR).sendL2Deltas(true).build();
        final DiskSerializationProcessorConfiguration disk = DiskSerializationProcessorConfiguration.builder()
                .storageFolder(storage.toString())
                .snapshotLz4CompressorFactory(DiskSerializationProcessorConfiguration.LZ4_FAST)
                .journalFileMaxSize(128L * 1024 * 1024)
                .journalBufferSize(64 * 1024)
                .journalBatchCompressThreshold(2048)
                .journalLz4CompressorFactory(DiskSerializationProcessorConfiguration.LZ4_FAST)
                .build();
        final SerializationConfiguration serialization = SerializationConfiguration.builder()
                .enableJournaling(true)
                .serializationProcessorFactory(cfg -> new DiskSerializationProcessor(cfg, disk))
                .build();

        try (ExchangeTestContainer container = ExchangeTestContainer.create(performance,
                InitialStateConfiguration.cleanStartJournaling(exchangeId), serialization)) {
            container.addSymbol(SYMBOLSPEC_ETH_XBT);
            container.createUserWithMoney(UID_1, CURRENECY_ETH, 100_000_000);
            final ExchangeApi api = container.getApi();
            assertEquals(SUCCESS, api.submitCommandAsync(ask(SYMBOL_EXCHANGE, 1, 1_600)).get(3, SECONDS));
            assertEquals(SUCCESS, api.submitCommandAsync(ApiPersistState.builder().dumpId(snapshotId).build()).get(3, SECONDS));
            assertEquals(SUCCESS, api.submitCommandAsync(ask(SYMBOL_EXCHANGE, 2, 1_601)).get(3, SECONDS));
        }

        final AtomicInteger delivered = new AtomicInteger();
        final ExchangeConfiguration restoredConfiguration = ExchangeConfiguration.defaultBuilder()
                .performanceCfg(performance).serializationCfg(serialization)
                .initStateCfg(InitialStateConfiguration.lastKnownStateFromJournal(exchangeId, snapshotId, 0L))
                .build();
        final ExchangeCore restored = ExchangeCore.builder()
                .exchangeConfiguration(restoredConfiguration)
                .resultsConsumer((cmd, seq) -> {
                    if (cmd.marketDataDelta != null) {
                        delivered.incrementAndGet();
                    }
                })
                .build();
        restored.startup();
        try {
            final ExchangeApi api = restored.getApi();
            final var snapshot = api.requestOrderBookAsync(SYMBOL_EXCHANGE, -1).get(3, SECONDS);
            assertArrayEquals(new long[]{1_600, 1_601}, snapshot.getAskPricesCopy());
            assertEquals(0, delivered.get());

            final OrderCommand result = api.submitCommandAsyncFullResponse(ask(SYMBOL_EXCHANGE, 3, 1_602)).get(3, SECONDS);
            assertEquals(SUCCESS, result.resultCode);
            final long previousUpdateSeq = result.marketDataDelta.previousUpdateSeq;
            assertTrue(previousUpdateSeq >= 0 && previousUpdateSeq <= snapshot.referenceSeq,
                    "Must link to the replayed change, which the snapshot already includes");
            assertEquals(1, delivered.get());
        } finally {
            restored.shutdown(5, SECONDS);
        }
    }

    @Test
    void consumerThatEmptiesItsBookOnResetNeedsNoNewSnapshot() throws Exception {
        final PerformanceConfiguration configuration = PerformanceConfiguration.baseBuilder()
                .pipelineType(PipelineType.DISRUPTOR).sendL2Deltas(true).build();
        try (ExchangeTestContainer container = ExchangeTestContainer.create(configuration)) {
            addSymbolAndTraders(container, SYMBOLSPEC_ETH_XBT);
            final ExchangeApi api = container.getApi();
            assertEquals(SUCCESS, api.submitCommandAsync(ask(SYMBOL_EXCHANGE, 1, 1_600)).get(3, SECONDS));

            final AtomicLong resetSeq = new AtomicLong(-1);
            container.setConsumer((cmd, seq) -> {
                if (cmd.command == RESET) {
                    resetSeq.set(seq);
                }
            });
            assertEquals(SUCCESS, api.submitCommandAsync(ApiReset.builder().build()).get(3, SECONDS));
            final L2BookReconstruction consumerBook = new L2BookReconstruction();
            addSymbolAndTraders(container, SYMBOLSPEC_ETH_XBT);

            final L2MarketDataDelta delta =
                    api.submitCommandAsyncFullResponse(ask(SYMBOL_EXCHANGE, 2, 1_700)).get(3, SECONDS).marketDataDelta;
            assertTrue(resetSeq.get() >= 0 && delta.previousUpdateSeq <= resetSeq.get());
            consumerBook.applyAndCheck(delta, api.requestOrderBookAsync(SYMBOL_EXCHANGE, -1).get(3, SECONDS), "after RESET");
        }
    }

    @Test
    void changeMadeWhileResultsAreMutedShowsUpAsAGap() throws Exception {
        final PerformanceConfiguration configuration = PerformanceConfiguration.baseBuilder()
                .pipelineType(PipelineType.DISRUPTOR).sendL2Deltas(true).build();
        try (ExchangeTestContainer container = ExchangeTestContainer.create(configuration)) {
            addSymbolAndTraders(container, SYMBOLSPEC_ETH_XBT);
            final ExchangeApi api = container.getApi();
            final AtomicLong lastDeliveredSeq = new AtomicLong();
            container.setConsumer((cmd, seq) -> {
                if (cmd.marketDataDelta != null) {
                    lastDeliveredSeq.set(seq);
                }
            });
            assertEquals(SUCCESS, api.submitCommandAsync(ask(SYMBOL_EXCHANGE, 1, 1_600)).get(3, SECONDS));
            final long deliveredSeq = lastDeliveredSeq.get();

            api.groupingControl(0, 0);
            assertEquals(SUCCESS, api.submitCommandAsync(ask(SYMBOL_EXCHANGE, 2, 1_601)).get(3, SECONDS));
            api.groupingControl(0, 1);
            assertEquals(deliveredSeq, lastDeliveredSeq.get());

            final OrderCommand next = api.submitCommandAsyncFullResponse(ask(SYMBOL_EXCHANGE, 3, 1_602)).get(3, SECONDS);
            assertTrue(next.marketDataDelta.previousUpdateSeq > deliveredSeq);
        }
    }

    @Test
    void defaultConfigurationDoesNotPublishDeltas() throws Exception {
        final PerformanceConfiguration configuration = PerformanceConfiguration.baseBuilder()
                .pipelineType(PipelineType.DISRUPTOR).build();
        try (ExchangeTestContainer container = ExchangeTestContainer.create(configuration)) {
            container.addSymbol(SYMBOLSPEC_ETH_XBT);
            container.createUserWithMoney(UID_1, CURRENECY_ETH, 100_000_000);
            final OrderCommand response = container.getApi().submitCommandAsyncFullResponse(ask(SYMBOL_EXCHANGE, 1, 1_600)).get(3, SECONDS);
            assertEquals(SUCCESS, response.resultCode);
            assertNull(response.marketDataDelta);
        }
    }

    @TestFactory
    Stream<DynamicTest> commandsInFlightKeepTheirOwnDeltas() {
        return Stream.of(PipelineType.DISRUPTOR, PipelineType.DISRUPTOR_SINGLE)
                .map(pipeline -> DynamicTest.dynamicTest(pipeline.name(),
                        () -> checkCommandsInFlightKeepTheirOwnDeltas(pipeline)));
    }

    private static void checkCommandsInFlightKeepTheirOwnDeltas(PipelineType pipeline) throws Exception {
        final int orders = 1_000;
        final PerformanceConfiguration configuration = PerformanceConfiguration.baseBuilder()
                .pipelineType(pipeline).ringBufferSize(32).msgsInGroupLimit(4).matchingEnginesNum(2)
                .sendL2Deltas(true).build();
        try (ExchangeTestContainer container = ExchangeTestContainer.create(configuration)) {
            container.addSymbol(SYMBOLSPEC_ETH_XBT);
            container.addSymbol(SYMBOLSPECFEE_XBT_LTC);
            container.createUserWithMoney(UID_1, CURRENECY_ETH, 1_000_000_000_000L);
            container.createUserWithMoney(UID_2, CURRENECY_XBT, 1_000_000_000_000L);
            final Map<Integer, Long> lastSeq = new HashMap<>();
            final List<String> expected = new ArrayList<>();
            final List<String> actual = new ArrayList<>();
            container.setConsumer((cmd, seq) -> {
                if (cmd.command != PLACE_ORDER) {
                    return;
                }
                if (expected.isEmpty()) {
                    // let the matching engines fill the whole ring before the first delta is read
                    LockSupport.parkNanos(MILLISECONDS.toNanos(50));
                }
                final Long previous = lastSeq.put(cmd.symbol, seq);
                expected.add(cmd.symbol + " " + (previous == null ? -1 : previous) + " 1 " + cmd.price + " " + cmd.size + " 1");
                final L2MarketDataDelta delta = cmd.marketDataDelta;
                actual.add(delta == null ? "no delta" : cmd.symbol + " " + delta.previousUpdateSeq + " " + delta.askSize
                        + " " + delta.askPrices[0] + " " + delta.askVolumes[0] + " " + delta.askOrders[0]);
            });

            final ExchangeApi api = container.getApi();
            for (int i = 0; i < orders; i++) {
                final boolean first = i % 2 == 0;
                api.submitCommand(ApiPlaceOrder.builder()
                        .symbol(first ? SYMBOL_EXCHANGE : SYMBOL_EXCHANGE_FEE).uid(first ? UID_1 : UID_2)
                        .action(ASK).orderType(GTC).orderId(TestConstants.orderIdOf(i)).price(1_600 + i).size(1 + i % 7).build());
            }
            assertEquals(SUCCESS, api.submitCommandAsync(ApiNop.builder().build()).get(10, SECONDS));
            assertEquals(orders, actual.size());
            assertEquals(expected, actual);
        }
    }

    private static void addSymbolAndTraders(ExchangeTestContainer container, CoreSymbolSpecification spec) {
        final boolean futures = spec.type == SymbolType.FUTURES_CONTRACT;
        container.addSymbol(spec);
        container.createUserWithMoney(UID_1, futures ? spec.quoteCurrency : spec.baseCurrency, 100_000_000);
        container.createUserWithMoney(UID_2, spec.quoteCurrency, 100_000_000);
    }

    private static L2MarketDataDelta sweep(ExchangeApi api, int symbol, int levels, int firstPrice, long firstId) throws Exception {
        for (int i = 0; i < levels; i++) {
            assertEquals(SUCCESS, api.submitCommandAsync(ask(symbol, firstId + i, firstPrice + i)).get(3, SECONDS));
        }
        final OrderCommand response = api.submitCommandAsyncFullResponse(
                bid(symbol, firstId + levels, firstPrice + levels, levels)).get(3, SECONDS);
        assertEquals(SUCCESS, response.resultCode);
        return response.marketDataDelta;
    }

    private static void assertSweep(L2MarketDataDelta delta, int levels, int firstPrice) {
        assertNotNull(delta);
        assertEquals(levels, delta.askSize);
        assertEquals(0, delta.bidSize);
        assertArrayEquals(new long[levels], delta.askOrders);
        assertArrayEquals(new long[levels], delta.askVolumes);
        for (int i = 0; i < levels; i++) {
            assertEquals(firstPrice + i, delta.askPrices[i]);
        }
    }

    private static ApiPlaceOrder ask(int symbol, long id, long price) {
        return restingAsk(symbol, id, price).build();
    }

    private static ApiPlaceOrder.ApiPlaceOrderBuilder restingAsk(int symbol, long id, long price) {
        return ApiPlaceOrder.builder().symbol(symbol).uid(UID_1).action(ASK).orderType(GTC)
                .orderId(TestConstants.orderIdOf(id)).price(price).size(1);
    }

    private static ApiPlaceOrder bid(int symbol, long id, long price, long size) {
        return ApiPlaceOrder.builder().symbol(symbol).uid(UID_2).action(BID).orderType(IOC)
                .orderId(TestConstants.orderIdOf(id)).price(price).reservePrice(price).size(size).build();
    }
}
