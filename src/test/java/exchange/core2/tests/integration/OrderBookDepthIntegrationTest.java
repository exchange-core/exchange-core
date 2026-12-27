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
import exchange.core2.core.common.L2MarketData;
import exchange.core2.core.common.OrderAction;
import exchange.core2.core.common.api.ApiMoveOrder;
import exchange.core2.core.common.api.ApiPersistState;
import exchange.core2.core.common.api.ApiPlaceOrder;
import exchange.core2.core.common.api.ApiReduceOrder;
import exchange.core2.core.common.api.reports.StateHashReportQuery;
import exchange.core2.core.common.api.reports.StateHashReportResult;
import exchange.core2.core.common.config.InitialStateConfiguration;
import exchange.core2.core.common.config.PerformanceConfiguration;
import exchange.core2.core.common.config.PipelineType;
import exchange.core2.core.common.config.SerializationConfiguration;
import exchange.core2.core.orderbook.IOrderBook;
import exchange.core2.core.orderbook.OrderBookDirectImpl;
import exchange.core2.core.processors.journaling.DiskSerializationProcessor;
import exchange.core2.core.processors.journaling.DiskSerializationProcessorConfiguration;
import exchange.core2.tests.util.ExchangeTestContainer;
import org.junit.jupiter.api.DynamicTest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestFactory;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;

import static exchange.core2.core.common.OrderAction.ASK;
import static exchange.core2.core.common.OrderAction.BID;
import static exchange.core2.core.common.OrderType.GTC;
import static exchange.core2.core.common.api.reports.StateHashReportResult.SubmoduleType.RISK_LAST_PRICE_CACHE;
import static exchange.core2.core.common.cmd.CommandResultCode.MATCHING_ORDER_EXPIRED;
import static exchange.core2.core.common.cmd.CommandResultCode.RISK_NSF;
import static exchange.core2.core.common.cmd.CommandResultCode.SUCCESS;
import static exchange.core2.core.common.cmd.OrderCommandType.REDUCE_ORDER;
import static exchange.core2.core.processors.journaling.DiskSerializationProcessorConfiguration.LZ4_FAST;
import static exchange.core2.tests.util.TestConstants.CURRENECY_USD;
import static exchange.core2.tests.util.TestConstants.SYMBOLSPEC_EUR_USD;
import static exchange.core2.tests.util.TestConstants.SYMBOL_MARGIN;
import static exchange.core2.tests.util.TestConstants.UID_1;
import static exchange.core2.tests.util.TestConstants.UID_2;
import static exchange.core2.tests.util.TestConstants.UID_3;
import static exchange.core2.tests.util.TestConstants.orderIdOf;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;

class OrderBookDepthIntegrationTest {

    @Test
    @Timeout(30)
    void bookRequestsDoNotChangeRiskPrices() throws Exception {
        for (PipelineType type : PipelineType.values()) {
            final var clock = new AtomicLong(1_000);
            final var config = PerformanceConfiguration.baseBuilder().pipelineType(type)
                    .l2RefreshDepth(0).epochNanoClock(clock::get)
                    .orderBookFactory((IOrderBook.ConfiguredOrderBookFactory) OrderBookDirectImpl::new).build();
            try (ExchangeTestContainer container = ExchangeTestContainer.create(config)) {
                container.addSymbol(SYMBOLSPEC_EUR_USD);
                container.createUserWithMoney(UID_1, CURRENECY_USD, 100_000);
                final ExchangeApi api = container.getApi();

                final int noPrices = priceCacheHash(api, 1);
                assertEquals(0, api.requestOrderBookAsync(SYMBOL_MARGIN, -1).get(5, SECONDS).askSize);
                final int emptyBook = priceCacheHash(api, 2);
                assertEquals(noPrices, emptyBook);

                container.submitCommandSync(order(UID_1, 101, ASK, 1600, 1), SUCCESS);
                final int withAsk = priceCacheHash(api, 3);
                assertNotEquals(emptyBook, withAsk);
                assertEquals(1600, api.requestOrderBookAsync(SYMBOL_MARGIN, 1).get(5, SECONDS).askPrices[0]);
                assertEquals(withAsk, priceCacheHash(api, 4));

                final var snapshot = api.requestOrderBookAsync(SYMBOL_MARGIN, 0).get(5, SECONDS);
                assertEquals(0, snapshot.askSize);
                assertEquals(0, snapshot.bidSize);
                assertEquals(0, snapshot.askPrices.length);
                assertEquals(0, snapshot.bidPrices.length);
                assertEquals(withAsk, priceCacheHash(api, 5), type.name());

                // An expired move removes the last bid even though it does not return SUCCESS.
                container.submitCommandSync(ApiPlaceOrder.builder().symbol(SYMBOL_MARGIN).uid(UID_1)
                        .orderId(orderIdOf(102)).action(BID).orderType(GTC).price(1500).size(1)
                        .expireAt(2_000).build(), SUCCESS);
                assertNotEquals(withAsk, priceCacheHash(api, 6));
                clock.set(2_000);
                container.submitCommandSync(new ApiMoveOrder(orderIdOf(102), 1501, UID_1, SYMBOL_MARGIN),
                        MATCHING_ORDER_EXPIRED);
                assertEquals(withAsk, priceCacheHash(api, 7));
            }
        }
    }

    @TestFactory
    Stream<DynamicTest> automaticRefreshAndReplay(@TempDir Path directory) {
        return Arrays.stream(PipelineType.values()).flatMap(type -> Stream.of(0, 1).flatMap(depth -> {
            final var config = PerformanceConfiguration.baseBuilder().pipelineType(type)
                    .sendL2ForEveryCmd(true).l2RefreshDepth(depth).build();
            final String label = type + " depth " + depth;
            return Stream.of(
                    DynamicTest.dynamicTest(label + " refresh", () -> checkRefresh(config)),
                    DynamicTest.dynamicTest(label + " replay",
                            () -> checkReplay(config, Files.createTempDirectory(directory, "journal"))));
        }));
    }

    private static void checkRefresh(PerformanceConfiguration config) throws Exception {
        final int depth = config.getL2RefreshDepth();
        try (ExchangeTestContainer container = ExchangeTestContainer.create(config)) {
            container.addSymbol(SYMBOLSPEC_EUR_USD);
            container.createUserWithMoney(UID_1, CURRENECY_USD, 100_000);
            final ExchangeApi api = container.getApi();
            container.submitCommandSync(order(UID_1, 101, ASK, 1600, 2), SUCCESS);
            final int withAsk = priceCacheHash(api, 1);

            // The first reduction leaves the best ask in place, the second removes it.
            final var reductionSeq = new AtomicLong(-1);
            final var rawBook = new AtomicReference<L2MarketData>();
            final var callbackHasPrices = new AtomicReference<Boolean>();
            container.setConsumer((cmd, seq) -> {
                if (cmd.command == REDUCE_ORDER) {
                    reductionSeq.set(seq);
                    rawBook.set(cmd.marketData);
                    callbackHasPrices.set(cmd.hasRiskPrices());
                }
            });
            final var reduce = new ApiReduceOrder(orderIdOf(101), UID_1, SYMBOL_MARGIN, 1);
            final var response = api.submitCommandAsyncFullResponse(reduce).get(5, SECONDS);
            assertEquals(SUCCESS, response.resultCode);
            assertFalse(callbackHasPrices.get());
            assertFalse(response.hasRiskPrices());
            assertEquals(depth, rawBook.get().askPrices.length);
            assertEquals(0, rawBook.get().bidPrices.length);
            assertEquals(reductionSeq.get(), rawBook.get().referenceSeq);
            assertEquals(response.timestamp, rawBook.get().timestamp);
            assertEquals(rawBook.get(), response.marketData);
            assertEquals(depth, response.marketData.askPrices.length);
            assertEquals(0, response.marketData.bidPrices.length);
            assertEquals(reductionSeq.get(), response.marketData.referenceSeq);
            assertEquals(response.timestamp, response.marketData.timestamp);
            assertEquals(depth, response.marketData.askSize);
            assertEquals(0, response.marketData.bidSize);
            assertEquals(withAsk, priceCacheHash(api, 2));

            assertEquals(SUCCESS, api.submitCommandAsync(reduce).get(5, SECONDS));
            final int afterRemoval = priceCacheHash(api, 3);
            assertEquals(0, api.requestOrderBookAsync(SYMBOL_MARGIN, 1).get(5, SECONDS).askSize);
            final int emptyBook = priceCacheHash(api, 4);
            assertNotEquals(withAsk, emptyBook);
            assertEquals(emptyBook, afterRemoval);
        }
    }

    private static void checkReplay(PerformanceConfiguration config, Path directory) throws Exception {
        final var disk = DiskSerializationProcessorConfiguration.builder()
                .storageFolder(directory.toString()).snapshotLz4CompressorFactory(LZ4_FAST)
                .journalFileMaxSize(2L * 1024 * 1024).journalBufferSize(64 * 1024)
                .journalBatchCompressThreshold(2048).journalLz4CompressorFactory(LZ4_FAST).build();
        final var journal = new SerializationConfiguration(true, cfg -> new DiskSerializationProcessor(cfg, disk));
        final var start = InitialStateConfiguration.cleanStartJournaling("MARGIN");
        final StateHashReportResult liveState;
        final L2MarketData liveBook;
        try (var container = ExchangeTestContainer.create(config, start, journal)) {
            container.addSymbol(SYMBOLSPEC_EUR_USD);
            container.createUserWithMoney(UID_1, CURRENECY_USD, 5_000);
            container.createUserWithMoney(UID_2, CURRENECY_USD, 100_000);
            container.createUserWithMoney(UID_3, CURRENECY_USD, 100_000);
            container.submitCommandSync(order(UID_1, 1, ASK, 1600, 1), SUCCESS);
            container.submitCommandSync(order(UID_2, 2, BID, 1600, 1), SUCCESS);
            container.submitCommandSync(order(UID_3, 3, ASK, 1700, 2), SUCCESS);
            container.submitCommandSync(ApiPersistState.builder().dumpId(101).build(), SUCCESS);

            // The query is not journaled. The short must still be valued at 1700 after a partial reduction.
            final var api = container.getApi();
            assertEquals(1700, api.requestOrderBookAsync(SYMBOL_MARGIN, 1).get(5, SECONDS).askPrices[0]);
            container.submitCommandSync(new ApiReduceOrder(orderIdOf(3), UID_3, SYMBOL_MARGIN, 1), SUCCESS);
            container.requestStateHash(); // finish risk release before the next margin check
            container.submitCommandSync(order(UID_1, 4, ASK, 1800, 1), RISK_NSF);
            liveState = api.processReport(new StateHashReportQuery(), 41).get(5, SECONDS);
            liveBook = container.requestCurrentOrderBook(SYMBOL_MARGIN);
            assertArrayEquals(new long[]{1700}, liveBook.getAskPricesCopy());
            assertArrayEquals(new long[]{1}, liveBook.getAskVolumesCopy());
        }

        final var recover = InitialStateConfiguration.lastKnownStateFromJournal("MARGIN", 101, 0);
        try (var container = ExchangeTestContainer.create(config, recover, journal)) {
            final var recovered = container.getApi().processReport(new StateHashReportQuery(), 42).get(5, SECONDS);
            assertEquals(liveBook, container.requestCurrentOrderBook(SYMBOL_MARGIN));
            assertEquals(liveState.getHashCodes(), recovered.getHashCodes());
            assertEquals(liveState.getStateHash(), recovered.getStateHash());
        }
    }

    private static ApiPlaceOrder order(UUID uid, long id, OrderAction side, long price, long size) {
        return ApiPlaceOrder.builder().symbol(SYMBOL_MARGIN).uid(uid).orderId(orderIdOf(id))
                .action(side).orderType(GTC).price(price).size(size).build();
    }

    private static int priceCacheHash(ExchangeApi api, int transferId) throws Exception {
        return api.processReport(new StateHashReportQuery(), transferId).get(5, SECONDS)
                .getHashCodes().get(StateHashReportResult.createKey(0, RISK_LAST_PRICE_CACHE));
    }
}
