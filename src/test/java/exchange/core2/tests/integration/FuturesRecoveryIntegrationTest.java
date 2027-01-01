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

import exchange.core2.core.common.CoreSymbolSpecification;
import exchange.core2.core.common.OrderAction;
import exchange.core2.core.common.OrderType;
import exchange.core2.core.common.PositionDirection;
import exchange.core2.core.common.SymbolType;
import exchange.core2.core.common.api.ApiAddUser;
import exchange.core2.core.common.api.ApiAdjustUserBalance;
import exchange.core2.core.common.api.ApiCancelOrder;
import exchange.core2.core.common.api.ApiCommand;
import exchange.core2.core.common.api.ApiPersistState;
import exchange.core2.core.common.api.ApiPlaceOrder;
import exchange.core2.core.common.api.reports.SingleUserReportResult;
import exchange.core2.core.common.api.reports.TotalCurrencyBalanceReportResult;
import exchange.core2.core.common.config.InitialStateConfiguration;
import exchange.core2.core.common.config.PerformanceConfiguration;
import exchange.core2.core.common.config.PipelineType;
import exchange.core2.core.common.config.SerializationConfiguration;
import exchange.core2.core.processors.journaling.DiskSerializationProcessor;
import exchange.core2.core.processors.journaling.DiskSerializationProcessorConfiguration;
import exchange.core2.core.processors.Sharding;
import exchange.core2.tests.util.ExchangeTestContainer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import java.util.Set;
import java.util.UUID;

import static exchange.core2.core.common.OrderAction.ASK;
import static exchange.core2.core.common.OrderAction.BID;
import static exchange.core2.core.common.OrderType.GTC;
import static exchange.core2.core.common.OrderType.IOC;
import static exchange.core2.core.common.cmd.CommandResultCode.SUCCESS;
import static exchange.core2.core.processors.journaling.DiskSerializationProcessorConfiguration.LZ4_FAST;
import static exchange.core2.tests.util.TestConstants.CURRENECY_JPY;
import static exchange.core2.tests.util.TestConstants.CURRENECY_USD;
import static exchange.core2.tests.util.TestConstants.SYMBOLSPECFEE_USD_JPY;
import static exchange.core2.tests.util.TestConstants.UID_1;
import static exchange.core2.tests.util.TestConstants.UID_2;
import static exchange.core2.tests.util.TestConstants.orderIdOf;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Recovers open futures positions from a snapshot and its journal, then keeps trading against the recovered state.
 */
class FuturesRecoveryIntegrationTest {

    private static final long SNAPSHOT_ID = 250L;
    private static final long CLOCK_NS = 1_000L;
    private static final int RISK_SHARDS = 2;

    private static final int SYMBOL_1 = SYMBOLSPECFEE_USD_JPY.symbolId;
    private static final int SYMBOL_2 = SYMBOL_1 + 1;

    private static final CoreSymbolSpecification SECOND_FUTURES = CoreSymbolSpecification.builder()
            .symbolId(SYMBOL_2)
            .type(SymbolType.FUTURES_CONTRACT)
            .baseCurrency(CURRENECY_USD)
            .quoteCurrency(CURRENECY_JPY)
            .baseScaleK(SYMBOLSPECFEE_USD_JPY.baseScaleK)
            .quoteScaleK(SYMBOLSPECFEE_USD_JPY.quoteScaleK)
            .marginBuy(SYMBOLSPECFEE_USD_JPY.marginBuy)
            .marginSell(SYMBOLSPECFEE_USD_JPY.marginSell)
            .takerFee(SYMBOLSPECFEE_USD_JPY.takerFee)
            .makerFee(SYMBOLSPECFEE_USD_JPY.makerFee)
            .build();

    private static final UUID MAKER = UID_1;
    private static final UUID TAKER = UID_2;

    @Test
    @Timeout(30)
    void shouldKeepTradingPositionsRecoveredFromDisruptorOnRevelator(@TempDir final Path directory) throws Exception {
        verifyRecovery(PipelineType.DISRUPTOR, PipelineType.REVELATOR, directory);
    }

    @Test
    @Timeout(30)
    void shouldKeepTradingPositionsRecoveredFromRevelatorOnDisruptor(@TempDir final Path directory) throws Exception {
        verifyRecovery(PipelineType.REVELATOR, PipelineType.DISRUPTOR, directory);
    }

    private static void verifyRecovery(final PipelineType writerType,
                                       final PipelineType readerType,
                                       final Path directory) throws Exception {

        assertNotEquals(riskShard(MAKER), riskShard(TAKER));
        final String exchangeId = "FUTURES";
        final SerializationConfiguration journaling = journaling(directory);

        final State saved;
        try (ExchangeTestContainer writer = ExchangeTestContainer.create(
                config(writerType), InitialStateConfiguration.cleanStartJournaling(exchangeId), journaling)) {

            openPositions(writer);
            submit(writer, ApiPersistState.builder().dumpId(SNAPSHOT_ID).build());
            placeOrderAfterSnapshot(writer);
            saved = State.of(writer);
        }
        verifyOpenPositions(saved);

        final State closed;
        final long journalSeq = readJournalSeq(directory.resolve(exchangeId + ".eca"));
        assertTrue(journalSeq > 0, "journalSeq " + journalSeq);
        try (ExchangeTestContainer reader = ExchangeTestContainer.create(
                config(readerType), InitialStateConfiguration.lastKnownStateFromJournal(exchangeId, SNAPSHOT_ID, journalSeq), journaling)) {

            assertStatesEqual(saved, State.of(reader));
            closePositions(reader);
            closed = State.of(reader);
        }
        verifyClosedPositions(closed);

        // the same commands without a restart
        try (ExchangeTestContainer uninterrupted = ExchangeTestContainer.create(config(writerType))) {
            openPositions(uninterrupted);
            placeOrderAfterSnapshot(uninterrupted);
            closePositions(uninterrupted);
            assertStatesEqual(State.of(uninterrupted), closed);
        }
    }

    private static void openPositions(final ExchangeTestContainer container) throws Exception {
        container.addSymbols(List.of(SYMBOLSPECFEE_USD_JPY, SECOND_FUTURES));
        for (final UUID uid : List.of(MAKER, TAKER)) {
            submit(container, ApiAddUser.builder().uid(uid).build());
            submit(container, ApiAdjustUserBalance.builder().uid(uid).currency(CURRENECY_JPY).amount(240_000L).transactionId(1L).build());
        }
        submit(container, order(MAKER, 101, SYMBOL_1, ASK, GTC, 10770, 4));
        submit(container, order(TAKER, 102, SYMBOL_1, BID, IOC, 10770, 3));
    }

    private static void placeOrderAfterSnapshot(final ExchangeTestContainer container) throws Exception {
        submit(container, order(MAKER, 103, SYMBOL_2, BID, GTC, 10650, 2));
    }

    private static void closePositions(final ExchangeTestContainer container) throws Exception {
        submit(container, new ApiCancelOrder(orderIdOf(101), MAKER, SYMBOL_1));
        submit(container, order(MAKER, 104, SYMBOL_1, BID, GTC, 10700, 3));
        submit(container, order(TAKER, 105, SYMBOL_1, ASK, IOC, 10700, 3));
    }

    private static void verifyOpenPositions(final State state) {
        // opening fees: 3 lots, 2 per lot for the maker and 3 per lot for the taker
        assertEquals(240_000L - 6, state.maker.getAccounts().get(CURRENECY_JPY));
        assertEquals(240_000L - 9, state.taker.getAccounts().get(CURRENECY_JPY));
        assertEquals(15L, state.totals.getFees().get(CURRENECY_JPY));

        assertEquals(new PositionState(PositionDirection.SHORT, 3, 3 * 10770, 0, 1, 0), position(state.maker, SYMBOL_1));
        assertEquals(new PositionState(PositionDirection.EMPTY, 0, 0, 0, 0, 2), position(state.maker, SYMBOL_2));
        assertEquals(new PositionState(PositionDirection.LONG, 3, 3 * 10770, 0, 0, 0), position(state.taker, SYMBOL_1));
        assertEquals(Set.of(orderIdOf(101), orderIdOf(103)), state.maker.fetchIndexedOrders().keySet());
        assertTrue(state.taker.fetchIndexedOrders().isEmpty());

        assertEquals(3L, state.totals.getOpenInterestLong().get(SYMBOL_1));
        assertEquals(3L, state.totals.getOpenInterestShort().get(SYMBOL_1));
    }

    private static void verifyClosedPositions(final State state) {
        // the price fell by 70, only opening a position costs a fee
        assertEquals(240_000L - 6 + 3 * 70, state.maker.getAccounts().get(CURRENECY_JPY));
        assertEquals(240_000L - 9 - 3 * 70, state.taker.getAccounts().get(CURRENECY_JPY));
        assertEquals(15L, state.totals.getFees().get(CURRENECY_JPY));

        // only the pending order on the second symbol is left
        assertEquals(Set.of(SYMBOL_2), state.maker.getPositions().keySet().collect(i -> i));
        assertEquals(new PositionState(PositionDirection.EMPTY, 0, 0, 0, 0, 2), position(state.maker, SYMBOL_2));
        assertTrue(state.taker.getPositions().isEmpty());
        assertEquals(Set.of(orderIdOf(103)), state.maker.fetchIndexedOrders().keySet());
        assertTrue(state.taker.fetchIndexedOrders().isEmpty());

        assertEquals(0L, state.totals.getOpenInterestLong().get(SYMBOL_1));
        assertEquals(0L, state.totals.getOpenInterestShort().get(SYMBOL_1));
    }

    private static void assertStatesEqual(final State expected, final State actual) {
        assertUsersEqual(expected.maker, actual.maker);
        assertUsersEqual(expected.taker, actual.taker);
        assertEquals(expected.totals.getAccountBalances(), actual.totals.getAccountBalances());
        assertEquals(expected.totals.getFees(), actual.totals.getFees());
        assertEquals(expected.totals.getOpenInterestLong(), actual.totals.getOpenInterestLong());
        assertEquals(expected.totals.getOpenInterestShort(), actual.totals.getOpenInterestShort());
        assertEquals(expected.stateHash, actual.stateHash);
    }

    private static void assertUsersEqual(final SingleUserReportResult expected, final SingleUserReportResult actual) {
        assertEquals(expected.getUserStatus(), actual.getUserStatus());
        assertEquals(expected.getAccounts(), actual.getAccounts());
        assertEquals(expected.getOrders(), actual.getOrders());
        assertEquals(expected.getPositions().keySet(), actual.getPositions().keySet());
        expected.getPositions().forEachKey(symbol -> {
            assertEquals(position(expected, symbol), position(actual, symbol));
            assertEquals(CURRENECY_JPY, actual.getPositions().get(symbol).getQuoteCurrency());
        });
    }

    private static PositionState position(final SingleUserReportResult user, final int symbol) {
        final SingleUserReportResult.Position position = user.getPositions().get(symbol);
        assertNotNull(position, "position " + symbol);
        return new PositionState(position.direction, position.openVolume, position.openPriceSum, position.profit,
                position.pendingSellSize, position.pendingBuySize);
    }

    private static void submit(final ExchangeTestContainer container, final ApiCommand command) {
        container.submitCommandSync(command, SUCCESS);
    }

    private static ApiPlaceOrder order(final UUID uid, final long id, final int symbol, final OrderAction action,
                                       final OrderType type, final long price, final long size) {
        return ApiPlaceOrder.builder().uid(uid).orderId(orderIdOf(id)).symbol(symbol)
                .action(action).orderType(type).price(price).size(size).build();
    }

    /**
     * Each risk engine records the snapshot in the main log, all with the same journal sequence.
     */
    private static long readJournalSeq(final Path mainLog) throws IOException {
        final List<Long> sequences = Files.readAllLines(mainLog).stream()
                .filter(line -> line.contains(" snapshotId=" + SNAPSHOT_ID + " type=RE "))
                .map(line -> Arrays.stream(line.split(" ")).filter(field -> field.startsWith("journalSeq=")).findFirst().orElseThrow())
                .map(field -> Long.parseLong(field.substring("journalSeq=".length())))
                .toList();
        assertEquals(RISK_SHARDS, sequences.size());
        assertEquals(sequences.getFirst(), sequences.getLast());
        return sequences.getFirst();
    }

    private static int riskShard(final UUID uid) {
        return Sharding.uidShardForCount(uid.getMostSignificantBits(), uid.getLeastSignificantBits(), RISK_SHARDS);
    }

    private static PerformanceConfiguration config(final PipelineType type) {
        return PerformanceConfiguration.baseBuilder()
                .pipelineType(type)
                .riskEnginesNum(RISK_SHARDS)
                .epochNanoClock(() -> CLOCK_NS)
                .build();
    }

    private static SerializationConfiguration journaling(final Path directory) {
        final DiskSerializationProcessorConfiguration disk = DiskSerializationProcessorConfiguration.builder()
                .storageFolder(directory.toString())
                .snapshotLz4CompressorFactory(LZ4_FAST)
                .journalFileMaxSize(2L * 1024 * 1024)
                .journalBufferSize(64 * 1024)
                .journalBatchCompressThreshold(2048)
                .journalLz4CompressorFactory(LZ4_FAST)
                .build();
        return new SerializationConfiguration(true, cfg -> new DiskSerializationProcessor(cfg, disk));
    }

    private record PositionState(PositionDirection direction, long openVolume, long openPriceSum, long profit,
                                 long pendingSellSize, long pendingBuySize) {
    }

    private record State(SingleUserReportResult maker, SingleUserReportResult taker,
                         TotalCurrencyBalanceReportResult totals, int stateHash) {

        static State of(final ExchangeTestContainer container) throws Exception {
            final int stateHash = container.requestStateHash(); // finish risk release before the reports
            final TotalCurrencyBalanceReportResult totals = container.totalBalanceReport();
            assertTrue(totals.isGlobalBalancesAllZero());
            return new State(container.getUserProfile(MAKER), container.getUserProfile(TAKER), totals, stateHash);
        }
    }
}
