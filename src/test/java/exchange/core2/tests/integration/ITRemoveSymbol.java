/*
 * Copyright 2026 Maksim Zheravin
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
import exchange.core2.core.common.SymbolType;
import exchange.core2.core.common.api.ApiCancelOrder;
import exchange.core2.core.common.api.ApiOrderBookRequest;
import exchange.core2.core.common.api.ApiPersistState;
import exchange.core2.core.common.api.ApiPlaceOrder;
import exchange.core2.core.common.api.binary.RemoveSymbolCommand;
import exchange.core2.core.common.cmd.CommandResultCode;
import exchange.core2.core.common.config.InitialStateConfiguration;
import exchange.core2.core.common.config.PerformanceConfiguration;
import exchange.core2.core.common.config.SerializationConfiguration;
import exchange.core2.core.processors.RiskEngine;
import exchange.core2.tests.util.ExchangeTestContainer;
import exchange.core2.tests.util.L2MarketDataHelper;
import exchange.core2.tests.util.TestConstants;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

import static exchange.core2.core.common.OrderAction.ASK;
import static exchange.core2.core.common.OrderAction.BID;
import static exchange.core2.core.common.OrderType.GTC;
import static exchange.core2.core.common.OrderType.IOC;
import static exchange.core2.core.common.cmd.CommandResultCode.*;
import static exchange.core2.tests.util.TestConstants.*;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.core.Is.is;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Removing a symbol with {@link RemoveSymbolCommand}.
 */
public abstract class ITRemoveSymbol {

    // owned by matching engine shard 1 and shard 0 when there are two shards
    private static final int[] EXCHANGE_SYMBOLS = {SYMBOL_EXCHANGE, SYMBOL_EXCHANGE + 1};

    public abstract PerformanceConfiguration getPerformanceConfiguration();

    @Test
    @Timeout(10)
    public void removesExchangePairOnceItsOrdersAreGone() throws Exception {
        for (final int symbolId : EXCHANGE_SYMBOLS) {
            try (final ExchangeTestContainer container = ExchangeTestContainer.create(getPerformanceConfiguration())) {
                final CoreSymbolSpecification spec = exchangePair(symbolId);
                container.addSymbol(spec);
                container.addSymbol(SYMBOLSPEC_EUR_USD);
                container.initBasicUsers();

                container.submitCommandSync(order(UID_1, 101, symbolId, ASK, GTC, 1600, 0, 7), SUCCESS);
                container.submitCommandSync(order(UID_2, 201, symbolId, BID, IOC, 1700, 1800, 2), SUCCESS);

                assertThat(removeSymbol(container, symbolId), is(SYMBOL_MGMT_SYMBOL_NOT_REMOVABLE_HAS_ORDERS));
                assertEquals(new L2MarketDataHelper().addAsk(1600, 5).build(), container.requestCurrentOrderBook(symbolId));

                container.submitCommandSync(cancel(UID_1, 101, symbolId), SUCCESS);
                assertThat(removeSymbol(container, symbolId), is(SUCCESS));
                assertThat(removeSymbol(container, symbolId), is(SYMBOL_MGMT_SYMBOL_NOT_FOUND));

                // rejected as for a symbol that never existed, without holding funds
                container.submitCommandSync(order(UID_1, 102, symbolId, ASK, GTC, 1600, 0, 1), MATCHING_INVALID_ORDER_BOOK_ID);
                container.submitCommandSync(new ApiOrderBookRequest(symbolId, 10), MATCHING_INVALID_ORDER_BOOK_ID);
                assertTrue(container.totalBalanceReport().isGlobalBalancesAllZero());
                assertTrue(container.getUserProfile(UID_1).fetchIndexedOrders().isEmpty());

                // the other symbol keeps trading
                container.submitCommandSync(order(UID_3, 301, SYMBOL_MARGIN, ASK, GTC, 1600, 0, 1), SUCCESS);

                // the symbol id can be added again
                container.addSymbol(spec);
                container.submitCommandSync(order(UID_1, 103, symbolId, ASK, GTC, 1600, 0, 3), SUCCESS);
                container.submitCommandSync(order(UID_2, 202, symbolId, BID, IOC, 1700, 1800, 3), SUCCESS);
                assertEquals(new L2MarketDataHelper().build(), container.requestCurrentOrderBook(symbolId));
                assertTrue(container.totalBalanceReport().isGlobalBalancesAllZero());
            }
        }
    }

    @Test
    @Timeout(10)
    public void keepsMarginSymbolWhileUsersHoldPositions() {
        try (final ExchangeTestContainer container = ExchangeTestContainer.create(getPerformanceConfiguration())) {
            container.addSymbol(SYMBOLSPEC_EUR_USD);
            // on the last risk engine shard, so another shard than shard 0 rejects the removal
            final List<UUID> users = usersOnLastRiskShard(2);
            final UUID maker = users.get(0);
            final UUID taker = users.get(1);
            container.initBasicUser(maker);
            container.initBasicUser(taker);

            container.submitCommandSync(order(maker, 101, SYMBOL_MARGIN, ASK, GTC, 1600, 0, 2), SUCCESS);
            assertThat(removeSymbol(container, SYMBOL_MARGIN), is(SYMBOL_MGMT_SYMBOL_NOT_REMOVABLE_HAS_ORDERS));

            // the book is empty now, but both users hold a position
            container.submitCommandSync(order(taker, 201, SYMBOL_MARGIN, BID, IOC, 1600, 0, 2), SUCCESS);
            assertThat(removeSymbol(container, SYMBOL_MARGIN), is(SYMBOL_MGMT_SYMBOL_NOT_REMOVABLE_HAS_POSITIONS));

            // the symbol is intact: the positions are closed through its order book
            container.submitCommandSync(order(taker, 202, SYMBOL_MARGIN, ASK, GTC, 1610, 0, 2), SUCCESS);
            container.submitCommandSync(order(maker, 102, SYMBOL_MARGIN, BID, IOC, 1610, 0, 2), SUCCESS);

            assertThat(removeSymbol(container, SYMBOL_MARGIN), is(SUCCESS));
            container.submitCommandSync(order(maker, 103, SYMBOL_MARGIN, ASK, GTC, 1600, 0, 1), MATCHING_INVALID_ORDER_BOOK_ID);
            assertTrue(container.totalBalanceReport().isGlobalBalancesAllZero());
        }
    }

    @Test
    @Timeout(10)
    public void rejectsOrderSentRightAfterTheRemoval() {
        try (final ExchangeTestContainer container = ExchangeTestContainer.create(getPerformanceConfiguration())) {
            final CoreSymbolSpecification spec = exchangePair(SYMBOL_EXCHANGE);
            container.addSymbol(spec);
            container.initBasicUsers();

            for (int i = 0; i < 20; i++) {
                // no wait between them: the order must not pass the risk check against the removed symbol,
                // or it holds funds that no order book returns
                final CompletableFuture<CommandResultCode> removal =
                        container.getApi().submitBinaryDataAsync(new RemoveSymbolCommand(SYMBOL_EXCHANGE));
                final CompletableFuture<CommandResultCode> order =
                        container.getApi().submitCommandAsync(order(UID_1, 100 + i, SYMBOL_EXCHANGE, ASK, GTC, 1600, 0, 1));

                assertThat(removal.join(), is(SUCCESS));
                assertThat(order.join(), is(MATCHING_INVALID_ORDER_BOOK_ID));
                assertTrue(container.totalBalanceReport().isGlobalBalancesAllZero());

                container.addSymbol(spec);
            }
        }
    }

    @Test
    @Timeout(30)
    public void restoresRemovalsFromSnapshotAndJournal() throws Exception {
        final int removedBeforeSnapshot = EXCHANGE_SYMBOLS[0];
        final int removedInJournal = EXCHANGE_SYMBOLS[1];

        final String exchangeId = ExchangeTestContainer.timeBasedExchangeId();
        final long snapshotId = System.currentTimeMillis() * 1000;
        final int stateHash;

        try (final ExchangeTestContainer container = ExchangeTestContainer.create(
                getPerformanceConfiguration(),
                InitialStateConfiguration.cleanStartJournaling(exchangeId),
                SerializationConfiguration.DISK_JOURNALING)) {

            container.addSymbol(exchangePair(removedBeforeSnapshot));
            container.addSymbol(exchangePair(removedInJournal));
            container.initBasicUsers();

            assertThat(removeSymbol(container, removedBeforeSnapshot), is(SUCCESS));
            container.submitCommandSync(ApiPersistState.builder().dumpId(snapshotId).build(), SUCCESS);

            container.submitCommandSync(order(UID_1, 101, removedInJournal, ASK, GTC, 1600, 0, 7), SUCCESS);
            assertThat(removeSymbol(container, removedInJournal), is(SYMBOL_MGMT_SYMBOL_NOT_REMOVABLE_HAS_ORDERS));
            container.submitCommandSync(cancel(UID_1, 101, removedInJournal), SUCCESS);
            assertThat(removeSymbol(container, removedInJournal), is(SUCCESS));

            stateHash = container.requestStateHash();
        }

        try (final ExchangeTestContainer restored = ExchangeTestContainer.create(
                getPerformanceConfiguration(),
                InitialStateConfiguration.lastKnownStateFromJournal(exchangeId, snapshotId, 0L),
                SerializationConfiguration.DISK_JOURNALING)) {

            assertTrue(restored.totalBalanceReport().isGlobalBalancesAllZero());
            assertThat(restored.requestStateHash(), is(stateHash));

            for (final int symbolId : EXCHANGE_SYMBOLS) {
                restored.submitCommandSync(order(UID_1, 102, symbolId, ASK, GTC, 1600, 0, 1), MATCHING_INVALID_ORDER_BOOK_ID);
                assertThat(removeSymbol(restored, symbolId), is(SYMBOL_MGMT_SYMBOL_NOT_FOUND));
            }
        }
    }

    private static CommandResultCode removeSymbol(final ExchangeTestContainer container, final int symbolId) {
        return container.getApi().submitBinaryDataAsync(new RemoveSymbolCommand(symbolId)).join();
    }

    private static CoreSymbolSpecification exchangePair(final int symbolId) {
        final CoreSymbolSpecification template = SYMBOLSPEC_ETH_XBT;
        return CoreSymbolSpecification.builder()
                .symbolId(symbolId)
                .type(SymbolType.CURRENCY_EXCHANGE_PAIR)
                .baseCurrency(template.baseCurrency)
                .quoteCurrency(template.quoteCurrency)
                .baseScaleK(template.baseScaleK)
                .quoteScaleK(template.quoteScaleK)
                .takerFee(template.takerFee)
                .makerFee(template.makerFee)
                .build();
    }

    private static ApiPlaceOrder order(final UUID uid, final long orderNum, final int symbol, final OrderAction action,
                                       final OrderType type, final long price, final long reservePrice, final long size) {
        return ApiPlaceOrder.builder()
                .uid(uid)
                .orderId(TestConstants.orderIdOf(orderNum))
                .symbol(symbol)
                .action(action)
                .orderType(type)
                .price(price)
                .reservePrice(reservePrice)
                .size(size)
                .build();
    }

    private static ApiCancelOrder cancel(final UUID uid, final long orderNum, final int symbol) {
        return ApiCancelOrder.builder().uid(uid).orderId(TestConstants.orderIdOf(orderNum)).symbol(symbol).build();
    }

    private List<UUID> usersOnLastRiskShard(final int count) {
        final int numShards = getPerformanceConfiguration().getRiskEnginesNum();
        final int lastShard = numShards - 1;
        final List<UUID> users = new ArrayList<>();
        for (long n = 2_000_000; users.size() < count; n++) {
            final UUID uid = TestConstants.uidOf(n);
            if (RiskEngine.uidShardForCount(uid.getMostSignificantBits(), uid.getLeastSignificantBits(), numShards) == lastShard) {
                users.add(uid);
            }
        }
        return users;
    }
}
