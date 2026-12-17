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

import com.google.common.collect.Iterables;
import exchange.core2.core.common.*;
import exchange.core2.core.common.api.*;
import exchange.core2.core.common.cmd.CommandResultCode;
import exchange.core2.core.common.cmd.OrderCommand;
import exchange.core2.core.common.cmd.OrderCommandType;
import exchange.core2.core.common.config.LoggingConfiguration;
import exchange.core2.core.orderbook.IOrderBook;
import exchange.core2.core.orderbook.OrderBookNaiveImpl;
import org.apache.commons.math3.distribution.ParetoDistribution;
import org.apache.commons.math3.distribution.RealDistribution;
import org.apache.commons.math3.random.JDKRandomGenerator;
import org.eclipse.collections.impl.map.mutable.primitive.IntIntHashMap;
import org.jetbrains.annotations.NotNull;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.LongConsumer;
import java.util.function.UnaryOperator;
import java.util.stream.Collectors;
import java.util.stream.DoubleStream;

import static exchange.core2.tests.util.TestConstants.SYMBOLSPEC_EUR_USD;

public final class TestOrdersGenerator {

    private static final Logger log = LoggerFactory.getLogger(TestOrdersGenerator.class);


    public static final double CENTRAL_MOVE_ALPHA = 0.01;

    public static final int CHECK_ORDERBOOK_STAT_EVERY_NTH_COMMAND = 512;

    public static final UnaryOperator<Integer> UID_PLAIN_MAPPER = i -> i + 1;

    // TODO allow limiting max volume
    // TODO allow limiting number of opened positions (currently it just grows)
    // TODO use longs for prices (optionally)

    public static MultiSymbolGenResult generateMultipleSymbols(final TestOrdersGeneratorConfig config) {

        final List<CoreSymbolSpecification> coreSymbolSpecifications = config.coreSymbolSpecifications;
        final int totalTransactionsNumber = config.totalTransactionsNumber;
        final List<BitSet> usersAccounts = config.usersAccounts;
        final UserCurrencyAccountsGenerator.CompactUserAccounts compactUsersAccounts = config.compactUsersAccounts;
        final int targetOrderBookOrdersTotal = config.targetOrderBookOrdersTotal;
        final int seed = config.seed;

        final Map<Integer, GenResult> genResults = new HashMap<>();
        final List<List<ApiCommand>> fillLists = new ArrayList<>(coreSymbolSpecifications.size());
        final List<List<ApiCommand>> benchmarkLists = new ArrayList<>(coreSymbolSpecifications.size());

        try (ExecutionTime ignore = new ExecutionTime(t -> log.debug("All test commands generated in {}", t))) {

            final double[] distribution = createWeightedDistribution(coreSymbolSpecifications.size(), seed);
            int quotaLeft = totalTransactionsNumber;
            final Map<Integer, CompletableFuture<SymbolApiGenResult>> futures = new HashMap<>();

            final LongConsumer sharedProgressLogger = createAsyncProgressLogger(totalTransactionsNumber + targetOrderBookOrdersTotal);

            for (int i = coreSymbolSpecifications.size() - 1; i >= 0; i--) {
                final CoreSymbolSpecification spec = coreSymbolSpecifications.get(i);
                final int orderBookSizeTarget = (int) (targetOrderBookOrdersTotal * distribution[i] + 0.5);
                final int commandsNum = (i != 0) ? (int) (totalTransactionsNumber * distribution[i] + 0.5) : Math.max(quotaLeft, 1);
                quotaLeft -= commandsNum;
//                log.debug("{}. Generating symbol {} : commands={} orderBookSizeTarget={} (quotaLeft={})", i, spec.symbolId, commandsNum, orderBookSizeTarget, quotaLeft);
                futures.put(spec.symbolId, CompletableFuture.supplyAsync(() -> {
                    final int[] uidsAvailableForSymbol = compactUsersAccounts != null
                            ? compactUsersAccounts.createUserListForSymbol(spec, commandsNum)
                            : UserCurrencyAccountsGenerator.createUserListForSymbol(usersAccounts, spec, commandsNum);
                    return generateApiCommands(commandsNum, orderBookSizeTarget, uidsAvailableForSymbol, spec.symbolId, false, config.avalancheIOC, sharedProgressLogger, seed);
                }));
            }

            futures.forEach((symbol, future) -> {
                try {
                    final SymbolApiGenResult symRes = future.get();
                    genResults.put(symbol, GenResult.builder()
                            .commandsFill(Collections.emptyList())
                            .commandsBenchmark(Collections.emptyList())
                            .finalOrderbookHash(symRes.finalOrderbookHash)
                            .finalOrderBookSnapshot(symRes.finalOrderBookSnapshot)
                            .build());
                    fillLists.add(symRes.apiCommandsFill);
                    benchmarkLists.add(symRes.apiCommandsBenchmark);
                } catch (InterruptedException | ExecutionException ex) {
                    throw new IllegalStateException("Exception while generating commands for symbol " + symbol, ex);
                }
            });
        }

        int benchmarkCmdSize = 0;
        for (final List<ApiCommand> list : benchmarkLists) {
            benchmarkCmdSize += list.size();
        }

        final CompletableFuture<List<ApiCommand>> apiCommandsFill = mergeApiCommands(fillLists, config.seed, false);
        final CompletableFuture<List<ApiCommand>> apiCommandsBenchmark = mergeApiCommands(benchmarkLists, config.seed, true);

        return MultiSymbolGenResult.builder()
                .genResults(genResults)
                .apiCommandsFill(apiCommandsFill)
                .apiCommandsBenchmark(apiCommandsBenchmark)
                .benchmarkCommandsSize(benchmarkCmdSize)
                .build();
    }

    private record SymbolApiGenResult(
            L2MarketData finalOrderBookSnapshot,
            int finalOrderbookHash,
            List<ApiCommand> apiCommandsFill,
            List<ApiCommand> apiCommandsBenchmark) {
    }

    private static CompletableFuture<List<ApiCommand>> mergeApiCommands(
            final List<List<ApiCommand>> commandsLists,
            final long seed,
            final boolean takeBenchmark) {

        int totalCount = 0;
        for (final List<ApiCommand> list : commandsLists) {
            totalCount += list.size();
        }

        log.debug("Merging {} commands for {} symbols ({})...",
                totalCount, commandsLists.size(), takeBenchmark ? "benchmark" : "preFill");

        final List<ApiCommand> merged = commandsLists.size() == 1
                ? commandsLists.get(0)
                : RandomCollectionsMerger.mergeCollections(commandsLists, seed);

        final CompletableFuture<List<ApiCommand>> resultFuture = CompletableFuture.completedFuture(merged);

        if (takeBenchmark) {
            CompletableFuture.runAsync(() -> printApiStatistics(merged));
        }

        return resultFuture;
    }

    public static double[] createWeightedDistribution(int size, int seed) {
        final RealDistribution paretoDistribution = new ParetoDistribution(new JDKRandomGenerator(seed), 0.001, 1.5);
        final double[] paretoRaw = DoubleStream.generate(paretoDistribution::sample).limit(size).toArray();

        // normalize
        final double sum = Arrays.stream(paretoRaw).sum();
        double[] doubles = Arrays.stream(paretoRaw).map(x -> x / sum).toArray();
//        Arrays.stream(doubles).sorted().forEach(d -> log.debug("{}", d));
        return doubles;
    }

    @NotNull
    public static LongConsumer createAsyncProgressLogger(int totalTransactionsNumber) {
        final long progressLogInterval = 5_000_000_000L; // 5 sec
        final AtomicLong nextUpdateTime = new AtomicLong(System.nanoTime() + progressLogInterval);
        final LongAdder progress = new LongAdder();
        return transactions -> {
            progress.add(transactions);
            final long whenLogNext = nextUpdateTime.get();
            final long timeNow = System.nanoTime();
            if (timeNow > whenLogNext) {
                if (nextUpdateTime.compareAndSet(whenLogNext, timeNow + progressLogInterval)) {
                    // whichever thread won - it should print progress
                    final long done = progress.sum();
                    log.debug(String.format("Generating commands progress: %.01f%% done (%d of %d)...",
                            done * 100.0 / totalTransactionsNumber, done, totalTransactionsNumber));
                }
            }
        };
    }

    /**
     * Generates {@link ApiCommand} lists directly while driving the local reference book with a single reused
     * {@link OrderCommand}, avoiding intermediate {@link OrderCommand} lists, builder objects and duplicate {@link UUID}s.
     * Produces the exact same command stream and final order book state as {@link #generateCommands} + {@link #convertToApiCommand}.
     */
    private static SymbolApiGenResult generateApiCommands(
            final int benchmarkTransactionsNumber,
            final int targetOrderBookOrders,
            final int[] uidsAvailableForSymbol,
            final int symbol,
            final boolean enableSlidingPrice,
            final boolean avalancheIOC,
            final LongConsumer asyncProgressConsumer,
            final int seed) {

        final IOrderBook orderBook = new OrderBookNaiveImpl(SYMBOLSPEC_EUR_USD, LoggingConfiguration.DEFAULT);
        final int numUsers = uidsAvailableForSymbol.length;

        // Store (uidIdx + 1) in session.orderUids (always >= 1) so user UUIDs can be looked up from cachedUserUuids in O(1).
        final TestOrdersGeneratorSession session = new TestOrdersGeneratorSession(
                orderBook,
                benchmarkTransactionsNumber,
                targetOrderBookOrders / 2, // asks + bids
                avalancheIOC,
                numUsers,
                UID_PLAIN_MAPPER,
                symbol,
                enableSlidingPrice,
                seed);

        final UUID[] cachedUserUuids = new UUID[numUsers];
        final ArrayList<UUID> orderUuids = new ArrayList<>(targetOrderBookOrders + benchmarkTransactionsNumber / 5 + 16);
        orderUuids.add(null); // orderId seq starts at 1

        final List<ApiCommand> commandsFill = new ArrayList<>(targetOrderBookOrders);
        final List<ApiCommand> commandsBenchmark = new ArrayList<>(benchmarkTransactionsNumber);

        final OrderCommand scratchCmd = new OrderCommand();
        scratchCmd.symbol = symbol;

        int nextSizeCheck = Math.min(CHECK_ORDERBOOK_STAT_EVERY_NTH_COMMAND, targetOrderBookOrders + 1);
        final int totalCommandsNumber = benchmarkTransactionsNumber + targetOrderBookOrders;
        int lastProgressReported = 0;

        for (int i = 0; i < totalCommandsNumber; i++) {

            final boolean fillInProgress = i < targetOrderBookOrders;
            final ApiCommand apiCmd;

            if (fillInProgress) {
                apiCmd = generateRandomGtcApiOrder(session, uidsAvailableForSymbol, cachedUserUuids, orderUuids, scratchCmd);
                commandsFill.add(apiCmd);
            } else {
                apiCmd = generateRandomApiOrder(session, uidsAvailableForSymbol, cachedUserUuids, orderUuids, scratchCmd);
                commandsBenchmark.add(apiCmd);
            }

            scratchCmd.resultCode = CommandResultCode.VALID_FOR_MATCHING_ENGINE;
            scratchCmd.symbol = session.symbol;

            final CommandResultCode resultCode = IOrderBook.processCommand(orderBook, scratchCmd);
            if (resultCode != CommandResultCode.SUCCESS) {
                throw new IllegalStateException("Unsuccessful result code: " + resultCode + " for " + scratchCmd);
            }

            // process and cleanup matcher events
            scratchCmd.processMatcherEvents(ev -> matcherTradeEventEventHandler(session, ev, scratchCmd));
            scratchCmd.matcherEvent = null;
            scratchCmd.marketData = null;

            if (i >= nextSizeCheck) {
                nextSizeCheck += Math.min(CHECK_ORDERBOOK_STAT_EVERY_NTH_COMMAND, targetOrderBookOrders + 1);
                updateOrderBookSizeStat(session);
            }

            if (i % 10000 == 9999) {
                asyncProgressConsumer.accept(i - lastProgressReported);
                lastProgressReported = i;
            }
        }

        asyncProgressConsumer.accept(totalCommandsNumber - lastProgressReported);
        updateOrderBookSizeStat(session);

        final L2MarketData l2MarketData = orderBook.getL2MarketDataSnapshot(Integer.MAX_VALUE);

        return new SymbolApiGenResult(l2MarketData, orderBook.stateHash(), commandsFill, commandsBenchmark);
    }

    private static UUID cachedUserUuid(final int storedUid,
                                       final int[] uidsAvailableForSymbol,
                                       final UUID[] cachedUserUuids) {
        final int idx = storedUid - 1;
        UUID uuid = cachedUserUuids[idx];
        if (uuid == null) {
            uuid = TestConstants.uidOf(uidsAvailableForSymbol[idx]);
            cachedUserUuids[idx] = uuid;
        }
        return uuid;
    }

    private static void resetScratchForPlace(final OrderCommand cmd,
                                             final OrderType orderType,
                                             final OrderAction action,
                                             final UUID orderUuid,
                                             final UUID userUuid,
                                             final long price,
                                             final long reserveBidPrice,
                                             final long size) {
        cmd.command = OrderCommandType.PLACE_ORDER;
        cmd.orderType = orderType;
        cmd.action = action;
        cmd.orderIdHi = orderUuid.getMostSignificantBits();
        cmd.orderIdLo = orderUuid.getLeastSignificantBits();
        cmd.uidHi = userUuid.getMostSignificantBits();
        cmd.uidLo = userUuid.getLeastSignificantBits();
        cmd.price = price;
        cmd.reserveBidPrice = reserveBidPrice;
        cmd.size = size;
        cmd.orderTakerFee = -1L;
        cmd.orderMakerFee = -1L;
        cmd.timestamp = 0L;
        cmd.expireAt = 0L;
        cmd.userCookie = 0;
        cmd.matcherEvent = null;
        cmd.marketData = null;
    }

    private static ApiCommand generateRandomApiOrder(final TestOrdersGeneratorSession session,
                                                     final int[] uidsAvailableForSymbol,
                                                     final UUID[] cachedUserUuids,
                                                     final ArrayList<UUID> orderUuids,
                                                     final OrderCommand scratchCmd) {

        final Random rand = session.rand;

        final int lackOfOrdersAsk = session.targetOrderBookOrdersHalf - session.lastOrderBookOrdersSizeAsk;
        final int lackOfOrdersBid = session.targetOrderBookOrdersHalf - session.lastOrderBookOrdersSizeBid;
        if (!session.initialOrdersPlaced && lackOfOrdersAsk <= 0 && lackOfOrdersBid <= 0) {
            session.initialOrdersPlaced = true;

            session.counterPlaceMarket = 0;
            session.counterPlaceLimit = 0;
            session.counterCancel = 0;
            session.counterMove = 0;
            session.counterReduce = 0;
        }

        final OrderAction action = (rand.nextInt(4) + session.priceDirection >= 2)
                ? OrderAction.BID
                : OrderAction.ASK;

        final int lackOfOrders = (action == OrderAction.ASK) ? lackOfOrdersAsk : lackOfOrdersBid;

        final boolean requireFastFill = session.filledAtSeq == null || lackOfOrders > session.lackOrOrdersFastFillThreshold;

        final boolean growOrders = lackOfOrders > 0;

        if (session.filledAtSeq == null && !growOrders) {
            session.filledAtSeq = session.seq;
        }

        final int q = rand.nextInt(growOrders
                ? (requireFastFill ? 2 : 10)
                : 40);

        if (q < 2 || session.orderUids.isEmpty()) {
            if (growOrders) {
                return generateRandomGtcApiOrder(session, uidsAvailableForSymbol, cachedUserUuids, orderUuids, scratchCmd);
            } else {
                return generateRandomInstantApiOrder(session, uidsAvailableForSymbol, cachedUserUuids, orderUuids, scratchCmd);
            }
        }

        int size = Math.min(session.orderUids.size(), 512);

        int randPos = rand.nextInt(size);
        Iterator<Map.Entry<Integer, Integer>> iterator = session.orderUids.entrySet().iterator();

        Map.Entry<Integer, Integer> rec = iterator.next();
        for (int i = 0; i < randPos; i++) {
            rec = iterator.next();
        }
        int orderId = rec.getKey();

        int storedUid = rec.getValue();
        if (storedUid == 0) {
            throw new IllegalStateException();
        }

        final UUID orderUuid = orderUuids.get(orderId);
        final UUID userUuid = cachedUserUuid(storedUid, uidsAvailableForSymbol, cachedUserUuids);

        scratchCmd.orderIdHi = orderUuid.getMostSignificantBits();
        scratchCmd.orderIdLo = orderUuid.getLeastSignificantBits();
        scratchCmd.uidHi = userUuid.getMostSignificantBits();
        scratchCmd.uidLo = userUuid.getLeastSignificantBits();
        scratchCmd.action = null;
        scratchCmd.orderType = null;
        scratchCmd.reserveBidPrice = 0L;
        scratchCmd.orderTakerFee = -1L;
        scratchCmd.orderMakerFee = -1L;
        scratchCmd.timestamp = 0L;
        scratchCmd.expireAt = 0L;
        scratchCmd.matcherEvent = null;
        scratchCmd.marketData = null;

        if (q == 2) {
            session.orderUids.remove(orderId);
            session.counterCancel++;
            scratchCmd.command = OrderCommandType.CANCEL_ORDER;
            scratchCmd.price = 0L;
            scratchCmd.size = 0L;
            return new ApiCancelOrder(orderUuid, userUuid, session.symbol);

        } else if (q == 3) {
            session.counterReduce++;

            int prevSize = session.orderSizes.get(orderId);
            int reduceBy = session.rand.nextInt(prevSize) + 1;
            scratchCmd.command = OrderCommandType.REDUCE_ORDER;
            scratchCmd.price = 0L;
            scratchCmd.size = reduceBy;
            return new ApiReduceOrder(orderUuid, userUuid, session.symbol, reduceBy);

        } else {
            int prevPrice = session.orderPrices.get(orderId);
            if (prevPrice == 0) {
                throw new IllegalStateException();
            }

            double priceMove = (session.lastTradePrice - prevPrice) * CENTRAL_MOVE_ALPHA;
            int priceMoveRounded;
            if (prevPrice > session.lastTradePrice) {
                priceMoveRounded = (int) Math.floor(priceMove);
            } else if (prevPrice < session.lastTradePrice) {
                priceMoveRounded = (int) Math.ceil(priceMove);
            } else {
                priceMoveRounded = rand.nextInt(2) * 2 - 1;
            }

            final int newPrice = Math.min(prevPrice + priceMoveRounded, (int) session.maxPrice);

            session.counterMove++;
            session.orderPrices.put(orderId, newPrice);

            scratchCmd.command = OrderCommandType.MOVE_ORDER;
            scratchCmd.price = newPrice;
            scratchCmd.size = 0L;
            return new ApiMoveOrder(orderUuid, newPrice, userUuid, session.symbol);
        }
    }

    private static ApiCommand generateRandomGtcApiOrder(final TestOrdersGeneratorSession session,
                                                        final int[] uidsAvailableForSymbol,
                                                        final UUID[] cachedUserUuids,
                                                        final ArrayList<UUID> orderUuids,
                                                        final OrderCommand scratchCmd) {

        final Random rand = session.rand;

        final OrderAction action = (rand.nextInt(4) + session.priceDirection >= 2) ? OrderAction.BID : OrderAction.ASK;
        final int storedUid = session.uidMapper.apply(rand.nextInt(session.numUsers));
        final int newOrderId = session.seq;

        final int dev = 1 + (int) (Math.pow(rand.nextDouble(), 2) * session.priceDeviation);

        long p = 0;
        final int x = 4;
        for (int i = 0; i < x; i++) {
            p += rand.nextInt(dev);
        }
        p = p / x * 2 - dev;
        if (p > 0 ^ action == OrderAction.ASK) {
            p = -p;
        }

        final int price = (int) session.lastTradePrice + (int) p;
        final int size = 1 + rand.nextInt(6) * rand.nextInt(6) * rand.nextInt(6);

        session.orderPrices.put(newOrderId, price);
        session.orderSizes.put(newOrderId, size);
        session.orderUids.put(newOrderId, storedUid);
        session.counterPlaceLimit++;
        session.seq++;

        final UUID orderUuid = TestConstants.orderIdOf(newOrderId);
        orderUuids.add(orderUuid);
        final UUID userUuid = cachedUserUuid(storedUid, uidsAvailableForSymbol, cachedUserUuids);
        final long reserveBidPrice = action == OrderAction.BID ? session.maxPrice : 0L;

        resetScratchForPlace(scratchCmd, OrderType.GTC, action, orderUuid, userUuid, price, reserveBidPrice, size);
        return new ApiPlaceOrder(price, size, orderUuid, action, OrderType.GTC, userUuid, session.symbol, 0, reserveBidPrice, -1L, -1L);
    }

    private static ApiCommand generateRandomInstantApiOrder(final TestOrdersGeneratorSession session,
                                                            final int[] uidsAvailableForSymbol,
                                                            final UUID[] cachedUserUuids,
                                                            final ArrayList<UUID> orderUuids,
                                                            final OrderCommand scratchCmd) {

        final Random rand = session.rand;

        final OrderAction action = (rand.nextInt(4) + session.priceDirection >= 2) ? OrderAction.BID : OrderAction.ASK;
        final int storedUid = session.uidMapper.apply(rand.nextInt(session.numUsers));
        final int newOrderId = session.seq;

        final long priceLimit = action == OrderAction.BID ? session.maxPrice : session.minPrice;

        final long size;
        final OrderType orderType;
        final long priceOrBudget;
        final long reserveBidPrice;

        if (session.avalancheIOC) {
            orderType = OrderType.IOC;
            priceOrBudget = priceLimit;
            reserveBidPrice = action == OrderAction.BID ? session.maxPrice : 0;
            final long availableVolume = action == OrderAction.ASK ? session.lastTotalVolumeAsk : session.lastTotalVolumeBid;

            long bigRand = rand.nextLong();
            bigRand = bigRand < 0 ? -1 - bigRand : bigRand;
            size = 1 + bigRand % (availableVolume + 1);

            if (action == OrderAction.ASK) {
                session.lastTotalVolumeAsk = Math.max(session.lastTotalVolumeAsk - size, 0);
            } else {
                session.lastTotalVolumeBid = Math.max(session.lastTotalVolumeAsk - size, 0);
            }

        } else if (rand.nextInt(32) == 0) {
            orderType = OrderType.FOK_BUDGET;
            size = 1L + (long) rand.nextInt(8) * rand.nextInt(8) * rand.nextInt(8);
            priceOrBudget = size * priceLimit;
            reserveBidPrice = priceOrBudget;
        } else {
            orderType = OrderType.IOC;
            priceOrBudget = priceLimit;
            reserveBidPrice = action == OrderAction.BID ? session.maxPrice : 0;
            size = 1L + (long) rand.nextInt(6) * rand.nextInt(6) * rand.nextInt(6);
        }

        session.orderSizes.put(newOrderId, (int) size);
        session.counterPlaceMarket++;
        session.seq++;

        final UUID orderUuid = TestConstants.orderIdOf(newOrderId);
        orderUuids.add(null); // instant orders never rest in the book
        final UUID userUuid = cachedUserUuid(storedUid, uidsAvailableForSymbol, cachedUserUuids);

        resetScratchForPlace(scratchCmd, orderType, action, orderUuid, userUuid, priceOrBudget, reserveBidPrice, size);
        return new ApiPlaceOrder(priceOrBudget, size, orderUuid, action, orderType, userUuid, session.symbol, 0, reserveBidPrice, -1L, -1L);
    }

    public static GenResult generateCommands(
            final int benchmarkTransactionsNumber,
            final int targetOrderBookOrders,
            final int numUsers,
            final UnaryOperator<Integer> uidMapper,
            final int symbol,
            final boolean enableSlidingPrice,
            final boolean avalancheIOC,
            final LongConsumer asyncProgressConsumer,
            final int seed) {

        // TODO specify symbol type (for testing exchange-bid-move rejects)
        final IOrderBook orderBook = new OrderBookNaiveImpl(SYMBOLSPEC_EUR_USD, LoggingConfiguration.DEFAULT);
//        final IOrderBook orderBook = new OrderBookDirectImpl(SYMBOLSPEC_EUR_USD, ObjectsPool.createDefaultTestPool());

        final TestOrdersGeneratorSession session = new TestOrdersGeneratorSession(
                orderBook,
                benchmarkTransactionsNumber,
                targetOrderBookOrders / 2, // asks + bids
                avalancheIOC,
                numUsers,
                uidMapper,
                symbol,
                enableSlidingPrice,
                seed);

        final List<OrderCommand> commandsFill = new ArrayList<>(targetOrderBookOrders);
        final List<OrderCommand> commandsBenchmark = new ArrayList<>(benchmarkTransactionsNumber);

        int nextSizeCheck = Math.min(CHECK_ORDERBOOK_STAT_EVERY_NTH_COMMAND, targetOrderBookOrders + 1);

        final int totalCommandsNumber = benchmarkTransactionsNumber + targetOrderBookOrders;

        int lastProgressReported = 0;

        for (int i = 0; i < totalCommandsNumber; i++) {

            final boolean fillInProgress = i < targetOrderBookOrders;

            final OrderCommand cmd;

            if (fillInProgress) {
                cmd = generateRandomGtcOrder(session);
                commandsFill.add(cmd);
            } else {
                cmd = generateRandomOrder(session);
                commandsBenchmark.add(cmd);
            }

            cmd.resultCode = CommandResultCode.VALID_FOR_MATCHING_ENGINE;
            cmd.symbol = session.symbol;
            //log.debug("{}. {}", i, cmd);

            final CommandResultCode resultCode = IOrderBook.processCommand(orderBook, cmd);
            if (resultCode != CommandResultCode.SUCCESS) {
                throw new IllegalStateException("Unsuccessful result code: " + resultCode + " for " + cmd);
            }

            // process and cleanup matcher events
            cmd.processMatcherEvents(ev -> matcherTradeEventEventHandler(session, ev, cmd));
            cmd.matcherEvent = null;

            if (i >= nextSizeCheck) {

                nextSizeCheck += Math.min(CHECK_ORDERBOOK_STAT_EVERY_NTH_COMMAND, targetOrderBookOrders + 1);

                updateOrderBookSizeStat(session);
            }

            if (i % 10000 == 9999) {
                asyncProgressConsumer.accept(i - lastProgressReported);
                lastProgressReported = i;
            }
        }

        asyncProgressConsumer.accept(totalCommandsNumber - lastProgressReported);

        updateOrderBookSizeStat(session);

        final L2MarketData l2MarketData = orderBook.getL2MarketDataSnapshot(Integer.MAX_VALUE);

        return GenResult.builder()
                .commandsBenchmark(commandsBenchmark)
                .commandsFill(commandsFill)
                .finalOrderbookHash(orderBook.stateHash())
                .finalOrderBookSnapshot(l2MarketData)
                .build();
    }

    private static void updateOrderBookSizeStat(TestOrdersGeneratorSession session) {

        final int ordersNumAsk = session.orderBook.getOrdersNum(OrderAction.ASK);
        final int ordersNumBid = session.orderBook.getOrdersNum(OrderAction.BID);

        // regulating OB size
        session.lastOrderBookOrdersSizeAsk = ordersNumAsk;
        session.lastOrderBookOrdersSizeBid = ordersNumBid;

        if (session.avalancheIOC) {
            session.lastTotalVolumeAsk = session.orderBook.getTotalOrdersVolume(OrderAction.ASK);
            session.lastTotalVolumeBid = session.orderBook.getTotalOrdersVolume(OrderAction.BID);
        }
    }

    private static void matcherTradeEventEventHandler(final TestOrdersGeneratorSession session, final MatcherTradeEvent ev, final OrderCommand orderCommand) {
        int activeOrderId = (int) TestConstants.orderSeqOf(orderCommand.orderIdLo);
        if (ev.eventType == MatcherEventType.TRADE) {
            if (ev.activeOrderCompleted) {
                session.numCompleted++;
            }
            if (ev.matchedOrderCompleted) {
                session.orderUids.remove((int) TestConstants.orderSeqOf(ev.matchedOrderIdLo));
                session.numCompleted++;
            }

            // decrease size (important for reduce operation)
            if (session.orderSizes.addToValue((int) TestConstants.orderSeqOf(ev.matchedOrderIdLo), (int) -ev.size) < 0) {
                throw new IllegalStateException();
            }

            session.lastTradePrice = Math.min(session.maxPrice, Math.max(session.minPrice, ev.price));

            if (ev.price <= session.minPrice) {
                session.priceDirection = 1;
            } else if (ev.price >= session.maxPrice) {
                session.priceDirection = -1;
            }

        } else if (ev.eventType == MatcherEventType.REJECT) {
            session.numRejected++;

            // update order book stat if order get rejected
            // that will trigger generator to issue more limit orders
            updateOrderBookSizeStat(session);

        } else if (ev.eventType == MatcherEventType.REDUCE) {
            session.numReduced++;

        } else {
            return;
        }

        // decrease size (important for reduce operation)
        if (session.orderSizes.addToValue(activeOrderId, (int) -ev.size) < 0) {
            throw new IllegalStateException("Incorrect filled size for order " + activeOrderId);
        }

        if (ev.activeOrderCompleted) {
            session.orderUids.remove(activeOrderId);
        }
    }


    private static OrderCommand generateRandomOrder(TestOrdersGeneratorSession session) {

        final Random rand = session.rand;

        // TODO move to lastOrderBookOrdersSize writer method
        final int lackOfOrdersAsk = session.targetOrderBookOrdersHalf - session.lastOrderBookOrdersSizeAsk;
        final int lackOfOrdersBid = session.targetOrderBookOrdersHalf - session.lastOrderBookOrdersSizeBid;
        if (!session.initialOrdersPlaced && lackOfOrdersAsk <= 0 && lackOfOrdersBid <= 0) {
            session.initialOrdersPlaced = true;

            session.counterPlaceMarket = 0;
            session.counterPlaceLimit = 0;
            session.counterCancel = 0;
            session.counterMove = 0;
            session.counterReduce = 0;
        }

        final OrderAction action = (rand.nextInt(4) + session.priceDirection >= 2)
                ? OrderAction.BID
                : OrderAction.ASK;

        final int lackOfOrders = (action == OrderAction.ASK) ? lackOfOrdersAsk : lackOfOrdersBid;

        final boolean requireFastFill = session.filledAtSeq == null || lackOfOrders > session.lackOrOrdersFastFillThreshold;

        final boolean growOrders = lackOfOrders > 0;

        //log.debug("{} growOrders={} requireFastFill={} lackOfOrders({})={}", session.seq, growOrders, requireFastFill, action, lackOfOrders);

        if (session.filledAtSeq == null && !growOrders) {
            session.filledAtSeq = session.seq;
            //log.debug("Symbol {} filled at {} (targetOb={} trans={})", session.symbol, session.seq, session.targetOrderBookOrdersHalf, session.transactionsNumber);
        }

        final int q = rand.nextInt(growOrders
                ? (requireFastFill ? 2 : 10)
                : 40);

        if (q < 2 || session.orderUids.isEmpty()) {

            if (growOrders) {
                return generateRandomGtcOrder(session);
            } else {
                return generateRandomInstantOrder(session);
            }

        }

        // TODO improve random picking performance (custom hashset implementation?)
//        long t = System.nanoTime();
        int size = Math.min(session.orderUids.size(), 512);

        int randPos = rand.nextInt(size);
        Iterator<Map.Entry<Integer, Integer>> iterator = session.orderUids.entrySet().iterator();

        Map.Entry<Integer, Integer> rec = iterator.next();
        for (int i = 0; i < randPos; i++) {
            rec = iterator.next();
        }
//        session.hdrRecorder.recordValue(Math.min(System.nanoTime() - t, Integer.MAX_VALUE));
        int orderId = rec.getKey();

        int uid = rec.getValue();
        if (uid == 0) {
            throw new IllegalStateException();
        }

        if (q == 2) {
            session.orderUids.remove(orderId);
            session.counterCancel++;
            return OrderCommand.cancel(TestConstants.orderIdOf(orderId), TestConstants.uidOf(uid));

        } else if (q == 3) {
            session.counterReduce++;

            int prevSize = session.orderSizes.get(orderId);
            int reduceBy = session.rand.nextInt(prevSize) + 1;
            return OrderCommand.reduce(TestConstants.orderIdOf(orderId), TestConstants.uidOf(uid), reduceBy);

        } else {
            int prevPrice = session.orderPrices.get(orderId);
            if (prevPrice == 0) {
                throw new IllegalStateException();
            }

            double priceMove = (session.lastTradePrice - prevPrice) * CENTRAL_MOVE_ALPHA;
            int priceMoveRounded;
            if (prevPrice > session.lastTradePrice) {
                priceMoveRounded = (int) Math.floor(priceMove);
            } else if (prevPrice < session.lastTradePrice) {
                priceMoveRounded = (int) Math.ceil(priceMove);
            } else {
                priceMoveRounded = rand.nextInt(2) * 2 - 1;
            }

            final int newPrice = Math.min(prevPrice + priceMoveRounded, (int) session.maxPrice);
            // todo add min limit

            // log.debug("session.seq={} orderId={} size={} p={}", session.seq, orderId, session.actualOrders.size(), priceMoveRounded);

            session.counterMove++;

            session.orderPrices.put(orderId, newPrice);

            return OrderCommand.update(TestConstants.orderIdOf(orderId), TestConstants.uidOf(uid), newPrice);
        }
    }

    private static OrderCommand generateRandomGtcOrder(TestOrdersGeneratorSession session) {

        final Random rand = session.rand;

        final OrderAction action = (rand.nextInt(4) + session.priceDirection >= 2) ? OrderAction.BID : OrderAction.ASK;
        final int uid = session.uidMapper.apply(rand.nextInt(session.numUsers));
        final int newOrderId = session.seq;

        final int dev = 1 + (int) (Math.pow(rand.nextDouble(), 2) * session.priceDeviation);

        long p = 0;
        final int x = 4;
        for (int i = 0; i < x; i++) {
            p += rand.nextInt(dev);
        }
        p = p / x * 2 - dev;
        if (p > 0 ^ action == OrderAction.ASK) {
            p = -p;
        }

        //log.debug("p={} action={}", p, action);
        final int price = (int) session.lastTradePrice + (int) p;

        int size = 1 + rand.nextInt(6) * rand.nextInt(6) * rand.nextInt(6);


        session.orderPrices.put(newOrderId, price);
        session.orderSizes.put(newOrderId, size);
        session.orderUids.put(newOrderId, uid);
        session.counterPlaceLimit++;
        session.seq++;

        return OrderCommand.builder()
                .command(OrderCommandType.PLACE_ORDER)
                .uid(TestConstants.uidOf(uid))
                .orderId(TestConstants.orderIdOf(newOrderId))
                .action(action)
                .orderType(OrderType.GTC)
                .size(size)
                .price(price)
                .reserveBidPrice(action == OrderAction.BID ? session.maxPrice : 0)// set limit price
                .build();
    }

    private static OrderCommand generateRandomInstantOrder(TestOrdersGeneratorSession session) {

        final Random rand = session.rand;

        final OrderAction action = (rand.nextInt(4) + session.priceDirection >= 2) ? OrderAction.BID : OrderAction.ASK;

        final int uid = session.uidMapper.apply(rand.nextInt(session.numUsers));

        final int newOrderId = session.seq;

        final long priceLimit = action == OrderAction.BID ? session.maxPrice : session.minPrice;

        final long size;
        final OrderType orderType;
        final long priceOrBudget;
        final long reserveBidPrice;

        if (session.avalancheIOC) {

            // just match with available liquidity

            orderType = OrderType.IOC;
            priceOrBudget = priceLimit;
            reserveBidPrice = action == OrderAction.BID ? session.maxPrice : 0; // set limit price
            final long availableVolume = action == OrderAction.ASK ? session.lastTotalVolumeAsk : session.lastTotalVolumeBid;

            long bigRand = rand.nextLong();
            bigRand = bigRand < 0 ? -1 - bigRand : bigRand;
            size = 1 + bigRand % (availableVolume + 1);

            if (action == OrderAction.ASK) {
                session.lastTotalVolumeAsk = Math.max(session.lastTotalVolumeAsk - size, 0);
            } else {
                session.lastTotalVolumeBid = Math.max(session.lastTotalVolumeAsk - size, 0);
            }
//                    log.debug("huge size={} at {}", placeCmd.size, session.seq);

        } else if (rand.nextInt(32) == 0) {
            // IOC:FOKB = 31:1
            orderType = OrderType.FOK_BUDGET;
            size = 1 + rand.nextInt(8) * rand.nextInt(8) * rand.nextInt(8);

            // set budget-expectation
            priceOrBudget = size * priceLimit;
            reserveBidPrice = priceOrBudget;
        } else {
            orderType = OrderType.IOC;
            priceOrBudget = priceLimit;
            reserveBidPrice = action == OrderAction.BID ? session.maxPrice : 0; // set limit price
            size = 1 + rand.nextInt(6) * rand.nextInt(6) * rand.nextInt(6);
        }


        session.orderSizes.put(newOrderId, (int) size);
        session.counterPlaceMarket++;
        session.seq++;


        return OrderCommand.builder()
                .command(OrderCommandType.PLACE_ORDER)
                .orderType(orderType)
                .uid(TestConstants.uidOf(uid))
                .orderId(TestConstants.orderIdOf(newOrderId))
                .action(action)
                .size(size)
                .price(priceOrBudget)
                .reserveBidPrice(reserveBidPrice)
                .build();
    }

    public static List<ApiCommand> convertToApiCommand(TestOrdersGenerator.GenResult genResult) {
        final List<OrderCommand> commands = new ArrayList<>(genResult.commandsFill);
        commands.addAll(genResult.commandsBenchmark);
        return convertToApiCommand(commands, 0, commands.size());
    }

    public static List<ApiCommand> convertToApiCommand(List<OrderCommand> commands) {
        return convertToApiCommand(commands, 0, commands.size());
    }

    public static List<ApiCommand> convertToApiCommand(List<OrderCommand> commands, int from, int to) {
        try (ExecutionTime ignore = new ExecutionTime(t -> log.debug("Converted {} commands to API commands in: {}", to - from, t))) {
            ArrayList<ApiCommand> apiCommands = new ArrayList<>(to - from);
            for (int i = from; i < to; i++) {
                final OrderCommand cmd = commands.get(i);
                switch (cmd.command) {
                    case PLACE_ORDER:
                        apiCommands.add(ApiPlaceOrder.builder().symbol(cmd.symbol).uid(cmd.getUid()).orderId(cmd.getOrderId()).price(cmd.price)
                                .size(cmd.size).action(cmd.action).orderType(cmd.orderType).reservePrice(cmd.reserveBidPrice).build());
                        break;

                    case MOVE_ORDER:
                        apiCommands.add(new ApiMoveOrder(cmd.getOrderId(), cmd.price, cmd.getUid(), cmd.symbol));
                        break;

                    case CANCEL_ORDER:
                        apiCommands.add(new ApiCancelOrder(cmd.getOrderId(), cmd.getUid(), cmd.symbol));
                        break;

                    case REDUCE_ORDER:
                        apiCommands.add(new ApiReduceOrder(cmd.getOrderId(), cmd.getUid(), cmd.symbol, cmd.size));
                        break;

                    default:
                        throw new IllegalStateException("unsupported type: " + cmd.command);
                }
            }

            return apiCommands;
        }
    }

    private static void printApiStatistics(final List<ApiCommand> allCommands) {
        int counterPlaceIOC = 0;
        int counterPlaceGTC = 0;
        int counterPlaceFOKB = 0;
        int counterCancel = 0;
        int counterMove = 0;
        int counterReduce = 0;
        final IntIntHashMap symbolCounters = new IntIntHashMap();

        for (final ApiCommand cmd : allCommands) {
            if (cmd instanceof ApiMoveOrder move) {
                counterMove++;
                symbolCounters.addToValue(move.symbol, 1);
            } else if (cmd instanceof ApiCancelOrder cancel) {
                counterCancel++;
                symbolCounters.addToValue(cancel.symbol, 1);
            } else if (cmd instanceof ApiReduceOrder reduce) {
                counterReduce++;
                symbolCounters.addToValue(reduce.symbol, 1);
            } else if (cmd instanceof ApiPlaceOrder place) {
                if (place.orderType == OrderType.IOC) {
                    counterPlaceIOC++;
                } else if (place.orderType == OrderType.GTC) {
                    counterPlaceGTC++;
                } else if (place.orderType == OrderType.FOK_BUDGET) {
                    counterPlaceFOKB++;
                }
                symbolCounters.addToValue(place.symbol, 1);
            }
        }

        final int commandsListSize = allCommands.size();
        final IntSummaryStatistics symbolStat = symbolCounters.summaryStatistics();

        final String commandsGtc = String.format("%.2f%%", (float) counterPlaceGTC / (float) commandsListSize * 100.0f);
        final String commandsIoc = String.format("%.2f%%", (float) counterPlaceIOC / (float) commandsListSize * 100.0f);
        final String commandsFokb = String.format("%.2f%%", (float) counterPlaceFOKB / (float) commandsListSize * 100.0f);
        final String commandsCancel = String.format("%.2f%%", (float) counterCancel / (float) commandsListSize * 100.0f);
        final String commandsMove = String.format("%.2f%%", (float) counterMove / (float) commandsListSize * 100.0f);
        final String commandsReduce = String.format("%.2f%%", (float) counterReduce / (float) commandsListSize * 100.0f);
        log.info("GTC:{} IOC:{} FOKB:{} cancel:{} move:{} reduce:{}", commandsGtc, commandsIoc, commandsFokb, commandsCancel, commandsMove, commandsReduce);

        final String cpsMax = String.format("%d (%.2f%%)", symbolStat.getMax(), symbolStat.getMax() * 100.0f / commandsListSize);
        final String cpsAvg = String.format("%d (%.2f%%)", (int) symbolStat.getAverage(), symbolStat.getAverage() * 100.0f / commandsListSize);
        final String cpsMin = String.format("%d (%.2f%%)", symbolStat.getMin(), symbolStat.getMin() * 100.0f / commandsListSize);
        log.info("commands per symbol: max:{}; avg:{}; min:{}", cpsMax, cpsAvg, cpsMin);
    }

    private static void printStatistics(final List<OrderCommand> allCommands) {
        int counterPlaceIOC = 0;
        int counterPlaceGTC = 0;
        int counterPlaceFOKB = 0;
        int counterCancel = 0;
        int counterMove = 0;
        int counterReduce = 0;
        final IntIntHashMap symbolCounters = new IntIntHashMap();

        for (OrderCommand cmd : allCommands) {
            switch (cmd.command) {
                case MOVE_ORDER:
                    counterMove++;
                    break;

                case CANCEL_ORDER:
                    counterCancel++;
                    break;

                case REDUCE_ORDER:
                    counterReduce++;
                    break;

                case PLACE_ORDER:
                    if (cmd.orderType == OrderType.IOC) {
                        counterPlaceIOC++;
                    } else if (cmd.orderType == OrderType.GTC) {
                        counterPlaceGTC++;
                    } else if (cmd.orderType == OrderType.FOK_BUDGET) {
                        counterPlaceFOKB++;
                    }
                    break;
            }
            symbolCounters.addToValue(cmd.symbol, 1);
        }

        final int commandsListSize = allCommands.size();
        final IntSummaryStatistics symbolStat = symbolCounters.summaryStatistics();

        final String commandsGtc = String.format("%.2f%%", (float) counterPlaceGTC / (float) commandsListSize * 100.0f);
        final String commandsIoc = String.format("%.2f%%", (float) counterPlaceIOC / (float) commandsListSize * 100.0f);
        final String commandsFokb = String.format("%.2f%%", (float) counterPlaceFOKB / (float) commandsListSize * 100.0f);
        final String commandsCancel = String.format("%.2f%%", (float) counterCancel / (float) commandsListSize * 100.0f);
        final String commandsMove = String.format("%.2f%%", (float) counterMove / (float) commandsListSize * 100.0f);
        final String commandsReduce = String.format("%.2f%%", (float) counterReduce / (float) commandsListSize * 100.0f);
        log.info("GTC:{} IOC:{} FOKB:{} cancel:{} move:{} reduce:{}", commandsGtc, commandsIoc, commandsFokb, commandsCancel, commandsMove, commandsReduce);

        final String cpsMax = String.format("%d (%.2f%%)", symbolStat.getMax(), symbolStat.getMax() * 100.0f / commandsListSize);
        final String cpsAvg = String.format("%d (%.2f%%)", (int) symbolStat.getAverage(), symbolStat.getAverage() * 100.0f / commandsListSize);
        final String cpsMin = String.format("%d (%.2f%%)", symbolStat.getMin(), symbolStat.getMin() * 100.0f / commandsListSize);
        log.info("commands per symbol: max:{}; avg:{}; min:{}", cpsMax, cpsAvg, cpsMin);
    }

    public static class GenResult {
        final private L2MarketData finalOrderBookSnapshot;
        final private int finalOrderbookHash;
        final private List<OrderCommand> commandsFill;
        final private List<OrderCommand> commandsBenchmark;

        public Iterable<OrderCommand> getCommands() {
            return Iterables.concat(commandsFill, commandsBenchmark);
        }

        public int size() {
            return commandsFill.size() + commandsBenchmark.size();
        }

        GenResult(
                L2MarketData finalOrderBookSnapshot,
                int finalOrderbookHash,
                List<OrderCommand> commandsFill,
                List<OrderCommand> commandsBenchmark) {
            this.finalOrderBookSnapshot = finalOrderBookSnapshot;
            this.finalOrderbookHash = finalOrderbookHash;
            this.commandsFill = commandsFill;
            this.commandsBenchmark = commandsBenchmark;
        }

        public static TestOrdersGenerator.GenResult.GenResultBuilder builder() {
            return new TestOrdersGenerator.GenResult.GenResultBuilder();
        }

        public L2MarketData getFinalOrderBookSnapshot() {
            return this.finalOrderBookSnapshot;
        }

        public int getFinalOrderbookHash() {
            return this.finalOrderbookHash;
        }

        public List<OrderCommand> getCommandsFill() {
            return this.commandsFill;
        }

        public List<OrderCommand> getCommandsBenchmark() {
            return this.commandsBenchmark;
        }

        public static class GenResultBuilder {
            private L2MarketData finalOrderBookSnapshot;
            private int finalOrderbookHash;
            private List<OrderCommand> commandsFill;
            private List<OrderCommand> commandsBenchmark;

            GenResultBuilder() {
            }

            public TestOrdersGenerator.GenResult.GenResultBuilder finalOrderBookSnapshot(L2MarketData finalOrderBookSnapshot) {
                this.finalOrderBookSnapshot = finalOrderBookSnapshot;
                return this;
            }

            public TestOrdersGenerator.GenResult.GenResultBuilder finalOrderbookHash(int finalOrderbookHash) {
                this.finalOrderbookHash = finalOrderbookHash;
                return this;
            }

            public TestOrdersGenerator.GenResult.GenResultBuilder commandsFill(List<OrderCommand> commandsFill) {
                this.commandsFill = commandsFill;
                return this;
            }

            public TestOrdersGenerator.GenResult.GenResultBuilder commandsBenchmark(List<OrderCommand> commandsBenchmark) {
                this.commandsBenchmark = commandsBenchmark;
                return this;
            }

            public TestOrdersGenerator.GenResult build() {
                return new TestOrdersGenerator.GenResult(this.finalOrderBookSnapshot, this.finalOrderbookHash, this.commandsFill, this.commandsBenchmark);
            }

            @Override
            public String toString() {
                return "TestOrdersGenerator.GenResult.GenResultBuilder(finalOrderBookSnapshot=" + this.finalOrderBookSnapshot
                        + ", finalOrderbookHash=" + this.finalOrderbookHash
                        + ", commandsFill=" + this.commandsFill
                        + ", commandsBenchmark=" + this.commandsBenchmark + ")";
            }
        }
    }

    public static class MultiSymbolGenResult {
        final Map<Integer, TestOrdersGenerator.GenResult> genResults;
        final CompletableFuture<List<ApiCommand>> apiCommandsFill;
        final CompletableFuture<List<ApiCommand>> apiCommandsBenchmark;
        final int benchmarkCommandsSize;

        MultiSymbolGenResult(
                Map<Integer, TestOrdersGenerator.GenResult> genResults,
                CompletableFuture<List<ApiCommand>> apiCommandsFill,
                CompletableFuture<List<ApiCommand>> apiCommandsBenchmark,
                int benchmarkCommandsSize) {
            this.genResults = genResults;
            this.apiCommandsFill = apiCommandsFill;
            this.apiCommandsBenchmark = apiCommandsBenchmark;
            this.benchmarkCommandsSize = benchmarkCommandsSize;
        }

        public static TestOrdersGenerator.MultiSymbolGenResult.MultiSymbolGenResultBuilder builder() {
            return new TestOrdersGenerator.MultiSymbolGenResult.MultiSymbolGenResultBuilder();
        }

        public Map<Integer, TestOrdersGenerator.GenResult> getGenResults() {
            return this.genResults;
        }

        public CompletableFuture<List<ApiCommand>> getApiCommandsFill() {
            return this.apiCommandsFill;
        }

        public CompletableFuture<List<ApiCommand>> getApiCommandsBenchmark() {
            return this.apiCommandsBenchmark;
        }

        public int getBenchmarkCommandsSize() {
            return this.benchmarkCommandsSize;
        }

        public static class MultiSymbolGenResultBuilder {
            private Map<Integer, TestOrdersGenerator.GenResult> genResults;
            private CompletableFuture<List<ApiCommand>> apiCommandsFill;
            private CompletableFuture<List<ApiCommand>> apiCommandsBenchmark;
            private int benchmarkCommandsSize;

            MultiSymbolGenResultBuilder() {
            }

            public TestOrdersGenerator.MultiSymbolGenResult.MultiSymbolGenResultBuilder genResults(Map<Integer, TestOrdersGenerator.GenResult> genResults) {
                this.genResults = genResults;
                return this;
            }

            public TestOrdersGenerator.MultiSymbolGenResult.MultiSymbolGenResultBuilder apiCommandsFill(CompletableFuture<List<ApiCommand>> apiCommandsFill) {
                this.apiCommandsFill = apiCommandsFill;
                return this;
            }

            public TestOrdersGenerator.MultiSymbolGenResult.MultiSymbolGenResultBuilder apiCommandsBenchmark(CompletableFuture<List<ApiCommand>> apiCommandsBenchmark) {
                this.apiCommandsBenchmark = apiCommandsBenchmark;
                return this;
            }

            public TestOrdersGenerator.MultiSymbolGenResult.MultiSymbolGenResultBuilder benchmarkCommandsSize(int benchmarkCommandsSize) {
                this.benchmarkCommandsSize = benchmarkCommandsSize;
                return this;
            }

            public TestOrdersGenerator.MultiSymbolGenResult build() {
                return new TestOrdersGenerator.MultiSymbolGenResult(this.genResults, this.apiCommandsFill, this.apiCommandsBenchmark, this.benchmarkCommandsSize);
            }

            @Override
            public String toString() {
                return "TestOrdersGenerator.MultiSymbolGenResult.MultiSymbolGenResultBuilder(genResults=" + this.genResults
                        + ", apiCommandsFill=" + this.apiCommandsFill
                        + ", apiCommandsBenchmark=" + this.apiCommandsBenchmark
                        + ", benchmarkCommandsSize=" + this.benchmarkCommandsSize + ")";
            }
        }
    }
}
