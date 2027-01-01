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

import com.google.common.base.Supplier;
import com.google.common.base.Suppliers;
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
import java.util.function.BiFunction;
import java.util.function.LongConsumer;
import java.util.function.UnaryOperator;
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

            final double[] distribution = config.uniformSymbols
                    ? createUniformDistribution(coreSymbolSpecifications.size())
                    : createWeightedDistribution(coreSymbolSpecifications.size(), seed);
            int quotaLeft = totalTransactionsNumber;
            final Map<Integer, CompletableFuture<SymbolApiGenResult>> futures = new HashMap<>();

            final LongConsumer sharedProgressLogger = createAsyncProgressLogger(totalTransactionsNumber + targetOrderBookOrdersTotal);

            for (int i = coreSymbolSpecifications.size() - 1; i >= 0; i--) {
                final CoreSymbolSpecification spec = coreSymbolSpecifications.get(i);
                final int orderBookSizeTarget = (int) (targetOrderBookOrdersTotal * distribution[i] + 0.5);
                final int commandsNum = config.uniformSymbols
                        // exact split: the first (total % symbols) symbols get one more, so quotas differ by at most one
                        ? totalTransactionsNumber / coreSymbolSpecifications.size()
                        + (i < totalTransactionsNumber % coreSymbolSpecifications.size() ? 1 : 0)
                        : (i != 0) ? (int) (totalTransactionsNumber * distribution[i] + 0.5) : Math.max(quotaLeft, 1);
                quotaLeft -= commandsNum;
//                log.debug("{}. Generating symbol {} : commands={} orderBookSizeTarget={} (quotaLeft={})", i, spec.symbolId, commandsNum, orderBookSizeTarget, quotaLeft);
                futures.put(spec.symbolId, CompletableFuture.supplyAsync(() -> {
                    final int[] uidsAvailableForSymbol = compactUsersAccounts != null
                            ? compactUsersAccounts.createUserListForSymbol(spec, commandsNum)
                            : UserCurrencyAccountsGenerator.createUserListForSymbol(usersAccounts, spec, commandsNum);
                    return generateApiCommands(commandsNum, orderBookSizeTarget, uidsAvailableForSymbol,
                            spec.symbolId, config.avalancheIOC, sharedProgressLogger, seed);
                }));
            }

            futures.forEach((symbol, future) -> {
                try {
                    final SymbolApiGenResult symRes = future.get();
                    genResults.put(symbol, symRes.result);
                    fillLists.add(symRes.commands.fill);
                    benchmarkLists.add(symRes.commands.benchmark);
                } catch (InterruptedException | ExecutionException ex) {
                    throw new IllegalStateException("Exception while generating commands for symbol " + symbol, ex);
                }
            });
        }

        final List<ApiCommand> apiCommandsFill = mergeApiCommands(fillLists, config.seed);
        final List<ApiCommand> apiCommandsBenchmark = mergeApiCommands(benchmarkLists, config.seed);
        if (log.isInfoEnabled() && !apiCommandsBenchmark.isEmpty()) {
            printApiStatistics(apiCommandsBenchmark);
        }

        return MultiSymbolGenResult.builder()
                .genResults(genResults)
                .apiCommandsFill(CompletableFuture.completedFuture(apiCommandsFill))
                .apiCommandsBenchmark(CompletableFuture.completedFuture(apiCommandsBenchmark))
                .benchmarkCommandsSize(apiCommandsBenchmark.size())
                .build();
    }

    private record CommandLists<T>(List<T> fill, List<T> benchmark) {
        CommandLists(int fillCount, int benchmarkCount) {
            this(new ArrayList<>(fillCount), new ArrayList<>(benchmarkCount));
        }
    }

    private record SymbolApiGenResult(GenResult result, CommandLists<ApiCommand> commands) {
    }

    private static List<ApiCommand> mergeApiCommands(final List<List<ApiCommand>> lists, final long seed) {
        return lists.size() == 1 ? lists.getFirst() : RandomCollectionsMerger.mergeCollections(lists, seed);
    }

    public static double[] createUniformDistribution(int size) {
        final double[] uniform = new double[size];
        Arrays.fill(uniform, 1.0 / size);
        return uniform;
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

    private static SymbolApiGenResult generateApiCommands(
            final int benchmarkCount, final int fillCount, final int[] uids, final int symbol,
            final boolean avalancheIOC, final LongConsumer progress, final int seed) {

        final Supplier<TestOrdersGeneratorSession> newSession = () -> {
            final UUID[] cachedUsers = new UUID[uids.length];
            return new TestOrdersGeneratorSession(
                    new OrderBookNaiveImpl(SYMBOLSPEC_EUR_USD, LoggingConfiguration.DEFAULT),
                    benchmarkCount, fillCount / 2, avalancheIOC, uids.length, index -> {
                        if (cachedUsers[index] == null) {
                            cachedUsers[index] = TestConstants.uidOf(uids[index]);
                        }
                        return cachedUsers[index];
                    }, symbol, false, seed);
        };

        final TestOrdersGeneratorSession session = newSession.get();
        final CommandLists<ApiCommand> commands = generate(session, fillCount, progress, (api, _) -> api);
        // Benchmarks only need the snapshot and API stream. Recreate the mutable per-symbol commands
        // from the same seed on first use, without retaining a second copy of every command.
        final GenResult result = new GenResult(session.orderBook, fillCount + benchmarkCount, () ->
                generate(newSession.get(), fillCount, _ -> {}, (_, cmd) -> cmd.copy()));
        return new SymbolApiGenResult(result, commands);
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

        final TestOrdersGeneratorSession session = new TestOrdersGeneratorSession(
                new OrderBookNaiveImpl(SYMBOLSPEC_EUR_USD, LoggingConfiguration.DEFAULT),
                benchmarkTransactionsNumber, targetOrderBookOrders / 2, avalancheIOC, numUsers,
                i -> TestConstants.uidOf(uidMapper.apply(i)), symbol, enableSlidingPrice, seed);
        final CommandLists<OrderCommand> commands = generate(session, targetOrderBookOrders, asyncProgressConsumer,
                (_, cmd) -> cmd.copy());
        return new GenResult(session.orderBook, targetOrderBookOrders + benchmarkTransactionsNumber, () -> commands);
    }

    // Both consumers use the same random decisions and reference book. Only the legacy format needs
    // a distinct OrderCommand per entry, including the settlement fields populated during matching.
    private static <T> CommandLists<T> generate(final TestOrdersGeneratorSession session, final int fillCount,
                                                 final LongConsumer progress, final BiFunction<ApiCommand, OrderCommand, T> output) {
        final CommandLists<T> commands = new CommandLists<>(fillCount, session.transactionsNumber);
        final int checkInterval = Math.min(CHECK_ORDERBOOK_STAT_EVERY_NTH_COMMAND, fillCount + 1);
        final int total = fillCount + session.transactionsNumber;
        final OrderCommand cmd = new OrderCommand();
        for (int i = 0; i < total; i++) {
            cmd.resetForReuse();
            cmd.symbol = session.symbol;
            final boolean prefill = i < fillCount;
            final ApiCommand api = prefill ? generateRandomGtcApiOrder(session, cmd) : generateRandomApiOrder(session, cmd);
            cmd.resultCode = CommandResultCode.VALID_FOR_MATCHING_ENGINE;
            final CommandResultCode result = IOrderBook.processCommand(session.orderBook, cmd);
            if (result != CommandResultCode.SUCCESS) {
                throw new IllegalStateException("Unsuccessful result code: " + result + " for " + cmd);
            }
            for (MatcherTradeEvent event = cmd.matcherEvent; event != null; event = event.nextEvent) {
                matcherTradeEventEventHandler(session, event, cmd);
            }
            cmd.matcherEvent = null;
            cmd.marketData = null;
            (prefill ? commands.fill : commands.benchmark).add(output.apply(api, cmd));
            if (i > 0 && i % checkInterval == 0) {
                updateOrderBookSizeStat(session);
            }
            if (i % 10_000 == 9_999) {
                progress.accept(10_000);
            }
        }
        progress.accept(total % 10_000);
        return commands;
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
        cmd.setOrderId(orderUuid);
        cmd.setUid(userUuid);
        cmd.price = price;
        cmd.reserveBidPrice = reserveBidPrice;
        cmd.size = size;
    }

    private static ApiCommand generateRandomApiOrder(final TestOrdersGeneratorSession session, final OrderCommand scratchCmd) {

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

        if (q < 2 || session.activeOrders.isEmpty()) {
            if (growOrders) {
                return generateRandomGtcApiOrder(session, scratchCmd);
            } else {
                return generateRandomInstantApiOrder(session, scratchCmd);
            }
        }

        int size = Math.min(session.activeOrders.size(), 512);

        int randPos = rand.nextInt(size);
        final Iterator<Map.Entry<Integer, ApiPlaceOrder>> iterator = session.activeOrders.entrySet().iterator();
        for (int i = 0; i < randPos; i++) {
            iterator.next();
        }
        final Map.Entry<Integer, ApiPlaceOrder> rec = iterator.next();
        final int orderId = rec.getKey();
        final UUID orderUuid = rec.getValue().orderId;
        final UUID userUuid = rec.getValue().uid;
        scratchCmd.setOrderId(orderUuid);
        scratchCmd.setUid(userUuid);

        if (q == 2) {
            session.activeOrders.remove(orderId);
            session.counterCancel++;
            scratchCmd.command = OrderCommandType.CANCEL_ORDER;
            return new ApiCancelOrder(orderUuid, userUuid, session.symbol);

        } else if (q == 3) {
            session.counterReduce++;

            int prevSize = session.orderSizes.get(orderId);
            int reduceBy = session.rand.nextInt(prevSize) + 1;
            scratchCmd.command = OrderCommandType.REDUCE_ORDER;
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
            return new ApiMoveOrder(orderUuid, newPrice, userUuid, session.symbol);
        }
    }

    private static ApiCommand generateRandomGtcApiOrder(final TestOrdersGeneratorSession session, final OrderCommand scratchCmd) {

        final Random rand = session.rand;

        final OrderAction action = (rand.nextInt(4) + session.priceDirection >= 2) ? OrderAction.BID : OrderAction.ASK;
        final UUID userUuid = session.uidMapper.apply(rand.nextInt(session.numUsers));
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
        session.counterPlaceLimit++;
        session.seq++;

        final UUID orderUuid = TestConstants.orderIdOf(newOrderId);
        final long reserveBidPrice = action == OrderAction.BID ? session.maxPrice : 0L;

        resetScratchForPlace(scratchCmd, OrderType.GTC, action, orderUuid, userUuid, price, reserveBidPrice, size);
        final ApiPlaceOrder order = new ApiPlaceOrder(price, size, orderUuid, action, OrderType.GTC,
                userUuid, session.symbol, 0, reserveBidPrice, -1L, -1L);
        session.activeOrders.put(newOrderId, order);
        return order;
    }

    private static ApiCommand generateRandomInstantApiOrder(final TestOrdersGeneratorSession session, final OrderCommand scratchCmd) {

        final Random rand = session.rand;

        final OrderAction action = (rand.nextInt(4) + session.priceDirection >= 2) ? OrderAction.BID : OrderAction.ASK;
        final UUID userUuid = session.uidMapper.apply(rand.nextInt(session.numUsers));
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

        resetScratchForPlace(scratchCmd, orderType, action, orderUuid, userUuid, priceOrBudget, reserveBidPrice, size);
        return new ApiPlaceOrder(priceOrBudget, size, orderUuid, action, orderType, userUuid, session.symbol, 0, reserveBidPrice, -1L, -1L);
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
            final int matchedOrderId = (int) TestConstants.orderSeqOf(ev.matchedOrderIdLo);
            if (ev.matchedOrderCompleted) {
                session.activeOrders.remove(matchedOrderId);
                session.numCompleted++;
            }
            session.reduceSize(matchedOrderId, ev.size);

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

        session.reduceSize(activeOrderId, ev.size);

        if (ev.activeOrderCompleted) {
            session.activeOrders.remove(activeOrderId);
        }
    }


    public static List<ApiCommand> convertToApiCommand(TestOrdersGenerator.GenResult genResult) {
        final List<OrderCommand> commands = new ArrayList<>(genResult.getCommandsFill());
        commands.addAll(genResult.getCommandsBenchmark());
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

    public static class GenResult {
        private final L2MarketData finalOrderBookSnapshot;
        private final int finalOrderbookHash;
        private final int size;
        private final Supplier<CommandLists<OrderCommand>> commands;

        public Iterable<OrderCommand> getCommands() {
            return Iterables.concat(getCommandsFill(), getCommandsBenchmark());
        }

        public int size() {
            return size;
        }

        private GenResult(IOrderBook book, int size, Supplier<CommandLists<OrderCommand>> commands) {
            this.finalOrderBookSnapshot = book.getL2MarketDataSnapshot(Integer.MAX_VALUE);
            this.finalOrderbookHash = book.stateHash();
            this.size = size;
            this.commands = Suppliers.memoize(commands);
        }

        GenResult(
                L2MarketData finalOrderBookSnapshot,
                int finalOrderbookHash,
                List<OrderCommand> commandsFill,
                List<OrderCommand> commandsBenchmark) {
            this.finalOrderBookSnapshot = finalOrderBookSnapshot;
            this.finalOrderbookHash = finalOrderbookHash;
            this.size = commandsFill.size() + commandsBenchmark.size();
            final var lists = new CommandLists<>(commandsFill, commandsBenchmark);
            this.commands = () -> lists;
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
            return commands.get().fill;
        }

        public List<OrderCommand> getCommandsBenchmark() {
            return commands.get().benchmark;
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
