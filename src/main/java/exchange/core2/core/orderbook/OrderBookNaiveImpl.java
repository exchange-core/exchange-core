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
package exchange.core2.core.orderbook;

import exchange.core2.collections.hashtable.UuidObjectHashtable;
import exchange.core2.collections.objpool.ObjectsPool;
import exchange.core2.core.common.*;
import exchange.core2.core.common.cmd.CommandResultCode;
import exchange.core2.core.common.cmd.OrderCommand;
import exchange.core2.core.common.config.LoggingConfiguration;
import exchange.core2.core.common.config.OrdersProcessingConfiguration;
import exchange.core2.core.utils.SerializationUtils;
import net.openhft.chronicle.bytes.BytesIn;
import net.openhft.chronicle.bytes.BytesOut;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.*;
import java.util.function.Consumer;
import java.util.stream.Stream;

public final class OrderBookNaiveImpl implements IOrderBook {

    private static final Logger log = LoggerFactory.getLogger(OrderBookNaiveImpl.class);

    private final NavigableMap<Long, OrdersBucketNaive> askBuckets;
    private final NavigableMap<Long, OrdersBucketNaive> bidBuckets;

    private final CoreSymbolSpecification symbolSpec;

    private long lastL2UpdateSeq = -1L;

    private final UuidObjectHashtable<Order> idMap = new UuidObjectHashtable<>();

    private final OrderBookEventsHelper eventsHelper;

    private final boolean logDebug;

    private final OrdersProcessingConfiguration.SelfTradeProtectionMode cfgSelfTradeProtectionMode;

    public OrderBookNaiveImpl(final CoreSymbolSpecification symbolSpec,
                              final ObjectsPool pool,
                              final OrderBookEventsHelper eventsHelper,
                              final LoggingConfiguration loggingCfg) {
        this(symbolSpec, pool, eventsHelper, loggingCfg, OrdersProcessingConfiguration.DEFAULT);
    }

    public OrderBookNaiveImpl(final CoreSymbolSpecification symbolSpec,
                              final ObjectsPool pool,
                              final OrderBookEventsHelper eventsHelper,
                              final LoggingConfiguration loggingCfg,
                              final OrdersProcessingConfiguration ordersProcCfg) {

        this.symbolSpec = symbolSpec;
        this.askBuckets = new TreeMap<>();
        this.bidBuckets = new TreeMap<>(Collections.reverseOrder());
        this.eventsHelper = eventsHelper;
        this.logDebug = loggingCfg.getLoggingLevels().contains(LoggingConfiguration.LoggingLevel.LOGGING_MATCHING_DEBUG);
        this.cfgSelfTradeProtectionMode = (ordersProcCfg != null && ordersProcCfg.getSelfTradeProtectionMode() != null)
                ? ordersProcCfg.getSelfTradeProtectionMode()
                : OrdersProcessingConfiguration.SelfTradeProtectionMode.IGNORE;
    }

    public OrderBookNaiveImpl(final CoreSymbolSpecification symbolSpec,
                              final LoggingConfiguration loggingCfg) {
        this(symbolSpec, loggingCfg, OrdersProcessingConfiguration.DEFAULT);
    }

    public OrderBookNaiveImpl(final CoreSymbolSpecification symbolSpec,
                              final LoggingConfiguration loggingCfg,
                              final OrdersProcessingConfiguration ordersProcCfg) {

        this.symbolSpec = symbolSpec;
        this.askBuckets = new TreeMap<>();
        this.bidBuckets = new TreeMap<>(Collections.reverseOrder());
        this.eventsHelper = OrderBookEventsHelper.NON_POOLED_EVENTS_HELPER;
        this.logDebug = loggingCfg.getLoggingLevels().contains(LoggingConfiguration.LoggingLevel.LOGGING_MATCHING_DEBUG);
        this.cfgSelfTradeProtectionMode = (ordersProcCfg != null && ordersProcCfg.getSelfTradeProtectionMode() != null)
                ? ordersProcCfg.getSelfTradeProtectionMode()
                : OrdersProcessingConfiguration.SelfTradeProtectionMode.IGNORE;
    }

    public OrderBookNaiveImpl(final BytesIn bytes, final LoggingConfiguration loggingCfg) {
        this(bytes, loggingCfg, OrdersProcessingConfiguration.DEFAULT);
    }

    public OrderBookNaiveImpl(final BytesIn bytes, final LoggingConfiguration loggingCfg, final OrdersProcessingConfiguration ordersProcCfg) {
        this.symbolSpec = new CoreSymbolSpecification(bytes);
        this.askBuckets = SerializationUtils.readLongMap(bytes, TreeMap::new, OrdersBucketNaive::new);
        this.bidBuckets = SerializationUtils.readLongMap(bytes, () -> new TreeMap<>(Collections.reverseOrder()), OrdersBucketNaive::new);

        this.eventsHelper = OrderBookEventsHelper.NON_POOLED_EVENTS_HELPER;
        // reconstruct ordersId-> Order cache
        // TODO check resulting performance
        askBuckets.values().forEach(bucket -> bucket.forEachOrder(order -> idMap.put(order.orderIdHi, order.orderIdLo, order)));
        bidBuckets.values().forEach(bucket -> bucket.forEachOrder(order -> idMap.put(order.orderIdHi, order.orderIdLo, order)));

        this.logDebug = loggingCfg.getLoggingLevels().contains(LoggingConfiguration.LoggingLevel.LOGGING_MATCHING_DEBUG);
        this.cfgSelfTradeProtectionMode = (ordersProcCfg != null && ordersProcCfg.getSelfTradeProtectionMode() != null)
                ? ordersProcCfg.getSelfTradeProtectionMode()
                : OrdersProcessingConfiguration.SelfTradeProtectionMode.IGNORE;
        //validateInternalState();
    }

    @Override
    public void newOrder(final OrderCommand cmd) {
        cmd.matcherEvent = null;

        switch (cmd.orderType) {
            case GTC:
                newOrderPlaceGtc(cmd);
                break;
            case IOC:
                newOrderMatchIoc(cmd);
                break;
            case FOK_BUDGET:
                newOrderMatchFokBudget(cmd);
                break;
            case FOK:
                newOrderMatchFok(cmd);
                break;
            case IOC_BUDGET:
                newOrderMatchIocBudget(cmd);
                break;
            default:
                log.warn("Unsupported order type: {}", cmd);
                eventsHelper.attachRejectEvent(cmd, cmd.size);
        }
    }

    private void newOrderPlaceGtc(final OrderCommand cmd) {

        final OrderAction action = cmd.action;
        final long price = cmd.price;
        final long size = cmd.size;

        // check if order is marketable (if there are opposite matching orders)
        final long filledSize = tryMatchInstantly(cmd, subtreeForMatching(action, price), 0, cmd);
        if (filledSize == size) {
            // order was matched completely - nothing to place - can just return
            return;
        }

        if (cmd.matcherEvent != null && cmd.matcherEvent.eventType == MatcherEventType.REJECT) {
            return;
        }

        // normally placing regular GTC limit order
        final Order orderRecord = new Order(
                cmd.orderIdHi,
                cmd.orderIdLo,
                price,
                size,
                filledSize,
                cmd.reserveBidPrice,
                action,
                cmd.uidHi,
                cmd.uidLo,
                cmd.orderTakerFee,
                cmd.orderMakerFee,
                cmd.timestamp);
        orderRecord.expireAt = cmd.expireAt;

        // one probe checks for a duplicate and inserts
        if (idMap.putIfAbsent(cmd.orderIdHi, cmd.orderIdLo, orderRecord) != null) {
            // duplicate order id - can match, but can not place
            eventsHelper.attachRejectEvent(cmd, cmd.size - filledSize);
            log.warn("duplicate order id: {}", cmd);
            return;
        }

        final OrdersBucketNaive bucket = getBucketsByAction(action).computeIfAbsent(price, OrdersBucketNaive::new);
        insertOrder(orderRecord, bucket, cmd.marketDataDelta);
    }

    private void newOrderMatchIoc(final OrderCommand cmd) {

        final long filledSize = tryMatchInstantly(cmd, subtreeForMatching(cmd.action, cmd.price), 0, cmd);

        final long rejectedSize = cmd.size - filledSize;

        if (rejectedSize != 0 && (cmd.matcherEvent == null || cmd.matcherEvent.eventType != MatcherEventType.REJECT)) {
            // was not matched completely - send reject for not-completed IoC order
            eventsHelper.attachRejectEvent(cmd, rejectedSize);
        }
    }

    private void newOrderMatchFokBudget(final OrderCommand cmd) {
        if (IOrderBook.canFillBudget(this, cmd, cfgSelfTradeProtectionMode)) {
            tryMatchInstantly(cmd, cmd.action == OrderAction.ASK ? bidBuckets : askBuckets, 0, cmd);
        } else {
            eventsHelper.attachRejectEvent(cmd, cmd.size);
        }
    }

    private void newOrderMatchFok(final OrderCommand cmd) {
        if (IOrderBook.canFill(this, cmd, cfgSelfTradeProtectionMode)) {
            tryMatchInstantly(cmd, subtreeForMatching(cmd.action, cmd.price), 0, cmd);
        } else {
            eventsHelper.attachRejectEvent(cmd, cmd.size);
        }
    }

    private SortedMap<Long, OrdersBucketNaive> subtreeForMatching(final OrderAction action, final long price) {
        return (action == OrderAction.ASK ? bidBuckets : askBuckets)
                .headMap(price, true);
    }

    private void newOrderMatchIocBudget(final OrderCommand cmd) {
        final long fillable = IOrderBook.fillableBudgetLots(this, cmd, cfgSelfTradeProtectionMode);
        if (fillable > 0) {
            // match only the lots the walk allowed, with no price limit (all buckets, as for FOK_BUDGET)
            tryMatchInstantly(cmd, cmd.action == OrderAction.ASK ? bidBuckets : askBuckets, 0, cmd, fillable);
        }
        if (fillable < cmd.size) {
            // matched up to the cap, so the last trade says the taker is completed: the reject below completes it
            OrderBookEventsHelper.markLastTradeTakerNotCompleted(cmd);
            eventsHelper.attachRejectEvent(cmd, cmd.size - fillable);
        }
    }

    private long tryMatchInstantly(
            final IOrder activeOrder,
            final SortedMap<Long, OrdersBucketNaive> matchingBuckets,
            long filled,
            final OrderCommand triggerCmd) {
        return tryMatchInstantly(activeOrder, matchingBuckets, filled, triggerCmd, activeOrder.getSize());
    }

    /**
     * Match the order instantly to specified sorted buckets map
     * Fully matching orders are removed from orderId index
     * Should any trades occur - they sent to tradesConsumer
     *
     * @param activeOrder     - taker order to match (GTC, IOC, FOK, FOK_BUDGET or IOC_BUDGET)
     * @param matchingBuckets - sorted buckets map
     * @param filled          - current 'filled' value for the order
     * @param triggerCmd      - triggered command (taker)
     * @param cap             - fill up to this size in total (already filled lots included); activeOrder.getSize() for no cap
     * @return new filled size
     */
    private long tryMatchInstantly(
            final IOrder activeOrder,
            final SortedMap<Long, OrdersBucketNaive> matchingBuckets,
            long filled,
            final OrderCommand triggerCmd,
            final long cap) {

//        log.info("matchInstantly: {} {}", order, matchingBuckets);

        // Counting a fresh TreeMap range walks every eligible level, even for a first-level fill.
        if (matchingBuckets.isEmpty()) {
            return filled;
        }

        final long orderSize = Math.min(activeOrder.getSize(), cap);

        MatcherTradeEvent eventsTail = null;

        List<Long> emptyBuckets = new ArrayList<>();
        boolean selfTradeDetected = false;
        final L2MarketDataDelta delta = triggerCmd.marketDataDelta;
        final OrderAction makerSide = activeOrder.getAction() == OrderAction.BID ? OrderAction.ASK : OrderAction.BID;
        for (final OrdersBucketNaive bucket : matchingBuckets.values()) {

//            log.debug("Matching bucket: {} ...", bucket);
//            log.debug("... with order: {}", activeOrder);

            final long sizeLeft = orderSize - filled;

            final OrdersBucketNaive.MatcherResult bucketMatchings =
                    bucket.match(sizeLeft, activeOrder, eventsHelper, cfgSelfTradeProtectionMode, triggerCmd.timestamp);

            bucketMatchings.ordersToRemove.forEach(idMap::remove);

            filled += bucketMatchings.volume;

            // attach chain received from bucket matcher
            if (eventsTail == null) {
                triggerCmd.matcherEvent = bucketMatchings.eventsChainHead;
            } else {
                eventsTail.nextEvent = bucketMatchings.eventsChainHead;
            }
            eventsTail = bucketMatchings.eventsChainTail;

//            log.debug("Matching orders: {}", matchingOrders);
//            log.debug("order.filled: {}", activeOrder.filled);

            long price = bucket.getPrice();
            // no events: self-trade protection stopped before changing this level
            if (delta != null && bucketMatchings.eventsChainHead != null) {
                delta.append(makerSide, price, bucket.getTotalVolume(), bucket.getNumOrders());
            }

            // remove empty buckets (by order count: the total volume is a sum of order sizes and can overflow a long)
            if (bucket.getNumOrders() == 0) {
                emptyBuckets.add(price);
            }

            if (bucketMatchings.selfTradeDetected) {
                selfTradeDetected = true;
                break;
            }

            if (filled == orderSize) {
                // enough matched
                break;
            }
        }

        if (selfTradeDetected && (orderSize - filled) > 0) {
            eventsHelper.attachRejectEvent(triggerCmd, orderSize - filled);
        }

        // remove empty buckets (is it necessary?)
        // TODO can remove through iterator ??
        emptyBuckets.forEach(matchingBuckets::remove);

//        log.debug("emptyBuckets: {}", emptyBuckets);
//        log.debug("matchingRecords: {}", matchingRecords);

        return filled;
    }

    /**
     * Remove an order.<p>
     *
     * @param cmd cancel command (orderId - order to remove)
     * @return true if order removed, false if not found (can be removed/matched earlier)
     */
    public CommandResultCode cancelOrder(OrderCommand cmd) {
        final long orderIdHi = cmd.orderIdHi;
        final long orderIdLo = cmd.orderIdLo;

        final Order order = idMap.get(orderIdHi, orderIdLo);
        if (order == null || (order.uidHi != cmd.uidHi || order.uidLo != cmd.uidLo)) {
            // order already matched and removed from order book previously
            return CommandResultCode.MATCHING_UNKNOWN_ORDER_ID;
        }

        // now can remove it
        idMap.remove(orderIdHi, orderIdLo);

        final NavigableMap<Long, OrdersBucketNaive> buckets = getBucketsByAction(order.action);
        final long price = order.price;
        final OrdersBucketNaive ordersBucket = buckets.get(price);
        if (ordersBucket == null) {
            // not possible state
            throw new IllegalStateException("Can not find bucket for order price=" + price + " for order " + order);
        }

        // remove order and whole bucket if its empty
        removeOrder(order, ordersBucket, cmd.marketDataDelta);
        if (ordersBucket.getNumOrders() == 0) {
            buckets.remove(price);
        }

        // send reduce event
        cmd.matcherEvent = eventsHelper.sendReduceEvent(order, order.getSize() - order.getFilled(), true);

        // fill action fields (for events handling)
        cmd.copySettlementFields(order);

        return CommandResultCode.SUCCESS;
    }

    @Override
    public CommandResultCode reduceOrder(OrderCommand cmd) {
        final long orderIdHi = cmd.orderIdHi;
        final long orderIdLo = cmd.orderIdLo;
        final long requestedReduceSize = cmd.size;

        if (requestedReduceSize <= 0) {
            return CommandResultCode.MATCHING_REDUCE_FAILED_WRONG_SIZE;
        }

        final Order order = idMap.get(orderIdHi, orderIdLo);
        if (order == null || (order.uidHi != cmd.uidHi || order.uidLo != cmd.uidLo)) {
            // already matched, moved or cancelled
            return CommandResultCode.MATCHING_UNKNOWN_ORDER_ID;
        }

        final long remainingSize = order.size - order.filled;
        final long reduceBy = Math.min(remainingSize, requestedReduceSize);

        final NavigableMap<Long, OrdersBucketNaive> buckets = getBucketsByAction(order.action);
        final OrdersBucketNaive ordersBucket = buckets.get(order.price);
        if (ordersBucket == null) {
            // not possible state
            throw new IllegalStateException("Can not find bucket for order price=" + order.price + " for order " + order);
        }

        final boolean canRemove = (reduceBy == remainingSize);

        if (canRemove) {

            // now can remove order
            idMap.remove(orderIdHi, orderIdLo);

            // canRemove order and whole bucket if it is empty
            removeOrder(order, ordersBucket, cmd.marketDataDelta);
            if (ordersBucket.getNumOrders() == 0) {
                buckets.remove(order.price);
            }

        } else {

            order.size -= reduceBy;
            ordersBucket.reduceSize(reduceBy);
            if (cmd.marketDataDelta != null) {
                cmd.marketDataDelta.append(order.action, order.price, ordersBucket.getTotalVolume(), ordersBucket.getNumOrders());
            }
        }

        // send reduce event
        cmd.matcherEvent = eventsHelper.sendReduceEvent(order, reduceBy, canRemove);

        // fill action fields (for events handling)
        cmd.copySettlementFields(order);

        return CommandResultCode.SUCCESS;
    }

    @Override
    public CommandResultCode moveOrder(OrderCommand cmd) {

        final long orderIdHi = cmd.orderIdHi;
        final long orderIdLo = cmd.orderIdLo;
        final long newPrice = cmd.price;
        final long newTimestamp = cmd.timestamp;

        final Order order = idMap.get(orderIdHi, orderIdLo);
        if (order == null || (order.uidHi != cmd.uidHi || order.uidLo != cmd.uidLo)) {
            // already matched, moved or cancelled
            return CommandResultCode.MATCHING_UNKNOWN_ORDER_ID;
        }

        final long price = order.price;
        final NavigableMap<Long, OrdersBucketNaive> buckets = getBucketsByAction(order.action);
        final OrdersBucketNaive bucket = buckets.get(price);

        // fill action fields (for events handling)
        cmd.copySettlementFields(order);

        if (IOrder.isExpired(order.expireAt, cmd.timestamp)) {
            // an expired order can not trade again: cancel it
            idMap.remove(orderIdHi, orderIdLo);
            removeOrder(order, bucket, cmd.marketDataDelta);
            if (bucket.getNumOrders() == 0) {
                buckets.remove(price);
            }
            cmd.matcherEvent = eventsHelper.sendReduceEvent(order, order.getSize() - order.getFilled(), true);
            return CommandResultCode.MATCHING_ORDER_EXPIRED;
        }

        final CommandResultCode priceCheck = IOrderBook.validateMovePrice(symbolSpec, order, cmd.price);
        if (priceCheck != CommandResultCode.SUCCESS) {
            return priceCheck;
        }

        // A same-price move changes only queue priority. It can not match either, the book is never crossed.
        final L2MarketDataDelta delta = newPrice == price ? null : cmd.marketDataDelta;

        // take order out of the original bucket and clean bucket if its empty
        removeOrder(order, bucket, delta);

        if (bucket.getNumOrders() == 0) {
            buckets.remove(price);
        }

        order.price = newPrice;
        order.timestamp = newTimestamp;
        cmd.matcherEvent = null;

        // try match with new price
        final SortedMap<Long, OrdersBucketNaive> matchingArea = subtreeForMatching(order.action, newPrice);
        final long filled = tryMatchInstantly(order, matchingArea, order.filled, cmd);
        if (filled == order.size) {
            // order was fully matched (100% marketable) - removing from order book
            idMap.remove(orderIdHi, orderIdLo);
            return CommandResultCode.SUCCESS;
        }

        if (cmd.matcherEvent != null && cmd.matcherEvent.eventType == MatcherEventType.REJECT) {
            idMap.remove(orderIdHi, orderIdLo);
            return CommandResultCode.SUCCESS;
        }
        order.filled = filled;

        // if not filled completely - put it into corresponding bucket
        final OrdersBucketNaive anotherBucket = buckets.computeIfAbsent(newPrice, OrdersBucketNaive::new);
        insertOrder(order, anotherBucket, delta);

        return CommandResultCode.SUCCESS;
    }

    private static void insertOrder(Order order, OrdersBucketNaive bucket, L2MarketDataDelta delta) {
        bucket.put(order);
        if (delta != null) {
            delta.append(order.action, order.price, bucket.getTotalVolume(), bucket.getNumOrders());
        }
    }

    private static void removeOrder(Order order, OrdersBucketNaive bucket, L2MarketDataDelta delta) {
        bucket.remove(order.orderIdHi, order.orderIdLo, order.uidHi, order.uidLo);
        if (delta != null) {
            delta.append(order.action, order.price, bucket.getTotalVolume(), bucket.getNumOrders());
        }
    }

    /**
     * Get bucket by order action
     *
     * @param action - action
     * @return bucket - navigable map
     */
    private NavigableMap<Long, OrdersBucketNaive> getBucketsByAction(OrderAction action) {
        return action == OrderAction.ASK ? askBuckets : bidBuckets;
    }


    /**
     * Get order from internal map
     *
     * @param orderIdHi - order UUID, most significant bits
     * @param orderIdLo - order UUID, least significant bits
     * @return order from map
     */
    @Override
    public IOrder getOrderById(long orderIdHi, long orderIdLo) {
        return idMap.get(orderIdHi, orderIdLo);
    }

    @Override
    public void copyBestPrices(final OrderCommand cmd) {
        cmd.setRiskPrices(askBuckets.isEmpty() ? Long.MAX_VALUE : askBuckets.firstKey(),
                bidBuckets.isEmpty() ? 0 : bidBuckets.firstKey());
    }

    @Override
    public void fillAsks(final int size, L2MarketData data) {
        if (size == 0) {
            data.askSize = 0;
            return;
        }

        int i = 0;
        for (OrdersBucketNaive bucket : askBuckets.values()) {
            data.askPrices[i] = bucket.getPrice();
            data.askVolumes[i] = bucket.getTotalVolume();
            data.askOrders[i] = bucket.getNumOrders();
            if (++i == size) {
                break;
            }
        }
        data.askSize = i;
    }

    @Override
    public void fillBids(final int size, L2MarketData data) {
        if (size == 0) {
            data.bidSize = 0;
            return;
        }

        int i = 0;
        for (OrdersBucketNaive bucket : bidBuckets.values()) {
            data.bidPrices[i] = bucket.getPrice();
            data.bidVolumes[i] = bucket.getTotalVolume();
            data.bidOrders[i] = bucket.getNumOrders();
            if (++i == size) {
                break;
            }
        }
        data.bidSize = i;
    }

    @Override
    public int getTotalAskBuckets(final int limit) {
        return Math.min(limit, askBuckets.size());
    }

    @Override
    public int getTotalBidBuckets(final int limit) {
        return Math.min(limit, bidBuckets.size());
    }

    @Override
    public void validateInternalState() {
        askBuckets.values().forEach(OrdersBucketNaive::validate);
        bidBuckets.values().forEach(OrdersBucketNaive::validate);
    }

    @Override
    public OrderBookImplType getImplementationType() {
        return OrderBookImplType.NAIVE;
    }

    @Override
    public List<Order> findUserOrders(final long uidHi, final long uidLo) {
        List<Order> list = new ArrayList<>();
        Consumer<OrdersBucketNaive> bucketConsumer = bucket -> bucket.forEachOrder(order -> {
            if (order.uidHi == uidHi && order.uidLo == uidLo) {
                list.add(order);
            }
        });
        askBuckets.values().forEach(bucketConsumer);
        bidBuckets.values().forEach(bucketConsumer);
        // UUID order: signed most significant bits, then signed least significant bits
        list.sort(Comparator.comparingLong(Order::getOrderIdHi).thenComparingLong(Order::getOrderIdLo));
        return list;
    }

    @Override
    public long advanceL2UpdateSeq(long seq) {
        final long previous = lastL2UpdateSeq;
        lastL2UpdateSeq = seq;
        return previous;
    }

    @Override
    public CoreSymbolSpecification getSymbolSpec() {
        return symbolSpec;
    }

    @Override
    public Stream<IOrder> askOrdersStream(final boolean sorted) {
        return askBuckets.values().stream().flatMap(bucket -> bucket.getAllOrders().stream());
    }

    @Override
    public Stream<IOrder> bidOrdersStream(final boolean sorted) {
        return bidBuckets.values().stream().flatMap(bucket -> bucket.getAllOrders().stream());
    }

    // for testing only
    @Override
    public int getOrdersNum(OrderAction action) {
        final NavigableMap<Long, OrdersBucketNaive> buckets = action == OrderAction.ASK ? askBuckets : bidBuckets;
        return buckets.values().stream().mapToInt(OrdersBucketNaive::getNumOrders).sum();
//        int askOrders = askBuckets.values().stream().mapToInt(OrdersBucketNaive::getNumOrders).sum();
//        int bidOrders = bidBuckets.values().stream().mapToInt(OrdersBucketNaive::getNumOrders).sum();
        //log.debug("idMap:{} askOrders:{} bidOrders:{}", idMap.size(), askOrders, bidOrders);
//        int knownOrders = idMap.size();
//        assert knownOrders == askOrders + bidOrders : "inconsistent known orders";
    }

    @Override
    public long getTotalOrdersVolume(OrderAction action) {
        final NavigableMap<Long, OrdersBucketNaive> buckets = action == OrderAction.ASK ? askBuckets : bidBuckets;
        return buckets.values().stream().mapToLong(OrdersBucketNaive::getTotalVolume).sum();
    }

    @Override
    public void writeMarshallable(BytesOut bytes) {
        bytes.writeByte(getImplementationType().getCode());
        symbolSpec.writeMarshallable(bytes);
        SerializationUtils.marshallLongMap(askBuckets, bytes);
        SerializationUtils.marshallLongMap(bidBuckets, bytes);
    }
}
