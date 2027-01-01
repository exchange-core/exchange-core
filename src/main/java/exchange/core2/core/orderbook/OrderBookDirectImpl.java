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
import exchange.core2.collections.art.LongAdaptiveRadixTreeMap;
import exchange.core2.collections.objpool.ObjectsPool;
import exchange.core2.core.common.*;
import exchange.core2.core.common.cmd.CommandResultCode;
import exchange.core2.core.common.cmd.OrderCommand;
import exchange.core2.core.common.cmd.OrderCommandType;
import exchange.core2.core.common.config.LoggingConfiguration;
import exchange.core2.core.common.config.OrdersProcessingConfiguration;
import net.openhft.chronicle.bytes.BytesIn;
import net.openhft.chronicle.bytes.BytesOut;
import net.openhft.chronicle.bytes.WriteBytesMarshallable;
import org.agrona.collections.MutableInteger;
import org.agrona.collections.MutableLong;
import org.eclipse.collections.impl.map.mutable.primitive.LongObjectHashMap;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Objects;
import java.util.UUID;
import java.util.function.Supplier;
import java.util.stream.Stream;
import java.util.stream.StreamSupport;

public final class OrderBookDirectImpl implements IOrderBook {

    private static final Logger log = LoggerFactory.getLogger(OrderBookDirectImpl.class);

    // buckets
    private final LongAdaptiveRadixTreeMap<Bucket> askPriceBuckets;
    private final LongAdaptiveRadixTreeMap<Bucket> bidPriceBuckets;

    // symbol specification
    private final CoreSymbolSpecification symbolSpec;

    private long lastL2UpdateSeq = -1L;

    // index: order UUID -> order
    private final UuidObjectHashtable<DirectOrder> orderIdIndex;

    // heads (nullable)
    private DirectOrder bestAskOrder = null;
    private DirectOrder bestBidOrder = null;

    // Object pools
    private final ObjectsPool objectsPool;

    private final OrderBookEventsHelper eventsHelper;

    private final boolean logDebug;

    private final OrdersProcessingConfiguration.SelfTradeProtectionMode cfgSelfTradeProtectionMode;

    // CANCEL_NEWEST, checked for every maker order in the matching loop
    private final boolean cfgCancelNewestOnSelfTrade;

    // shares OrderFees instances between resting orders with the same overrides
    private final OrderFees.Cache feesCache = new OrderFees.Cache();

    public OrderBookDirectImpl(final CoreSymbolSpecification symbolSpec,
                               final ObjectsPool objectsPool,
                               final OrderBookEventsHelper eventsHelper,
                               final LoggingConfiguration loggingCfg) {
        this(symbolSpec, objectsPool, eventsHelper, loggingCfg, OrdersProcessingConfiguration.DEFAULT);
    }

    public OrderBookDirectImpl(final CoreSymbolSpecification symbolSpec,
                               final ObjectsPool objectsPool,
                               final OrderBookEventsHelper eventsHelper,
                               final LoggingConfiguration loggingCfg,
                               final OrdersProcessingConfiguration ordersProcCfg) {

        this.symbolSpec = symbolSpec;
        this.objectsPool = objectsPool;
        this.askPriceBuckets = new LongAdaptiveRadixTreeMap<>(objectsPool);
        this.bidPriceBuckets = new LongAdaptiveRadixTreeMap<>(objectsPool);
        this.eventsHelper = eventsHelper;
        this.orderIdIndex = new UuidObjectHashtable<>();
        this.logDebug = loggingCfg.getLoggingLevels().contains(LoggingConfiguration.LoggingLevel.LOGGING_MATCHING_DEBUG);
        this.cfgSelfTradeProtectionMode = (ordersProcCfg != null && ordersProcCfg.getSelfTradeProtectionMode() != null)
                ? ordersProcCfg.getSelfTradeProtectionMode()
                : OrdersProcessingConfiguration.SelfTradeProtectionMode.IGNORE;
        this.cfgCancelNewestOnSelfTrade = cfgSelfTradeProtectionMode == OrdersProcessingConfiguration.SelfTradeProtectionMode.CANCEL_NEWEST;
    }

    public OrderBookDirectImpl(final BytesIn bytes,
                               final ObjectsPool objectsPool,
                               final OrderBookEventsHelper eventsHelper,
                               final LoggingConfiguration loggingCfg) {
        this(bytes, objectsPool, eventsHelper, loggingCfg, OrdersProcessingConfiguration.DEFAULT);
    }

    public OrderBookDirectImpl(final BytesIn bytes,
                               final ObjectsPool objectsPool,
                               final OrderBookEventsHelper eventsHelper,
                               final LoggingConfiguration loggingCfg,
                               final OrdersProcessingConfiguration ordersProcCfg) {

        this.symbolSpec = new CoreSymbolSpecification(bytes);
        this.objectsPool = objectsPool;
        this.askPriceBuckets = new LongAdaptiveRadixTreeMap<>(objectsPool);
        this.bidPriceBuckets = new LongAdaptiveRadixTreeMap<>(objectsPool);
        this.eventsHelper = eventsHelper;
        this.logDebug = loggingCfg.getLoggingLevels().contains(LoggingConfiguration.LoggingLevel.LOGGING_MATCHING_DEBUG);
        this.cfgSelfTradeProtectionMode = (ordersProcCfg != null && ordersProcCfg.getSelfTradeProtectionMode() != null)
                ? ordersProcCfg.getSelfTradeProtectionMode()
                : OrdersProcessingConfiguration.SelfTradeProtectionMode.IGNORE;
        this.cfgCancelNewestOnSelfTrade = cfgSelfTradeProtectionMode == OrdersProcessingConfiguration.SelfTradeProtectionMode.CANCEL_NEWEST;

        final int size = bytes.readInt();
        this.orderIdIndex = new UuidObjectHashtable<>(size);
        for (int i = 0; i < size; i++) {
            DirectOrder order = new DirectOrder(bytes);
            insertOrder(order, null, null);
            orderIdIndex.put(order.orderIdHi, order.orderIdLo, order);
        }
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
        final long size = cmd.size;

        // check if order is marketable there are matching orders
        final long filledSize = tryMatchInstantly(cmd, cmd);
        if (filledSize == size) {
            // completed before being placed - can just return
            return;
        }

        if (cmd.matcherEvent != null && cmd.matcherEvent.eventType == MatcherEventType.REJECT) {
            return;
        }

        final long orderIdHi = cmd.orderIdHi;
        final long orderIdLo = cmd.orderIdLo;
        final long price = cmd.price;

        // normally placing regular GTC order
        final DirectOrder orderRecord = objectsPool.get(ObjectsPool.DIRECT_ORDER, (Supplier<DirectOrder>) DirectOrder::new);

        orderRecord.orderIdHi = orderIdHi;
        orderRecord.orderIdLo = orderIdLo;
        orderRecord.price = price;
        orderRecord.size = size;
        orderRecord.reserveBidPrice = cmd.reserveBidPrice;
        orderRecord.action = cmd.action;
        orderRecord.uidHi = cmd.uidHi;
        orderRecord.uidLo = cmd.uidLo;
        orderRecord.fees = feesCache.get(cmd.orderTakerFee, cmd.orderMakerFee);
        orderRecord.timestamp = cmd.timestamp;
        orderRecord.expireAt = cmd.expireAt;
        orderRecord.filled = filledSize;

        // one probe checks for a duplicate and inserts
        if (orderIdIndex.putIfAbsent(orderIdHi, orderIdLo, orderRecord) != null) {
            // duplicate order id - can match, but can not place
            objectsPool.put(ObjectsPool.DIRECT_ORDER, orderRecord);
            eventsHelper.attachRejectEvent(cmd, size - filledSize);
            log.warn("duplicate order id: {}", cmd);
            return;
        }
        insertOrder(orderRecord, null, cmd.marketDataDelta);
    }

    private void newOrderMatchIoc(final OrderCommand cmd) {

        final long filledSize = tryMatchInstantly(cmd, cmd);

        final long rejectedSize = cmd.size - filledSize;

        if (rejectedSize != 0 && (cmd.matcherEvent == null || cmd.matcherEvent.eventType != MatcherEventType.REJECT)) {
            // was not matched completely - send reject for not-completed IoC order
            eventsHelper.attachRejectEvent(cmd, rejectedSize);
        }
    }

    private void newOrderMatchFokBudget(final OrderCommand cmd) {
        if (canFillBudgetByOrders(cmd)) {
            tryMatchInstantly(cmd, cmd);
        } else {
            eventsHelper.attachRejectEvent(cmd, cmd.size);
        }
    }

    private void newOrderMatchFok(final OrderCommand cmd) {
        if (canFillByOrders(cmd)) {
            tryMatchInstantly(cmd, cmd);
        } else {
            eventsHelper.attachRejectEvent(cmd, cmd.size);
        }
    }

    private void newOrderMatchIocBudget(final OrderCommand cmd) {
        final long fillable = fillableBudgetByOrders(cmd);
        if (fillable > 0) {
            tryMatchInstantly(cmd, cmd, fillable); // match only the lots the walk allowed, with no price limit
        }
        if (fillable < cmd.size) {
            // matched up to the cap, so the last trade says the taker is completed: the reject below completes it
            OrderBookEventsHelper.markLastTradeTakerNotCompleted(cmd);
            eventsHelper.attachRejectEvent(cmd, cmd.size - fillable);
        }
    }

    // FOK checks walk orders, not price buckets: a bucket's volume is a sum of order sizes and can overflow a long.

    /**
     * Same result as {@link IOrderBook#canFill}: walks the maker orders in execution order and allocates nothing.
     * With self-trade protection CANCEL_NEWEST it stops at the first own order, as matching would.
     * Expired orders do not count: matching removes them.
     */
    private boolean canFillByOrders(final OrderCommand cmd) {
        if (cmd.size <= 0) {
            return false;
        }
        final boolean buy = cmd.action == OrderAction.BID;
        final long nowNs = cmd.timestamp;
        long remaining = cmd.size;
        for (DirectOrder makerOrder = buy ? bestAskOrder : bestBidOrder; makerOrder != null; makerOrder = makerOrder.prev) {
            if (buy ? makerOrder.price > cmd.price : makerOrder.price < cmd.price) {
                return false;
            }
            if (IOrder.isExpired(makerOrder.expireAt, nowNs)) {
                // matching will remove it
                continue;
            }
            if (cfgCancelNewestOnSelfTrade && makerOrder.uidHi == cmd.uidHi && makerOrder.uidLo == cmd.uidLo) {
                return false;
            }
            remaining -= Math.min(remaining, makerOrder.size - makerOrder.filled);
            if (remaining == 0) {
                return true;
            }
        }
        return false;
    }

    /**
     * Same result as {@link IOrderBook#canFillBudget}: walks the maker orders in execution order and allocates nothing.
     * With self-trade protection CANCEL_NEWEST it stops at the first own order, as matching would.
     * Expired orders do not count: matching removes them.
     */
    private boolean canFillBudgetByOrders(final OrderCommand cmd) {
        if (cmd.size <= 0) {
            return false;
        }
        final boolean buy = cmd.action == OrderAction.BID;
        final long nowNs = cmd.timestamp;
        long remaining = cmd.size;
        long total = 0;
        try {
            for (DirectOrder makerOrder = buy ? bestAskOrder : bestBidOrder; makerOrder != null; makerOrder = makerOrder.prev) {
                if (IOrder.isExpired(makerOrder.expireAt, nowNs)) {
                    // matching will remove it
                    continue;
                }
                if (cfgCancelNewestOnSelfTrade && makerOrder.uidHi == cmd.uidHi && makerOrder.uidLo == cmd.uidLo) {
                    return false;
                }
                final long quantity = Math.min(remaining, makerOrder.size - makerOrder.filled);
                total = Math.addExact(total, Math.multiplyExact(quantity, makerOrder.price));
                remaining -= quantity;
                if (remaining == 0) {
                    return buy ? total <= cmd.price : total >= cmd.price;
                }
            }
        } catch (ArithmeticException overflow) {
            return false;
        }
        return false;
    }

    /**
     * Same result as {@link IOrderBook#fillableBudgetLots}: walks the maker orders in execution order and allocates nothing.
     * With self-trade protection CANCEL_NEWEST it stops at the first own order, as matching would.
     * Expired orders do not count: matching removes them.
     */
    private long fillableBudgetByOrders(final OrderCommand cmd) {
        if (cmd.size <= 0) {
            return 0;
        }
        final boolean buy = cmd.action == OrderAction.BID;
        long filled = 0;
        long total = 0;
        final long nowNs = cmd.timestamp;
        for (DirectOrder makerOrder = buy ? bestAskOrder : bestBidOrder; makerOrder != null; makerOrder = makerOrder.prev) {
            if (IOrder.isExpired(makerOrder.expireAt, nowNs)) {
                // matching will remove it
                continue;
            }
            if (cfgCancelNewestOnSelfTrade && makerOrder.uidHi == cmd.uidHi && makerOrder.uidLo == cmd.uidLo) {
                return filled;
            }
            final long available = makerOrder.size - makerOrder.filled;
            final long taken = IOrderBook.lotsThatFit(buy, cmd.price, cmd.size, total, filled, makerOrder.price,
                    Math.min(available, cmd.size - filled));
            total += taken * makerOrder.price; // lotsThatFit checked that this fits a long
            filled += taken;
            if (taken < available) {
                // lots left at this maker: the order is full or the next lot breaks the average
                return filled;
            }
        }
        return filled;
    }

    private long tryMatchInstantly(final IOrder takerOrder,
                                   final OrderCommand triggerCmd) {
        return tryMatchInstantly(takerOrder, triggerCmd, takerOrder.getSize());
    }

    /**
     * @param cap fill up to this size in total (already filled lots included); takerOrder.getSize() for no cap
     */
    private long tryMatchInstantly(final IOrder takerOrder,
                                   final OrderCommand triggerCmd,
                                   final long cap) {

        final boolean isBidAction = takerOrder.getAction() == OrderAction.BID;

        final boolean budgetOrder = triggerCmd.command == OrderCommandType.PLACE_ORDER
                && (triggerCmd.orderType == OrderType.FOK_BUDGET || triggerCmd.orderType == OrderType.IOC_BUDGET);
        final long limitPrice = budgetOrder
                ? (isBidAction ? Long.MAX_VALUE : Long.MIN_VALUE)
                : takerOrder.getPrice();

        DirectOrder makerOrder;
        if (isBidAction) {
            makerOrder = bestAskOrder;
            if (makerOrder == null || makerOrder.price > limitPrice) {
                return takerOrder.getFilled();
            }
        } else {
            makerOrder = bestBidOrder;
            if (makerOrder == null || makerOrder.price < limitPrice) {
                return takerOrder.getFilled();
            }
        }

        final long orderSize = Math.min(takerOrder.getSize(), cap);
        long remainingSize = orderSize - takerOrder.getFilled();

        if (remainingSize == 0) {
            return takerOrder.getFilled();
        }

        DirectOrder priceBucketTail = makerOrder.parent.tail;

        final long takerReserveBidPrice = takerOrder.getReserveBidPrice();
//        final long takerOrderTimestamp = takerOrder.getTimestamp();

//        log.debug("MATCHING taker: {} remainingSize={}", takerOrder, remainingSize);

        MatcherTradeEvent eventsTail = null;

        final long takerUidHi = takerOrder.getUidHi();
        final long takerUidLo = takerOrder.getUidLo();
        final long nowNs = triggerCmd.timestamp;
        boolean selfTradeDetected = false;

        final L2MarketDataDelta delta = triggerCmd.marketDataDelta;
        final OrderAction makerSide = isBidAction ? OrderAction.ASK : OrderAction.BID;
        // makerOrder's level has changed and is still in the book
        boolean levelChanged = false;

        // iterate through all orders
        do {
            final MatcherTradeEvent event;
            if (IOrder.isExpired(makerOrder.expireAt, nowNs)) {
                // expired maker: cancel it and continue with the next one (before the self-trade check: it is not there)
                final long unmatchedSize = makerOrder.size - makerOrder.filled;
                makerOrder.parent.volume -= unmatchedSize;
                makerOrder.parent.numOrders--;
                event = eventsHelper.sendExpireEvent(makerOrder, unmatchedSize);

            } else {

                if (cfgCancelNewestOnSelfTrade && makerOrder.uidHi == takerUidHi && makerOrder.uidLo == takerUidLo) {
                    selfTradeDetected = true;
                    break;
                }

//                log.debug("  matching from maker order: {}", makerOrder);

                // calculate exact volume can fill for this order
                final long tradeSize = Math.min(remainingSize, makerOrder.size - makerOrder.filled);
//                log.debug("  tradeSize: {} MIN(remainingSize={}, makerOrder={})", tradeSize, remainingSize, makerOrder.size - makerOrder.filled);

                makerOrder.filled += tradeSize;
                makerOrder.parent.volume -= tradeSize;
                remainingSize -= tradeSize;

                // remove from order book filled orders
                final boolean makerCompleted = makerOrder.size == makerOrder.filled;
                if (makerCompleted) {
                    makerOrder.parent.numOrders--;
                }

                event = eventsHelper.sendTradeEvent(makerOrder, makerCompleted, remainingSize == 0, tradeSize,
                        isBidAction ? takerReserveBidPrice : makerOrder.reserveBidPrice);

                if (!makerCompleted) {
                    // maker not completed -> no unmatched volume left, can exit matching loop
                    appendEvent(triggerCmd, eventsTail, event);
                    levelChanged = true;
                    break;
                }
            }

            eventsTail = appendEvent(triggerCmd, eventsTail, event);

            // if completed or expired can remove maker order
            orderIdIndex.remove(makerOrder.orderIdHi, makerOrder.orderIdLo);
            objectsPool.put(ObjectsPool.DIRECT_ORDER, makerOrder);


            if (makerOrder == priceBucketTail) {
                // reached current price tail -> remove bucket reference
                final LongAdaptiveRadixTreeMap<Bucket> buckets = isBidAction ? askPriceBuckets : bidPriceBuckets;
                buckets.remove(makerOrder.price);
                if (delta != null) {
                    delta.append(makerSide, makerOrder.price, 0, 0);
                }
                levelChanged = false;
                objectsPool.put(ObjectsPool.DIRECT_BUCKET, makerOrder.parent);
//                log.debug("  removed price bucket for {}", makerOrder.price);

                // set next price tail (if there is next price)
                if (makerOrder.prev != null) {
                    priceBucketTail = makerOrder.prev.parent.tail;
                }
            } else {
                levelChanged = true;
            }

            // switch to next order
            makerOrder = makerOrder.prev; // can be null

        } while (makerOrder != null
                && remainingSize > 0
                && (isBidAction ? makerOrder.price <= limitPrice : makerOrder.price >= limitPrice));

        if (levelChanged && delta != null) {
            delta.append(makerSide, makerOrder.price, makerOrder.parent.volume, makerOrder.parent.numOrders);
        }

        // break chain after last order
        if (makerOrder != null) {
            makerOrder.next = null;
        }

//        log.debug("makerOrder = {}", makerOrder);
//        log.debug("makerOrder.parent = {}", makerOrder != null ? makerOrder.parent : null);

        // update best orders reference
        if (isBidAction) {
            bestAskOrder = makerOrder;
        } else {
            bestBidOrder = makerOrder;
        }

        if (selfTradeDetected && remainingSize > 0) {
            eventsHelper.attachRejectEvent(triggerCmd, remainingSize);
        }

        // return filled amount
        return orderSize - remainingSize;
    }

    private static MatcherTradeEvent appendEvent(final OrderCommand cmd,
                                                final MatcherTradeEvent eventsTail,
                                                final MatcherTradeEvent event) {
        if (eventsTail == null) {
            cmd.matcherEvent = event;
        } else {
            eventsTail.nextEvent = event;
        }
        return event;
    }

    @Override
    public CommandResultCode cancelOrder(OrderCommand cmd) {

        // TODO avoid double lookup ?
        final DirectOrder order = orderIdIndex.get(cmd.orderIdHi, cmd.orderIdLo);
        if (order == null || (order.uidHi != cmd.uidHi || order.uidLo != cmd.uidLo)) {
            return CommandResultCode.MATCHING_UNKNOWN_ORDER_ID;
        }
        orderIdIndex.remove(cmd.orderIdHi, cmd.orderIdLo);
        objectsPool.put(ObjectsPool.DIRECT_ORDER, order);

        final Bucket freeBucket = removeOrder(order, cmd.marketDataDelta);
        if (freeBucket != null) {
            objectsPool.put(ObjectsPool.DIRECT_BUCKET, freeBucket);
        }

        // fill action fields (for events handling)
        cmd.copySettlementFields(order);

        cmd.matcherEvent = eventsHelper.sendReduceEvent(order, order.getSize() - order.getFilled(), true);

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

        final DirectOrder order = orderIdIndex.get(orderIdHi, orderIdLo);
        if (order == null || (order.uidHi != cmd.uidHi || order.uidLo != cmd.uidLo)) {
            return CommandResultCode.MATCHING_UNKNOWN_ORDER_ID;
        }

        final long remainingSize = order.size - order.filled;
        final long reduceBy = Math.min(remainingSize, requestedReduceSize);
        final boolean canRemove = reduceBy == remainingSize;

        if (canRemove) {

            orderIdIndex.remove(orderIdHi, orderIdLo);
            objectsPool.put(ObjectsPool.DIRECT_ORDER, order);

            final Bucket freeBucket = removeOrder(order, cmd.marketDataDelta);
            if (freeBucket != null) {
                objectsPool.put(ObjectsPool.DIRECT_BUCKET, freeBucket);
            }

        } else {
            order.size -= reduceBy;
            final Bucket bucket = order.parent;
            bucket.volume -= reduceBy;
            if (cmd.marketDataDelta != null) {
                cmd.marketDataDelta.append(order.action, order.price, bucket.volume, bucket.numOrders);
            }
        }

        cmd.matcherEvent = eventsHelper.sendReduceEvent(order, reduceBy, canRemove);

        // fill action fields (for events handling)
        cmd.copySettlementFields(order);

        return CommandResultCode.SUCCESS;
    }

    @Override
    public CommandResultCode moveOrder(OrderCommand cmd) {

        // order lookup
        final DirectOrder orderToMove = orderIdIndex.get(cmd.orderIdHi, cmd.orderIdLo);
        if (orderToMove == null || orderToMove.uidHi != cmd.uidHi || orderToMove.uidLo != cmd.uidLo) {
            return CommandResultCode.MATCHING_UNKNOWN_ORDER_ID;
        }

        // fill action fields (for events handling and validation failures)
        cmd.copySettlementFields(orderToMove);

        if (IOrder.isExpired(orderToMove.expireAt, cmd.timestamp)) {
            // an expired order can not trade again: cancel it
            orderIdIndex.remove(cmd.orderIdHi, cmd.orderIdLo);
            objectsPool.put(ObjectsPool.DIRECT_ORDER, orderToMove);
            final Bucket freeBucket = removeOrder(orderToMove, cmd.marketDataDelta);
            if (freeBucket != null) {
                objectsPool.put(ObjectsPool.DIRECT_BUCKET, freeBucket);
            }
            cmd.matcherEvent = eventsHelper.sendReduceEvent(orderToMove, orderToMove.size - orderToMove.filled, true);
            return CommandResultCode.MATCHING_ORDER_EXPIRED;
        }

        final CommandResultCode priceCheck = IOrderBook.validateMovePrice(symbolSpec, orderToMove, cmd.price);
        if (priceCheck != CommandResultCode.SUCCESS) {
            return priceCheck;
        }

        // A same-price move changes only queue priority. It can not match either, the book is never crossed.
        final L2MarketDataDelta delta = cmd.price == orderToMove.price ? null : cmd.marketDataDelta;

        // remove order
        final Bucket freeBucket = removeOrder(orderToMove, delta);

        // update price
        orderToMove.price = cmd.price;

        // update timestamp
        orderToMove.timestamp = cmd.timestamp;

        cmd.matcherEvent = null;

        // try match with new price as a taker order
        final long filled = tryMatchInstantly(orderToMove, cmd);
        if (filled == orderToMove.size
                || (cmd.matcherEvent != null && cmd.matcherEvent.eventType == MatcherEventType.REJECT)) {
            orderIdIndex.remove(cmd.orderIdHi, cmd.orderIdLo);
            objectsPool.put(ObjectsPool.DIRECT_ORDER, orderToMove);
            if (freeBucket != null) {
                objectsPool.put(ObjectsPool.DIRECT_BUCKET, freeBucket);
            }
            return CommandResultCode.SUCCESS;
        }

        // not filled completely, inserting into new position
        orderToMove.filled = filled;

        // insert into a new place
        insertOrder(orderToMove, freeBucket, delta);

        return CommandResultCode.SUCCESS;
    }


    private Bucket removeOrder(final DirectOrder order, final L2MarketDataDelta delta) {

        final Bucket bucket = order.parent;
        bucket.volume -= order.size - order.filled;
        bucket.numOrders--;
        if (delta != null) {
            delta.append(order.action, order.price, bucket.volume, bucket.numOrders);
        }
        Bucket bucketRemoved = null;

        if (bucket.tail == order) {
            // if we removing tail order -> change bucket tail reference
            if (order.next == null || order.next.parent != bucket) {
                // if no next or next order has different parent -> then it was the last bucket -> remove record
                final LongAdaptiveRadixTreeMap<Bucket> buckets = order.action == OrderAction.ASK ? askPriceBuckets : bidPriceBuckets;
                buckets.remove(order.price);
                bucketRemoved = bucket;
            } else {
                // otherwise at least one order always having the same parent left -> update tail reference to it
                bucket.tail = order.next; // always not null
            }
        }

        // update neighbor orders
        if (order.next != null) {
            order.next.prev = order.prev; // can be null
        }
        if (order.prev != null) {
            order.prev.next = order.next; // can be null
        }

        // check if best ask/bid were referring to the order we just removed
        if (order == bestAskOrder) {
            bestAskOrder = order.prev; // can be null
        } else if (order == bestBidOrder) {
            bestBidOrder = order.prev; // can be null
        }

        return bucketRemoved;
    }


    private void insertOrder(final DirectOrder order, final Bucket freeBucket, final L2MarketDataDelta delta) {

//        log.debug("   + insert order: {}", order);

        final boolean isAsk = order.action == OrderAction.ASK;
        final LongAdaptiveRadixTreeMap<Bucket> buckets = isAsk ? askPriceBuckets : bidPriceBuckets;
        final Bucket toBucket = buckets.get(order.price);

        if (toBucket != null) {
            // update tail if bucket already exists
//            log.debug(">>>> increment bucket {} from {} to {}", toBucket.tail.price, toBucket.volume, toBucket.volume +  order.size - order.filled);

            // can put bucket back to the pool (because target bucket already exists)
            if (freeBucket != null) {
                objectsPool.put(ObjectsPool.DIRECT_BUCKET, freeBucket);
            }

            toBucket.volume += order.size - order.filled;
            toBucket.numOrders++;
            final DirectOrder oldTail = toBucket.tail; // always exists, not null
            final DirectOrder prevOrder = oldTail.prev; // can be null
            // update neighbors
            toBucket.tail = order;
            oldTail.prev = order;
            if (prevOrder != null) {
                prevOrder.next = order;
            }
            // update self
            order.next = oldTail;
            order.prev = prevOrder;
            order.parent = toBucket;

        } else {

            // insert a new bucket (reuse existing)
            final Bucket newBucket = freeBucket != null
                    ? freeBucket
                    : objectsPool.get(ObjectsPool.DIRECT_BUCKET, Bucket::new);

            newBucket.tail = order;
            newBucket.volume = order.size - order.filled;
            newBucket.numOrders = 1;
            order.parent = newBucket;
            buckets.put(order.price, newBucket);
            final Bucket lowerBucket = isAsk ? buckets.lowerValue(order.price) : buckets.higherValue(order.price);
            if (lowerBucket != null) {
                // attache new bucket and event to the lower entry
                DirectOrder lowerTail = lowerBucket.tail;
                final DirectOrder prevOrder = lowerTail.prev; // can be null
                // update neighbors
                lowerTail.prev = order;
                if (prevOrder != null) {
                    prevOrder.next = order;
                }
                // update self
                order.next = lowerTail;
                order.prev = prevOrder;
            } else {

                // if no floor entry, then update best order
                final DirectOrder oldBestOrder = isAsk ? bestAskOrder : bestBidOrder; // can be null

                if (oldBestOrder != null) {
                    oldBestOrder.next = order;
                }

                if (isAsk) {
                    bestAskOrder = order;
                } else {
                    bestBidOrder = order;
                }

                // update self
                order.next = null;
                order.prev = oldBestOrder;
            }
        }

        if (delta != null) {
            delta.append(order.action, order.price, order.parent.volume, order.parent.numOrders);
        }
    }

    @Override
    public int getOrdersNum(OrderAction action) {
        final LongAdaptiveRadixTreeMap<Bucket> buckets = action == OrderAction.ASK ? askPriceBuckets : bidPriceBuckets;
        final MutableInteger accum = new MutableInteger();
        buckets.forEach((p, b) -> accum.value += b.numOrders, Integer.MAX_VALUE);
        return accum.value;
    }

    @Override
    public long getTotalOrdersVolume(OrderAction action) {
        final LongAdaptiveRadixTreeMap<Bucket> buckets = action == OrderAction.ASK ? askPriceBuckets : bidPriceBuckets;
        final MutableLong accum = new MutableLong();
        buckets.forEach((p, b) -> accum.value += b.volume, Integer.MAX_VALUE);
        return accum.value;
    }

    @Override
    public IOrder getOrderById(final long orderIdHi, final long orderIdLo) {
        return orderIdIndex.get(orderIdHi, orderIdLo);
    }

    @Override
    public void validateInternalState() {
        final UuidObjectHashtable<DirectOrder> ordersInChain = new UuidObjectHashtable<>(Math.toIntExact(orderIdIndex.size()));
        validateChain(true, ordersInChain);
        validateChain(false, ordersInChain);
//        log.debug("ordersInChain={}", ordersInChain);
//        log.debug("orderIdIndex={}", orderIdIndex);

//        log.debug("orderIdIndex.keySet()={}", orderIdIndex.keySet().toSortedArray());
//        log.debug("ordersInChain=        {}", ordersInChain.toSortedArray());
        orderIdIndex.forEach((hi, lo, v) -> {
            if (ordersInChain.remove(hi, lo) != v) {
                thrw("chained orders does not contain orderId=" + new UUID(hi, lo));
            }
        });

        if (ordersInChain.size() != 0) {
            thrw("orderIdIndex does not contain each order from chains");
        }
    }

    private void validateChain(boolean asksChain, UuidObjectHashtable<DirectOrder> ordersInChain) {

        // buckets index
        final LongAdaptiveRadixTreeMap<Bucket> buckets = asksChain ? askPriceBuckets : bidPriceBuckets;
        final LongObjectHashMap<Bucket> bucketsFoundInChain = new LongObjectHashMap<>();
        buckets.validateInternalState();

        DirectOrder order = asksChain ? bestAskOrder : bestBidOrder;

        if (order != null && order.next != null) {
            thrw("best order has not-null next reference");
        }

//        log.debug("----------- validating {} --------- ", asksChain ? OrderAction.ASK : OrderAction.BID);

        long lastPrice = -1;
        long expectedBucketVolume = 0;
        int expectedBucketOrders = 0;
        DirectOrder lastOrder = null;

        while (order != null) {

            if (ordersInChain.containsKey(order.orderIdHi, order.orderIdLo)) {
                thrw("duplicate orderid in the chain");
            }
            ordersInChain.put(order.orderIdHi, order.orderIdLo, order);

            //log.debug("id:{} p={} +{}", order.getOrderId(), order.price, order.size - order.filled);
            expectedBucketVolume += order.size - order.filled;
            expectedBucketOrders++;

            if (lastOrder != null && order.next != lastOrder) {
                thrw("incorrect next reference");
            }
            if (order.parent.tail.price != order.price) {
                thrw("price of parent.tail differs");
            }
            if (lastPrice != -1 && order.price != lastPrice) {
                if (asksChain ^ order.price > lastPrice) {
                    thrw("unexpected price change direction");
                }
                if (order.next.parent == order.parent) {
                    thrw("unexpected price change within same bucket");
                }
            }

            if (order.parent.tail == order) {
                if (order.parent.volume != expectedBucketVolume) {
                    thrw("bucket volume does not match orders chain sizes");
                }
                if (order.parent.numOrders != expectedBucketOrders) {
                    thrw("bucket numOrders does not match orders chain length");
                }
                if (order.prev != null && order.prev.price == order.price) {
                    thrw("previous bucket has the same price");
                }
                expectedBucketVolume = 0;
                expectedBucketOrders = 0;
            }

            final Bucket knownBucket = bucketsFoundInChain.get(order.price);
            if (knownBucket == null) {
                bucketsFoundInChain.put(order.price, order.parent);
            } else if (knownBucket != order.parent) {
                thrw("found two different buckets having same price");
            }

            if (asksChain ^ order.action == OrderAction.ASK) {
                thrw("not expected order action");
            }

            lastPrice = order.price;
            lastOrder = order;
            order = order.prev;
        }

        // validate last order
        if (lastOrder != null && lastOrder.parent.tail != lastOrder) {
            thrw("last order is not a tail");
        }

//        log.debug("-------- validateChain ----- asksChain={} ", asksChain);
        buckets.forEach((price, bucket) -> {
//            log.debug("Remove {} ", price);
            if (bucketsFoundInChain.remove(price) != bucket) thrw("bucket in the price-tree not found in the chain");
        }, Integer.MAX_VALUE);

        if (!bucketsFoundInChain.isEmpty()) {
            thrw("found buckets in the chain that not discoverable from the price-tree");
        }
    }

//    private void dumpNearOrders(final DirectOrder order, int maxNeighbors) {
//        if (order == null) {
//            log.debug("no orders");
//            return;
//        }
//        DirectOrder p = order;
//        for (int i = 0; i < maxNeighbors && p.prev != null; i++) {
//            p = p.prev;
//        }
//        for (int i = 0; i < maxNeighbors * 2 && p != null; i++) {
//            log.debug(((p == order) ? "*" : " ") + "  {}\t -> \t{}", p, p.parent);
//            p = p.next;
//        }
//    }

    private void thrw(final String msg) {
        throw new IllegalStateException(msg);
    }

    @Override
    public OrderBookImplType getImplementationType() {
        return OrderBookImplType.DIRECT;
    }

    @Override
    public List<Order> findUserOrders(long uidHi, long uidLo) {
        final List<Order> list = new ArrayList<>();
        orderIdIndex.forEach((orderIdHi, orderIdLo, order) -> {
            if (order.uidHi == uidHi && order.uidLo == uidLo) {
                list.add(Order.builder()
                        .orderId(orderIdHi, orderIdLo)
                        .price(order.price)
                        .size(order.size)
                        .filled(order.filled)
                        .reserveBidPrice(order.reserveBidPrice)
                        .action(order.action)
                        .uid(order.uidHi, order.uidLo)
                        .orderTakerFee(order.getOrderTakerFee())
                        .orderMakerFee(order.getOrderMakerFee())
                        .timestamp(order.timestamp)
                        .expireAt(order.expireAt)
                        .build());
            }
        });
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
    public Stream<DirectOrder> askOrdersStream(boolean sortedIgnore) {
        return StreamSupport.stream(new OrdersSpliterator(bestAskOrder), false);
    }

    @Override
    public Stream<DirectOrder> bidOrdersStream(boolean sortedIgnore) {
        return StreamSupport.stream(new OrdersSpliterator(bestBidOrder), false);
    }

    @Override
    public void copyBestPrices(final OrderCommand cmd) {
        cmd.setRiskPrices(bestAskOrder == null ? Long.MAX_VALUE : bestAskOrder.price,
                bestBidOrder == null ? 0 : bestBidOrder.price);
    }

    @Override
    public void fillAsks(final int size, L2MarketData data) {
        data.askSize = 0;
        askPriceBuckets.forEach((p, bucket) -> {
            final int i = data.askSize++;
            data.askPrices[i] = bucket.tail.price;
            data.askVolumes[i] = bucket.volume;
            data.askOrders[i] = bucket.numOrders;
        }, size);
    }

    @Override
    public void fillBids(final int size, L2MarketData data) {
        data.bidSize = 0;
        bidPriceBuckets.forEachDesc((p, bucket) -> {
            final int i = data.bidSize++;
            data.bidPrices[i] = bucket.tail.price;
            data.bidVolumes[i] = bucket.volume;
            data.bidOrders[i] = bucket.numOrders;
        }, size);
    }

    @Override
    public int getTotalAskBuckets(final int limit) {
        return Math.min(askPriceBuckets.size(), limit);
    }

    @Override
    public int getTotalBidBuckets(final int limit) {
        return Math.min(bidPriceBuckets.size(), limit);
    }

    @Override
    public void writeMarshallable(BytesOut bytes) {
        bytes.writeByte(getImplementationType().getCode());
        symbolSpec.writeMarshallable(bytes);
        bytes.writeInt(Math.toIntExact(orderIdIndex.size()));
        askOrdersStream(true).forEach(order -> order.writeMarshallable(bytes));
        bidOrdersStream(true).forEach(order -> order.writeMarshallable(bytes));
    }


    public static final class DirectOrder implements WriteBytesMarshallable, IOrder {

        // order UUID halves
        public long orderIdHi;
        public long orderIdLo;

        public long price;

        public long size;

        public long filled;

        // new orders - reserved price for fast moves of GTC bid orders in exchange mode
        public long reserveBidPrice;

        // required for PLACE_ORDER only;
        public OrderAction action;

        // user UUID halves
        public long uidHi;
        public long uidLo;

        public long timestamp;

        // exchange time when the order expires (nanoseconds since the Unix epoch), 0 - never
        public long expireAt;

        // fee overrides, null for symbol fees; a reference instead of two longs keeps the object smaller
        public OrderFees fees;

        // fast orders structure

        Bucket parent;

        // next order (towards the matching direction, price grows for asks)
        DirectOrder next;

        // previous order (to the tail of the queue, lower priority and worst price, towards the matching direction)
        DirectOrder prev;


        // public int userCookie;

        public DirectOrder(BytesIn bytes) {


            this.orderIdHi = bytes.readLong(); // orderId
            this.orderIdLo = bytes.readLong();
            this.price = bytes.readLong();  // price
            this.size = bytes.readLong(); // size
            this.filled = bytes.readLong(); // filled
            this.reserveBidPrice = bytes.readLong(); // price2
            final byte actionAndFlags = bytes.readByte();
            this.action = OrderAction.of((byte) (actionAndFlags & ~(Order.FEE_OVERRIDES_FLAG | Order.EXPIRE_AT_FLAG)));
            this.uidHi = bytes.readLong(); // uid
            this.uidLo = bytes.readLong();
            if ((actionAndFlags & Order.FEE_OVERRIDES_FLAG) != 0) {
                final long takerFee = bytes.readLong();
                final long makerFee = bytes.readLong();
                this.fees = OrderFees.of(takerFee, makerFee);
            }
            if ((actionAndFlags & Order.EXPIRE_AT_FLAG) != 0) {
                this.expireAt = bytes.readLong();
            }
            this.timestamp = bytes.readLong(); // timestamp
            // this.userCookie = bytes.readInt();  // userCookie
        }

        @Override
        public void writeMarshallable(BytesOut bytes) {
            Order.writeOrder(this, bytes);
        }

        @Override
        public String toString() {
            return "[" + new UUID(orderIdHi, orderIdLo) + " " + (action == OrderAction.ASK ? 'A' : 'B')
                    + price + ":" + size + "F" + filled
                    // + " C" + userCookie
                    + " U" + new UUID(uidHi, uidLo) + " fX" + getOrderTakerFee() + " fY" + getOrderMakerFee()
                    + (expireAt != 0L ? " E" + expireAt : "") + "]";
        }

        @Override
        public int hashCode() {
            return Order.hashOrder(this);
        }


        /**
         * timestamp is not included into hashCode() and equals() for repeatable results
         */
        @Override
        public boolean equals(Object o) {
            if (o == this) return true;
            if (o == null) return false;
            if (!(o instanceof DirectOrder)) return false;

            DirectOrder other = (DirectOrder) o;

            // ignore userCookie && timestamp
            return orderIdHi == other.orderIdHi
                    && orderIdLo == other.orderIdLo
                    && action == other.action
                    && price == other.price
                    && size == other.size
                    && reserveBidPrice == other.reserveBidPrice
                    && filled == other.filled
                    && uidHi == other.uidHi
                    && uidLo == other.uidLo
                    && getOrderTakerFee() == other.getOrderTakerFee()
                    && getOrderMakerFee() == other.getOrderMakerFee()
                    && expireAt == other.expireAt;
        }

        @Override
        public int stateHash() {
            return hashCode();
        }

        public DirectOrder() {
        }

        public DirectOrder(
                long orderIdHi,
                long orderIdLo,
                long price,
                long size,
                long filled,
                long reserveBidPrice,
                OrderAction action,
                long uidHi,
                long uidLo,
                long orderTakerFee,
                long orderMakerFee,
                long timestamp,
                Bucket parent,
                DirectOrder next,
                DirectOrder prev) {
            this.orderIdHi = orderIdHi;
            this.orderIdLo = orderIdLo;
            this.price = price;
            this.size = size;
            this.filled = filled;
            this.reserveBidPrice = reserveBidPrice;
            this.action = action;
            this.uidHi = uidHi;
            this.uidLo = uidLo;
            this.fees = OrderFees.of(orderTakerFee, orderMakerFee);
            this.timestamp = timestamp;
            this.parent = parent;
            this.next = next;
            this.prev = prev;
        }

        public static OrderBookDirectImpl.DirectOrder.DirectOrderBuilder builder() {
            return new OrderBookDirectImpl.DirectOrder.DirectOrderBuilder();
        }

        @Override
        public long getOrderIdHi() {
            return this.orderIdHi;
        }

        @Override
        public long getOrderIdLo() {
            return this.orderIdLo;
        }

        public long getPrice() {
            return this.price;
        }

        public long getSize() {
            return this.size;
        }

        public long getFilled() {
            return this.filled;
        }

        public long getReserveBidPrice() {
            return this.reserveBidPrice;
        }

        public OrderAction getAction() {
            return this.action;
        }

        @Override
        public long getUidHi() {
            return this.uidHi;
        }

        @Override
        public long getUidLo() {
            return this.uidLo;
        }

        @Override
        public long getOrderTakerFee() {
            return OrderFees.takerFee(fees);
        }

        @Override
        public long getOrderMakerFee() {
            return OrderFees.makerFee(fees);
        }

        @Override
        public OrderFees getOrderFees() {
            return fees;
        }

        public long getTimestamp() {
            return this.timestamp;
        }

        @Override
        public long getExpireAt() {
            return this.expireAt;
        }

        public static class DirectOrderBuilder {
            private long orderIdHi;
            private long orderIdLo;
            private long price;
            private long size;
            private long filled;
            private long reserveBidPrice;
            private OrderAction action;
            private long uidHi;
            private long uidLo;
            private long orderTakerFee = -1;
            private long orderMakerFee = -1;
            private long timestamp;
            private long expireAt;
            private Bucket parent;
            private DirectOrder next;
            private DirectOrder prev;

            DirectOrderBuilder() {
            }

            public OrderBookDirectImpl.DirectOrder.DirectOrderBuilder orderId(UUID orderId) {
                this.orderIdHi = orderId.getMostSignificantBits();
                this.orderIdLo = orderId.getLeastSignificantBits();
                return this;
            }

            public OrderBookDirectImpl.DirectOrder.DirectOrderBuilder price(long price) {
                this.price = price;
                return this;
            }

            public OrderBookDirectImpl.DirectOrder.DirectOrderBuilder size(long size) {
                this.size = size;
                return this;
            }

            public OrderBookDirectImpl.DirectOrder.DirectOrderBuilder filled(long filled) {
                this.filled = filled;
                return this;
            }

            public OrderBookDirectImpl.DirectOrder.DirectOrderBuilder reserveBidPrice(long reserveBidPrice) {
                this.reserveBidPrice = reserveBidPrice;
                return this;
            }

            public OrderBookDirectImpl.DirectOrder.DirectOrderBuilder action(OrderAction action) {
                this.action = action;
                return this;
            }

            public OrderBookDirectImpl.DirectOrder.DirectOrderBuilder uid(UUID uid) {
                this.uidHi = uid.getMostSignificantBits();
                this.uidLo = uid.getLeastSignificantBits();
                return this;
            }

            public DirectOrderBuilder orderTakerFee(long orderTakerFee) {
                this.orderTakerFee = orderTakerFee;
                return this;
            }

            public DirectOrderBuilder orderMakerFee(long orderMakerFee) {
                this.orderMakerFee = orderMakerFee;
                return this;
            }

            public OrderBookDirectImpl.DirectOrder.DirectOrderBuilder timestamp(long timestamp) {
                this.timestamp = timestamp;
                return this;
            }

            public OrderBookDirectImpl.DirectOrder.DirectOrderBuilder expireAt(long expireAt) {
                this.expireAt = expireAt;
                return this;
            }

            public OrderBookDirectImpl.DirectOrder.DirectOrderBuilder parent(Bucket parent) {
                this.parent = parent;
                return this;
            }

            public OrderBookDirectImpl.DirectOrder.DirectOrderBuilder next(DirectOrder next) {
                this.next = next;
                return this;
            }

            public OrderBookDirectImpl.DirectOrder.DirectOrderBuilder prev(DirectOrder prev) {
                this.prev = prev;
                return this;
            }

            public OrderBookDirectImpl.DirectOrder build() {
                final DirectOrder order = new DirectOrder(orderIdHi, orderIdLo, price, size, filled, reserveBidPrice, action,
                        uidHi, uidLo, orderTakerFee, orderMakerFee, timestamp, parent, next, prev);
                order.expireAt = expireAt;
                return order;
            }

            @Override
            public String toString() {
                return "OrderBookDirectImpl.DirectOrder.DirectOrderBuilder(orderId=" + new UUID(this.orderIdHi, this.orderIdLo)
                        + ", price=" + this.price
                        + ", size=" + this.size
                        + ", filled=" + this.filled
                        + ", reserveBidPrice=" + this.reserveBidPrice
                        + ", action=" + this.action
                        + ", uid=" + new UUID(this.uidHi, this.uidLo)
                        + ", orderTakerFee=" + this.orderTakerFee
                        + ", orderMakerFee=" + this.orderMakerFee
                        + ", timestamp=" + this.timestamp
                        + ", parent=" + this.parent
                        + ", next=" + this.next
                        + ", prev=" + this.prev + ")";
            }
        }
    }

    private static class Bucket {
        long volume;
        int numOrders;
        DirectOrder tail;

        @Override
        public String toString() {
            return "OrderBookDirectImpl.Bucket(volume=" + this.volume
                    + ", numOrders=" + this.numOrders
                    + ", tail=" + this.tail + ")";
        }
    }
}
