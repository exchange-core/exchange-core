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

import exchange.core2.core.common.IOrder;
import exchange.core2.core.common.MatcherEventType;
import exchange.core2.core.common.MatcherTradeEvent;
import exchange.core2.core.common.cmd.OrderCommand;
import exchange.core2.core.utils.SerializationUtils;
import net.openhft.chronicle.bytes.NativeBytes;
import net.openhft.chronicle.wire.Wire;

import java.util.*;
import java.util.function.Supplier;

import static exchange.core2.core.ExchangeCore.EVENTS_POOLING;

public final class OrderBookEventsHelper {

    public static final OrderBookEventsHelper NON_POOLED_EVENTS_HELPER = new OrderBookEventsHelper(MatcherTradeEvent::new);

    private final Supplier<MatcherTradeEvent> eventChainsSupplier;

    private MatcherTradeEvent eventsChainHead;

    public MatcherTradeEvent sendTradeEvent(final IOrder matchingOrder,
                                            final boolean makerCompleted,
                                            final boolean takerCompleted,
                                            final long size,
                                            final long bidderHoldPrice) {
        //final long takerOrderTimestamp

//        log.debug("** sendTradeEvent: active id:{} matched id:{}", activeOrder.orderId, matchingOrder.orderId);
//        log.debug("** sendTradeEvent: price:{} v:{}", price, v);

        final MatcherTradeEvent event = newMatcherEvent();

        event.eventType = MatcherEventType.TRADE;
        event.section = 0;

        event.activeOrderCompleted = takerCompleted;

        event.matchedOrderIdHi = matchingOrder.getOrderIdHi();
        event.matchedOrderIdLo = matchingOrder.getOrderIdLo();
        event.matchedOrderUidHi = matchingOrder.getUidHi();
        event.matchedOrderUidLo = matchingOrder.getUidLo();

        event.matchedOrderFees = matchingOrder.getOrderFees();
        event.matchedOrderCompleted = makerCompleted;

        event.price = matchingOrder.getPrice();
        event.size = size;

        // set order reserved price for correct released EBids
        event.bidderHoldPrice = bidderHoldPrice;

        return event;

    }

    /**
     * A resting order had expired and is removed by matching. The event carries everything its owner needs to release
     * the hold: the order's side is opposite to the action of the command.
     */
    public MatcherTradeEvent sendExpireEvent(final IOrder order, final long unmatchedSize) {
        final MatcherTradeEvent event = newMatcherEvent();
        event.eventType = MatcherEventType.EXPIRE;
        event.section = 0;
        event.activeOrderCompleted = false;
        event.matchedOrderIdHi = order.getOrderIdHi();
        event.matchedOrderIdLo = order.getOrderIdLo();
        event.matchedOrderUidHi = order.getUidHi();
        event.matchedOrderUidLo = order.getUidLo();
        event.matchedOrderFees = order.getOrderFees();
        event.matchedOrderCompleted = true;
        event.price = order.getPrice();
        event.size = unmatchedSize;
        event.bidderHoldPrice = order.getReserveBidPrice();
        return event;
    }

    public MatcherTradeEvent sendReduceEvent(final IOrder order, final long reduceSize, final boolean completed) {
//        log.debug("Cancel ");
        final MatcherTradeEvent event = newMatcherEvent();
        event.eventType = MatcherEventType.REDUCE;
        event.section = 0;
        event.activeOrderCompleted = completed;
//        event.activeOrderSeq = order.seq;
        event.matchedOrderIdHi = 0;
        event.matchedOrderIdLo = 0;
        event.matchedOrderCompleted = false;
        event.price = order.getPrice();
//        event.size = order.getSize() - order.getFilled();
        event.size = reduceSize;

        event.bidderHoldPrice = order.getReserveBidPrice(); // set order reserved price for correct released EBids

        return event;
    }

    public void attachRejectEvent(final OrderCommand cmd, final long rejectedSize) {

//        log.debug("Rejected {}", cmd.orderId);
//        log.debug("\n{}", getL2MarketDataSnapshot(10).dumpOrderBook());

        final MatcherTradeEvent event = newMatcherEvent();

        event.eventType = MatcherEventType.REJECT;

        event.section = 0;

        event.activeOrderCompleted = true;
//        event.activeOrderSeq = cmd.seq;

        event.matchedOrderIdHi = 0;
        event.matchedOrderIdLo = 0;
        event.matchedOrderCompleted = false;

        event.price = cmd.price;
        event.size = rejectedSize;

        event.bidderHoldPrice = cmd.reserveBidPrice; // set command reserved price for correct released EBids

        // insert event
        event.nextEvent = cmd.matcherEvent;
        cmd.matcherEvent = event;
    }

    /**
     * For a taker matched up to less than its size, with a reject for the rest to follow: the last trade must not
     * report the taker as completed, as with IOC, where the reject completes it.
     */
    public static void markLastTradeTakerNotCompleted(final OrderCommand cmd) {
        MatcherTradeEvent lastTrade = cmd.matcherEvent;
        if (lastTrade == null) {
            return;
        }
        while (lastTrade.nextEvent != null) {
            lastTrade = lastTrade.nextEvent;
        }
        lastTrade.activeOrderCompleted = false;
    }

    // a binary event carries seven longs: the two halves of matchedOrderId and of matchedOrderUid, price, size, bidderHoldPrice
    private static final int LONGS_PER_BINARY_EVENT = 7;

    public MatcherTradeEvent createBinaryEventsChain(final long timestamp,
                                                     final int section,
                                                     final NativeBytes<Void> bytes) {

        long[] dataArray = SerializationUtils.bytesToLongArray(bytes, LONGS_PER_BINARY_EVENT);

        MatcherTradeEvent firstEvent = null;
        MatcherTradeEvent lastEvent = null;
        for (int i = 0; i < dataArray.length; i += LONGS_PER_BINARY_EVENT) {

            final MatcherTradeEvent event = newMatcherEvent();

            event.eventType = MatcherEventType.BINARY_EVENT;

            event.section = section;
            event.matchedOrderIdHi = dataArray[i];
            event.matchedOrderIdLo = dataArray[i + 1];
            event.matchedOrderUidHi = dataArray[i + 2];
            event.matchedOrderUidLo = dataArray[i + 3];
            event.price = dataArray[i + 4];
            event.size = dataArray[i + 5];
            event.bidderHoldPrice = dataArray[i + 6];

            event.nextEvent = null;

//            log.debug("BIN EVENT: {}", event);

            // attach in direct order
            if (firstEvent == null) {
                firstEvent = event;
            } else {
                lastEvent.nextEvent = event;
            }
            lastEvent = event;
        }

        return firstEvent;
    }


    public static NavigableMap<Integer, Wire> deserializeEvents(final OrderCommand cmd) {

        final Map<Integer, List<MatcherTradeEvent>> sections = new HashMap<>();
        cmd.processMatcherEvents(evt -> sections.computeIfAbsent(evt.section, k -> new ArrayList<>()).add(evt));

        NavigableMap<Integer, Wire> result = new TreeMap<>();

        sections.forEach((section, events) -> {
            final long[] dataArray = new long[events.size() * LONGS_PER_BINARY_EVENT];
            int offset = 0;
            for (final MatcherTradeEvent event : events) {
                dataArray[offset++] = event.matchedOrderIdHi;
                dataArray[offset++] = event.matchedOrderIdLo;
                dataArray[offset++] = event.matchedOrderUidHi;
                dataArray[offset++] = event.matchedOrderUidLo;
                dataArray[offset++] = event.price;
                dataArray[offset++] = event.size;
                dataArray[offset++] = event.bidderHoldPrice;
            }
            result.put(section, SerializationUtils.longsToWire(dataArray));
        });


        return result;
    }

    private MatcherTradeEvent newMatcherEvent() {

        if (EVENTS_POOLING) {
            if (eventsChainHead == null) {
                eventsChainHead = eventChainsSupplier.get();
//            log.debug("UPDATED HEAD size={}", eventsChainHead == null ? 0 : eventsChainHead.getChainSize());
            }
            final MatcherTradeEvent res = eventsChainHead;
            eventsChainHead = eventsChainHead.nextEvent;
            return res;
        } else {
            return new MatcherTradeEvent();
        }
    }


    public OrderBookEventsHelper(Supplier<MatcherTradeEvent> eventChainsSupplier) {
        this.eventChainsSupplier = eventChainsSupplier;
    }
}
