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
package exchange.core2.core.common;

import org.jetbrains.annotations.NotNull;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.UUID;

// TODO move activeOrderCompleted, eventType, section into the order?
// TODO REDUCE needs remaining size (can write into size), bidderHoldPrice - can write into price
// TODO REJECT needs remaining size (can not write into size),

public final class MatcherTradeEvent {

    public MatcherEventType eventType; // TRADE, REDUCE, REJECT (rare), EXPIRE or BINARY_EVENT (reports data)

    public int section;

    // TODO join (requires 11+ bits)
    // false, except when activeOrder is completely filled, removed or rejected
    // it is always true for REJECT event
    // it is true for REDUCE event if reduce was triggered by COMMAND
    public boolean activeOrderCompleted;

    // maker (for TRADE and EXPIRE event types only)
    // matched order UUID halves
    public long matchedOrderIdHi;
    public long matchedOrderIdLo;
    // user UUID halves of the matched order, 0 for rejection
    public long matchedOrderUidHi;
    public long matchedOrderUidLo;
    public boolean matchedOrderCompleted; // false, except when matchedOrder is completely filled

    // actual price of the deal (from maker order), 0 for rejection (price can be take from original order)
    public long price;

    // TRADE - trade size
    // REDUCE - effective reduce size of REDUCE command, or not filled size for CANCEL command
    // REJECT - unmatched size of rejected order
    // EXPIRE - unmatched size of the expired maker order
    public long size;

    //public long timestamp; // same as activeOrder related event timestamp

    // frozen price from BID order owner (depends on activeOrderAction)
    public long bidderHoldPrice;

    // fee overrides of the maker order (for TRADE and EXPIRE event types only), null for symbol fees;
    // a reference instead of two longs keeps the event smaller
    public OrderFees matchedOrderFees;

    // reference to next event in chain
    public MatcherTradeEvent nextEvent;


    // allocates; for reports, logs and tests
    public UUID getMatchedOrderId() {
        return new UUID(matchedOrderIdHi, matchedOrderIdLo);
    }

    // allocates; for reports, logs and tests
    public UUID getMatchedOrderUid() {
        return new UUID(matchedOrderUidHi, matchedOrderUidLo);
    }

    // Copies a single event.
    public MatcherTradeEvent copy() {
        MatcherTradeEvent evt = new MatcherTradeEvent();
        evt.eventType = this.eventType;
        evt.section = this.section;
        evt.activeOrderCompleted = this.activeOrderCompleted;
        evt.matchedOrderIdHi = this.matchedOrderIdHi;
        evt.matchedOrderIdLo = this.matchedOrderIdLo;
        evt.matchedOrderUidHi = this.matchedOrderUidHi;
        evt.matchedOrderUidLo = this.matchedOrderUidLo;
        evt.matchedOrderCompleted = this.matchedOrderCompleted;
        evt.price = this.price;
        evt.size = this.size;
//        evt.timestamp = this.timestamp;
        evt.bidderHoldPrice = this.bidderHoldPrice;
        evt.matchedOrderFees = this.matchedOrderFees;
        return evt;
    }

    // taker fee override of the maker order (part of its bid hold), -1 for the symbol fee
    public long getMatchedOrderTakerFee() {
        return OrderFees.takerFee(matchedOrderFees);
    }

    // maker fee override of the maker order, -1 for the symbol fee
    public long getMatchedOrderMakerFee() {
        return OrderFees.makerFee(matchedOrderFees);
    }

    // testing only
    public MatcherTradeEvent findTail() {
        MatcherTradeEvent tail = this;
        while (tail.nextEvent != null) {
            tail = tail.nextEvent;
        }
        return tail;
    }

    public int getChainSize() {
        MatcherTradeEvent tail = this;
        int c = 1;
        while (tail.nextEvent != null) {
            tail = tail.nextEvent;
            c++;
        }
        return c;
    }

    @NotNull
    public static MatcherTradeEvent createEventChain(int chainLength) {
        final MatcherTradeEvent head = new MatcherTradeEvent();
        MatcherTradeEvent prev = head;
        for (int j = 1; j < chainLength; j++) {
            MatcherTradeEvent nextEvent = new MatcherTradeEvent();
            prev.nextEvent = nextEvent;
            prev = nextEvent;
        }
        return head;
    }


    // testing only
    public static List<MatcherTradeEvent> asList(MatcherTradeEvent next) {
        List<MatcherTradeEvent> list = new ArrayList<>();
        while (next != null) {
            list.add(next);
            next = next.nextEvent;
        }
        return list;
    }

    /**
     * Compare next events chain as well.
     */
    @Override
    public boolean equals(Object o) {
        if (!(o instanceof MatcherTradeEvent other)) return false;
        MatcherTradeEvent current = this;
        while (current != other) {
            if (current == null || other == null || !current.sameEvent(other)) return false;
            current = current.nextEvent;
            other = other.nextEvent;
        }
        return true;
    }

    private boolean sameEvent(MatcherTradeEvent other) {
        return eventType == other.eventType
                && section == other.section
                && activeOrderCompleted == other.activeOrderCompleted
                && matchedOrderIdHi == other.matchedOrderIdHi
                && matchedOrderIdLo == other.matchedOrderIdLo
                && matchedOrderUidHi == other.matchedOrderUidHi
                && matchedOrderUidLo == other.matchedOrderUidLo
                && matchedOrderCompleted == other.matchedOrderCompleted
                && price == other.price
                && size == other.size
                && bidderHoldPrice == other.bidderHoldPrice
                && Objects.equals(matchedOrderFees, other.matchedOrderFees);
    }

    /**
     * Includes chaining events
     */
    @Override
    public int hashCode() {
        int hash = 1;
        for (MatcherTradeEvent event = this; event != null; event = event.nextEvent) {
            hash = 31 * hash + event.eventHash();
        }
        return hash;
    }

    private int eventHash() {
        return Objects.hash(
                eventType,
                section,
                activeOrderCompleted,
                matchedOrderIdHi,
                matchedOrderIdLo,
                matchedOrderUidHi,
                matchedOrderUidLo,
                matchedOrderCompleted,
                price,
                size,
                bidderHoldPrice,
                matchedOrderFees);
    }


    @Override
    public String toString() {
        return "MatcherTradeEvent{" +
                "eventType=" + eventType +
                ", section=" + section +
                ", activeOrderCompleted=" + activeOrderCompleted +
                ", matchedOrderId=" + new UUID(matchedOrderIdHi, matchedOrderIdLo) +
                ", matchedOrderUid=" + new UUID(matchedOrderUidHi, matchedOrderUidLo) +
                ", matchedOrderCompleted=" + matchedOrderCompleted +
                ", price=" + price +
                ", size=" + size +
//                ", timestamp=" + timestamp +
                ", bidderHoldPrice=" + bidderHoldPrice +
                ", nextEvent=" + (nextEvent != null) +
                '}';
    }

    public MatcherTradeEvent(
            MatcherEventType eventType,
            int section,
            boolean activeOrderCompleted,
            long matchedOrderIdHi,
            long matchedOrderIdLo,
            long matchedOrderUidHi,
            long matchedOrderUidLo,
            boolean matchedOrderCompleted,
            long price,
            long size,
            long bidderHoldPrice,
            long matchedOrderTakerFee,
            long matchedOrderMakerFee,
            MatcherTradeEvent nextEvent) {
        this.eventType = eventType;
        this.section = section;
        this.activeOrderCompleted = activeOrderCompleted;
        this.matchedOrderIdHi = matchedOrderIdHi;
        this.matchedOrderIdLo = matchedOrderIdLo;
        this.matchedOrderUidHi = matchedOrderUidHi;
        this.matchedOrderUidLo = matchedOrderUidLo;
        this.matchedOrderCompleted = matchedOrderCompleted;
        this.price = price;
        this.size = size;
        this.bidderHoldPrice = bidderHoldPrice;
        this.matchedOrderFees = OrderFees.of(matchedOrderTakerFee, matchedOrderMakerFee);
        this.nextEvent = nextEvent;
    }

    public MatcherTradeEvent() {
    }

    public static MatcherTradeEventBuilder builder() {
        return new MatcherTradeEventBuilder();
    }

    public static class MatcherTradeEventBuilder {
        private MatcherEventType eventType;
        private int section;
        private boolean activeOrderCompleted;
        private long matchedOrderIdHi;
        private long matchedOrderIdLo;
        private long matchedOrderUidHi;
        private long matchedOrderUidLo;
        private boolean matchedOrderCompleted;
        private long price;
        private long size;
        private long bidderHoldPrice;
        private long matchedOrderTakerFee = -1;
        private long matchedOrderMakerFee = -1;
        private MatcherTradeEvent nextEvent;

        MatcherTradeEventBuilder() {
        }

        public MatcherTradeEventBuilder eventType(MatcherEventType eventType) {
            this.eventType = eventType;
            return this;
        }

        public MatcherTradeEventBuilder section(int section) {
            this.section = section;
            return this;
        }

        public MatcherTradeEventBuilder activeOrderCompleted(boolean activeOrderCompleted) {
            this.activeOrderCompleted = activeOrderCompleted;
            return this;
        }

        public MatcherTradeEventBuilder matchedOrderId(UUID matchedOrderId) {
            this.matchedOrderIdHi = matchedOrderId.getMostSignificantBits();
            this.matchedOrderIdLo = matchedOrderId.getLeastSignificantBits();
            return this;
        }

        public MatcherTradeEventBuilder matchedOrderUid(UUID matchedOrderUid) {
            this.matchedOrderUidHi = matchedOrderUid.getMostSignificantBits();
            this.matchedOrderUidLo = matchedOrderUid.getLeastSignificantBits();
            return this;
        }

        public MatcherTradeEventBuilder matchedOrderCompleted(boolean matchedOrderCompleted) {
            this.matchedOrderCompleted = matchedOrderCompleted;
            return this;
        }

        public MatcherTradeEventBuilder price(long price) {
            this.price = price;
            return this;
        }

        public MatcherTradeEventBuilder size(long size) {
            this.size = size;
            return this;
        }

        public MatcherTradeEventBuilder bidderHoldPrice(long bidderHoldPrice) {
            this.bidderHoldPrice = bidderHoldPrice;
            return this;
        }

        public MatcherTradeEventBuilder matchedOrderTakerFee(long matchedOrderTakerFee) {
            this.matchedOrderTakerFee = matchedOrderTakerFee;
            return this;
        }

        public MatcherTradeEventBuilder matchedOrderMakerFee(long matchedOrderMakerFee) {
            this.matchedOrderMakerFee = matchedOrderMakerFee;
            return this;
        }

        public MatcherTradeEventBuilder nextEvent(MatcherTradeEvent nextEvent) {
            this.nextEvent = nextEvent;
            return this;
        }

        public MatcherTradeEvent build() {
            return new MatcherTradeEvent(
                    this.eventType,
                    this.section,
                    this.activeOrderCompleted,
                    this.matchedOrderIdHi,
                    this.matchedOrderIdLo,
                    this.matchedOrderUidHi,
                    this.matchedOrderUidLo,
                    this.matchedOrderCompleted,
                    this.price,
                    this.size,
                    this.bidderHoldPrice,
                    this.matchedOrderTakerFee,
                    this.matchedOrderMakerFee,
                    this.nextEvent);
        }

        @Override
        public String toString() {
            return "MatcherTradeEvent.MatcherTradeEventBuilder(eventType=" + this.eventType
                    + ", section=" + this.section
                    + ", activeOrderCompleted=" + this.activeOrderCompleted
                    + ", matchedOrderId=" + new UUID(this.matchedOrderIdHi, this.matchedOrderIdLo)
                    + ", matchedOrderUid=" + new UUID(this.matchedOrderUidHi, this.matchedOrderUidLo)
                    + ", matchedOrderCompleted=" + this.matchedOrderCompleted
                    + ", price=" + this.price
                    + ", size=" + this.size
                    + ", bidderHoldPrice=" + this.bidderHoldPrice
                    + ", matchedOrderTakerFee=" + this.matchedOrderTakerFee
                    + ", matchedOrderMakerFee=" + this.matchedOrderMakerFee
                    + ", nextEvent=" + this.nextEvent + ")";
        }
    }
}
