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

import net.openhft.chronicle.bytes.BytesIn;
import net.openhft.chronicle.bytes.BytesOut;
import net.openhft.chronicle.bytes.WriteBytesMarshallable;

import java.util.Objects;
import java.util.UUID;

/**
 * Extending OrderCommand allows to avoid creating new objects
 * for instantly matching orders (MARKET or marketable LIMIT orders)
 * as well as use same code for matching moved orders
 * <p>
 * No external references allowed to such object - order objects only live inside OrderBook.
 */
public final class Order implements WriteBytesMarshallable, IOrder {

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

    public long orderTakerFee = -1;

    public long orderMakerFee = -1;

    public long timestamp;

    // exchange time when the order expires (nanoseconds since the Unix epoch), 0 - never
    public long expireAt;

//    public int userCookie;

    // The existing action is 0 or 1. Default-fee orders retain the original format.
    public static final int FEE_OVERRIDES_FLAG = 2;
    // Orders without expiration retain the original format.
    public static final int EXPIRE_AT_FLAG = 4;

    public Order(UUID orderId, long price, long size, long filled, long reserveBidPrice,
                 OrderAction action, UUID uid, long timestamp) {
        this(orderId.getMostSignificantBits(), orderId.getLeastSignificantBits(), price, size, filled, reserveBidPrice, action,
                uid.getMostSignificantBits(), uid.getLeastSignificantBits(), -1, -1, timestamp);
    }

    public Order(BytesIn bytes) {


        this.orderIdHi = bytes.readLong(); // orderId
        this.orderIdLo = bytes.readLong();
        this.price = bytes.readLong();  // price
        this.size = bytes.readLong(); // size
        this.filled = bytes.readLong(); // filled
        this.reserveBidPrice = bytes.readLong(); // price2
        final byte actionAndFlags = bytes.readByte();
        this.action = OrderAction.of((byte) (actionAndFlags & ~(FEE_OVERRIDES_FLAG | EXPIRE_AT_FLAG)));
        this.uidHi = bytes.readLong(); // uid
        this.uidLo = bytes.readLong();
        final boolean hasFees = (actionAndFlags & FEE_OVERRIDES_FLAG) != 0;
        this.orderTakerFee = hasFees ? bytes.readLong() : -1;
        this.orderMakerFee = hasFees ? bytes.readLong() : -1;
        this.expireAt = (actionAndFlags & EXPIRE_AT_FLAG) != 0 ? bytes.readLong() : 0L;
        this.timestamp = bytes.readLong(); // timestamp
//        this.userCookie = bytes.readInt();  // userCookie

    }

    @Override
    public void writeMarshallable(BytesOut bytes) {
        writeOrder(this, bytes);
    }

    public static void writeOrder(IOrder order, BytesOut bytes) {
        final boolean hasFees = order.getOrderTakerFee() != -1 || order.getOrderMakerFee() != -1;
        final long expireAt = order.getExpireAt();
        bytes.writeLong(order.getOrderIdHi());
        bytes.writeLong(order.getOrderIdLo());
        bytes.writeLong(order.getPrice());
        bytes.writeLong(order.getSize());
        bytes.writeLong(order.getFilled());
        bytes.writeLong(order.getReserveBidPrice());
        bytes.writeByte((byte) (order.getAction().getCode()
                | (hasFees ? FEE_OVERRIDES_FLAG : 0)
                | (expireAt != 0L ? EXPIRE_AT_FLAG : 0)));
        bytes.writeLong(order.getUidHi());
        bytes.writeLong(order.getUidLo());
        if (hasFees) {
            bytes.writeLong(order.getOrderTakerFee());
            bytes.writeLong(order.getOrderMakerFee());
        }
        if (expireAt != 0L) {
            bytes.writeLong(expireAt);
        }
        bytes.writeLong(order.getTimestamp());
    }

    @Override
    public String toString() {
        return "[" + new UUID(orderIdHi, orderIdLo) + " " + (action == OrderAction.ASK ? 'A' : 'B')
                + price + ":" + size + "F" + filled
                // + " C" + userCookie
                + " U" + new UUID(uidHi, uidLo) + "]";
    }

    @Override
    public int hashCode() {
        return hashOrder(this);
    }


    public static int hashOrder(IOrder order) {
        final OrderAction action = order.getAction();
        final int actionCode = action == null ? -1 : action.getCode();
        final int base = Objects.hash(order.getOrderIdHi(), order.getOrderIdLo(), actionCode, order.getPrice(),
                order.getSize(), order.getReserveBidPrice(), order.getFilled(), order.getUidHi(), order.getUidLo());
        final int withFees = order.getOrderTakerFee() == -1 && order.getOrderMakerFee() == -1
                ? base
                : Objects.hash(base, order.getOrderTakerFee(), order.getOrderMakerFee());
        return order.getExpireAt() == 0L ? withFees : Objects.hash(withFees, order.getExpireAt());
    }

    /**
     * timestamp is not included into hashCode() and equals() for repeatable results
     */
    @Override
    public boolean equals(Object o) {
        if (o == this) return true;
        if (o == null) return false;
        if (!(o instanceof Order)) return false;

        Order other = (Order) o;

        // ignore timestamp and userCookie
        return orderIdHi == other.orderIdHi
                && orderIdLo == other.orderIdLo
                && action == other.action
                && price == other.price
                && size == other.size
                && reserveBidPrice == other.reserveBidPrice
                && filled == other.filled
                && uidHi == other.uidHi
                && uidLo == other.uidLo
                && orderTakerFee == other.orderTakerFee
                && orderMakerFee == other.orderMakerFee
                && expireAt == other.expireAt;
    }

    @Override
    public int stateHash() {
        return hashCode();
    }

    public Order() {
    }

    public Order(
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
            long timestamp) {
        this.orderIdHi = orderIdHi;
        this.orderIdLo = orderIdLo;
        this.price = price;
        this.size = size;
        this.filled = filled;
        this.reserveBidPrice = reserveBidPrice;
        this.action = action;
        this.uidHi = uidHi;
        this.uidLo = uidLo;
        this.orderTakerFee = orderTakerFee;
        this.orderMakerFee = orderMakerFee;
        this.timestamp = timestamp;
    }

    public static OrderBuilder builder() {
        return new OrderBuilder();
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
        return orderTakerFee;
    }

    @Override
    public long getOrderMakerFee() {
        return orderMakerFee;
    }

    public long getTimestamp() {
        return this.timestamp;
    }

    @Override
    public long getExpireAt() {
        return this.expireAt;
    }

    public static class OrderBuilder {
        private long orderIdHi;
        private long orderIdLo;
        private long price;
        private long size;
        private long filled;
        private long reserveBidPrice;
        private OrderAction action;
        private long uidHi;
        private long uidLo;
        private long orderTakerFee;
        private long orderMakerFee;
        private long timestamp;
        private long expireAt;

        OrderBuilder() {
        }

        public OrderBuilder orderId(long orderIdHi, long orderIdLo) {
            this.orderIdHi = orderIdHi;
            this.orderIdLo = orderIdLo;
            return this;
        }

        public OrderBuilder orderId(UUID orderId) {
            this.orderIdHi = orderId.getMostSignificantBits();
            this.orderIdLo = orderId.getLeastSignificantBits();
            return this;
        }

        public OrderBuilder price(long price) {
            this.price = price;
            return this;
        }

        public OrderBuilder size(long size) {
            this.size = size;
            return this;
        }

        public OrderBuilder filled(long filled) {
            this.filled = filled;
            return this;
        }

        public OrderBuilder reserveBidPrice(long reserveBidPrice) {
            this.reserveBidPrice = reserveBidPrice;
            return this;
        }

        public OrderBuilder action(OrderAction action) {
            this.action = action;
            return this;
        }

        public OrderBuilder uid(long uidHi, long uidLo) {
            this.uidHi = uidHi;
            this.uidLo = uidLo;
            return this;
        }

        public OrderBuilder uid(UUID uid) {
            this.uidHi = uid.getMostSignificantBits();
            this.uidLo = uid.getLeastSignificantBits();
            return this;
        }

        public OrderBuilder orderTakerFee(long orderTakerFee) {
            this.orderTakerFee = orderTakerFee;
            return this;
        }

        public OrderBuilder orderMakerFee(long orderMakerFee) {
            this.orderMakerFee = orderMakerFee;
            return this;
        }

        public OrderBuilder timestamp(long timestamp) {
            this.timestamp = timestamp;
            return this;
        }

        public OrderBuilder expireAt(long expireAt) {
            this.expireAt = expireAt;
            return this;
        }

        public Order build() {
            final Order order = new Order(
                    this.orderIdHi,
                    this.orderIdLo,
                    this.price,
                    this.size,
                    this.filled,
                    this.reserveBidPrice,
                    this.action,
                    this.uidHi,
                    this.uidLo,
                    this.orderTakerFee,
                    this.orderMakerFee,
                    this.timestamp);
            order.expireAt = this.expireAt;
            return order;
        }

        @Override
        public String toString() {
            return "Order.OrderBuilder(orderId=" + new UUID(this.orderIdHi, this.orderIdLo)
                    + ", price=" + this.price
                    + ", size=" + this.size
                    + ", filled=" + this.filled
                    + ", reserveBidPrice=" + this.reserveBidPrice
                    + ", action=" + this.action
                    + ", uid=" + new UUID(this.uidHi, this.uidLo)
                    + ", orderTakerFee=" + this.orderTakerFee
                    + ", orderMakerFee=" + this.orderMakerFee
                    + ", timestamp=" + this.timestamp
                    + ", expireAt=" + this.expireAt + ")";
        }
    }
}
