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

import java.util.UUID;

public interface IOrder extends StateHash {

    long getPrice();

    long getSize();

    long getFilled();

    // user UUID halves
    long getUidHi();

    long getUidLo();

    // allocates; for reports and logs
    default UUID getUid() {
        return new UUID(getUidHi(), getUidLo());
    }

    OrderAction getAction();

    // order UUID halves
    long getOrderIdHi();

    long getOrderIdLo();

    // allocates; for reports and logs
    default UUID getOrderId() {
        return new UUID(getOrderIdHi(), getOrderIdLo());
    }

    long getTimestamp();

    /**
     * @return exchange time (nanoseconds since the Unix epoch) when a GTC order expires, 0 - never
     */
    default long getExpireAt() {
        return 0L;
    }

    /**
     * An order with {@code expireAt} is valid while the exchange time is earlier than it.
     *
     * @param expireAt expiration time, 0 - never
     * @param nowNs    exchange time of the command
     * @return true if the order has expired
     */
    static boolean isExpired(final long expireAt, final long nowNs) {
        return expireAt != 0L && expireAt <= nowNs;
    }

    long getReserveBidPrice();

    default long getOrderTakerFee() {
        return -1;
    }

    default long getOrderMakerFee() {
        return -1;
    }

    /**
     * @return fee overrides, null when the order uses symbol fees
     */
    default OrderFees getOrderFees() {
        return OrderFees.of(getOrderTakerFee(), getOrderMakerFee());
    }

}
