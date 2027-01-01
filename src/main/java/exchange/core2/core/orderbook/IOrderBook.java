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

import exchange.core2.collections.objpool.ObjectsPool;
import exchange.core2.core.common.*;
import exchange.core2.core.common.cmd.CommandResultCode;
import exchange.core2.core.common.cmd.OrderCommand;
import exchange.core2.core.common.cmd.OrderCommandType;
import exchange.core2.core.common.config.LoggingConfiguration;
import exchange.core2.core.common.config.OrdersProcessingConfiguration;
import exchange.core2.core.utils.CoreArithmeticUtils;
import exchange.core2.core.utils.HashingUtils;
import net.openhft.chronicle.bytes.BytesIn;
import net.openhft.chronicle.bytes.WriteBytesMarshallable;

import java.util.Iterator;
import java.util.List;
import java.util.Objects;
import java.util.UUID;
import java.util.stream.Stream;

public interface IOrderBook extends WriteBytesMarshallable, StateHash {

    /**
     * Process new order.
     * Depending on price specified (whether the order is marketable),
     * order will be matched to existing opposite GTC orders from the order book.
     * In case of remaining volume (order was not matched completely):
     * IOC - reject it as partially filled.
     * GTC - place as a new limit order into th order book.
     * <p>
     * Rejection chain attached in case of error (to simplify risk handling)
     *
     * @param cmd - order to match/place
     */
    void newOrder(OrderCommand cmd);

    /**
     * Cancel order completely.
     * <p>
     * fills cmd.action  with original original order action
     *
     * @param cmd - order command
     * @return MATCHING_UNKNOWN_ORDER_ID if order was not found, otherwise SUCCESS
     */
    CommandResultCode cancelOrder(OrderCommand cmd);

    /**
     * Decrease the size of the order by specific number of lots
     * <p>
     * fills cmd.action  with original  order action
     *
     * @param cmd - order command
     * @return MATCHING_UNKNOWN_ORDER_ID if order was not found, otherwise SUCCESS
     */
    CommandResultCode reduceOrder(OrderCommand cmd);

    /**
     * Move an existing order to a new price.
     * <p>
     * The order is looked up by id and owner and checked for expiration first. An expired order is removed and
     * {@code MATCHING_ORDER_EXPIRED} is returned. For {@code CURRENCY_EXCHANGE_PAIR} symbols the new price is then
     * validated by {@link #validateMovePrice(CoreSymbolSpecification, IOrder, long)}:
     * <ul>
     *   <li>a negative price is rejected with {@code INVALID_PRICE_STEP};</li>
     *   <li>a bid price above the order's {@code reserveBidPrice} is rejected with
     *       {@code MATCHING_MOVE_FAILED_PRICE_OVER_RISK_LIMIT};</li>
     *   <li>an ask whose {@code price * quoteScaleK} is below the order's hold fee (the larger of its taker and
     *       maker fees) is rejected with {@code RISK_ASK_PRICE_LOWER_THAN_FEE}. In particular, a zero-price ask is
     *       rejected on an exchange symbol with positive fees, while zero fees allow it.</li>
     * </ul>
     * For non-exchange symbols ({@code FUTURES_CONTRACT}, {@code OPTION}) the price check always succeeds.
     * <p>
     * A zero or unchanged price is not a no-op. After price validation, the order is removed from its current level,
     * its price and timestamp are updated, and it is matched immediately as a taker at the new price (including
     * self-trade protection). A fully filled or rejected order is removed from the book; any remaining quantity is
     * inserted at the new price. Because insertion goes to the back of that price level, even a move to the same
     * price loses FIFO priority behind the existing orders there. A move to zero price, where accepted, similarly
     * matches and rests at price zero.
     * <p>
     * fills cmd.action with original order action
     *
     * @param cmd - order command
     * @return MATCHING_UNKNOWN_ORDER_ID if order was not found or belongs to another user,
     *         MATCHING_ORDER_EXPIRED if the order was expired (it is removed),
     *         a {@link #validateMovePrice} rejection code on exchange symbols, otherwise SUCCESS
     */
    CommandResultCode moveOrder(OrderCommand cmd);

    /**
     * Advances the instance-local L2 sequence after a command produced a delta and returns its predecessor.
     * Implementations that record L2 changes must start at -1 when a book is created or loaded from a snapshot.
     */
    default long advanceL2UpdateSeq(long seq) {
        throw new UnsupportedOperationException("Order book does not track L2 update sequences");
    }

    // testing only ?
    int getOrdersNum(OrderAction action);

    // testing only ?
    long getTotalOrdersVolume(OrderAction action);

    // testing only ?
    IOrder getOrderById(long orderIdHi, long orderIdLo);

    default IOrder getOrderById(UUID orderId) {
        return getOrderById(orderId.getMostSignificantBits(), orderId.getLeastSignificantBits());
    }

    // testing only - validateInternalState without changing state
    void validateInternalState();

    /**
     * @return actual implementation
     */
    OrderBookImplType getImplementationType();

    /**
     * Search for all orders for specified user.<p>
     * Slow, because order book do not maintain uid-to-order index.<p>
     * Produces garbage.<p>
     * Orders must be processed before doing any other mutable call.<p>
     *
     * Orders are returned in order id (UUID) order.<p>
     *
     * @param uidHi user UUID, most significant bits
     * @param uidLo user UUID, least significant bits
     * @return list of orders
     */
    List<Order> findUserOrders(long uidHi, long uidLo);

    default List<Order> findUserOrders(UUID uid) {
        return findUserOrders(uid.getMostSignificantBits(), uid.getLeastSignificantBits());
    }

    CoreSymbolSpecification getSymbolSpec();

    Stream<? extends IOrder> askOrdersStream(boolean sorted);

    Stream<? extends IOrder> bidOrdersStream(boolean sorted);

    /**
     * State hash for order books is implementation-agnostic
     * Look {@link IOrderBook#validateInternalState} for full internal state validation for de-serialized objects
     *
     * @return state hash code
     */
    @Override
    default int stateHash() {

        // log.debug("State hash of {}", orderBook.getClass().getSimpleName());
        // log.debug("  Ask orders stream: {}", orderBook.askOrdersStream(true).collect(Collectors.toList()));
        // log.debug("  Ask orders hash: {}", stateHashStream(orderBook.askOrdersStream(true)));
        // log.debug("  Bid orders stream: {}", orderBook.bidOrdersStream(true).collect(Collectors.toList()));
        // log.debug("  Bid orders hash: {}", stateHashStream(orderBook.bidOrdersStream(true)));
        // log.debug("  getSymbolSpec: {}", orderBook.getSymbolSpec());
        // log.debug("  getSymbolSpec hash: {}", orderBook.getSymbolSpec().stateHash());

        return Objects.hash(
                HashingUtils.stateHashStream(askOrdersStream(true)),
                HashingUtils.stateHashStream(bidOrdersStream(true)),
                getSymbolSpec().stateHash());
    }

    /**
     * Obtain current L2 Market Data snapshot
     *
     * @param size maximum depth per side, or a negative value for the full book
     * @return L2 Market Data snapshot
     */
    default L2MarketData getL2MarketDataSnapshot(final int size) {
        final int limit = size < 0 ? Integer.MAX_VALUE : size;
        final int asksSize = getTotalAskBuckets(limit);
        final int bidsSize = getTotalBidBuckets(limit);
        final L2MarketData data = new L2MarketData(asksSize, bidsSize);
        fillAsks(asksSize, data);
        fillBids(bidsSize, data);
        return data;
    }

    default L2MarketData getL2MarketDataSnapshot() {
        return getL2MarketDataSnapshot(Integer.MAX_VALUE);
    }

    /**
     * Request to publish L2 market data into outgoing disruptor message
     *
     * @param data - pre-allocated object from ring buffer
     */
    default void publishL2MarketDataSnapshot(L2MarketData data) {
        int size = L2MarketData.L2_SIZE;
        fillAsks(size, data);
        fillBids(size, data);
    }

    /** Built-in books override this to avoid allocating a snapshot for risk release. */
    default void copyBestPrices(final OrderCommand cmd) {
        cmd.setRiskPrices(getL2MarketDataSnapshot(1));
    }

    void fillAsks(int size, L2MarketData data);

    void fillBids(int size, L2MarketData data);

    int getTotalAskBuckets(int limit);

    int getTotalBidBuckets(int limit);


    static CommandResultCode processCommand(final IOrderBook orderBook, final OrderCommand cmd) {

        final OrderCommandType commandType = cmd.command;

        if (commandType == OrderCommandType.MOVE_ORDER) {

            return orderBook.moveOrder(cmd);

        } else if (commandType == OrderCommandType.CANCEL_ORDER) {

            return orderBook.cancelOrder(cmd);

        } else if (commandType == OrderCommandType.REDUCE_ORDER) {

            return orderBook.reduceOrder(cmd);

        } else if (commandType == OrderCommandType.PLACE_ORDER) {

            if (cmd.resultCode == CommandResultCode.VALID_FOR_MATCHING_ENGINE) {
                orderBook.newOrder(cmd);
                return CommandResultCode.SUCCESS;
            } else {
                return cmd.resultCode; // no change
            }

        } else if (commandType == OrderCommandType.ORDER_BOOK_REQUEST) {
            int size = (int) cmd.size;
            final L2MarketData snapshot = orderBook.getL2MarketDataSnapshot(size >= 0 ? size : Integer.MAX_VALUE);
            cmd.marketData = snapshot;
            // Keep the full command response consistent with the requested depth.
            cmd.price = snapshot.bestAskPrice();
            cmd.reserveBidPrice = snapshot.bestBidPrice();
            return CommandResultCode.SUCCESS;

        } else {
            return CommandResultCode.MATCHING_UNSUPPORTED_COMMAND;
        }

    }

    static IOrderBook create(BytesIn bytes, ObjectsPool objectsPool, OrderBookEventsHelper eventsHelper, LoggingConfiguration loggingCfg) {
        return create(bytes, objectsPool, eventsHelper, loggingCfg, OrdersProcessingConfiguration.DEFAULT);
    }

    static IOrderBook create(BytesIn bytes, ObjectsPool objectsPool, OrderBookEventsHelper eventsHelper, LoggingConfiguration loggingCfg, OrdersProcessingConfiguration ordersProcCfg) {
        switch (OrderBookImplType.of(bytes.readByte())) {
            case NAIVE:
                return new OrderBookNaiveImpl(bytes, loggingCfg, ordersProcCfg);
            case DIRECT:
                return new OrderBookDirectImpl(bytes, objectsPool, eventsHelper, loggingCfg, ordersProcCfg);
            default:
                throw new IllegalArgumentException();
        }
    }

    static CommandResultCode validateMovePrice(CoreSymbolSpecification spec, IOrder order, long price) {
        if (spec.type != SymbolType.CURRENCY_EXCHANGE_PAIR) {
            return CommandResultCode.SUCCESS;
        }
        if (price < 0) {
            return CommandResultCode.INVALID_PRICE_STEP;
        }
        if (order.getAction() == OrderAction.BID) {
            return price > order.getReserveBidPrice()
                    ? CommandResultCode.MATCHING_MOVE_FAILED_PRICE_OVER_RISK_LIMIT : CommandResultCode.SUCCESS;
        }
        try {
            final long fee = CoreArithmeticUtils.bidHoldFee(order.getOrderTakerFee(), order.getOrderMakerFee(), spec);
            return Math.multiplyExact(price, spec.quoteScaleK) < fee
                    ? CommandResultCode.RISK_ASK_PRICE_LOWER_THAN_FEE : CommandResultCode.SUCCESS;
        } catch (ArithmeticException overflow) {
            return CommandResultCode.INVALID_PRICE_STEP;
        }
    }

    // FOK must inspect liquidity in the same price/FIFO order as execution.
    static boolean canFillBudget(IOrderBook book, OrderCommand cmd,
                                 OrdersProcessingConfiguration.SelfTradeProtectionMode stpMode) {
        if (cmd.size <= 0) {
            return false;
        }

        final boolean buy = cmd.action == OrderAction.BID;
        final Iterator<? extends IOrder> makers =
                (buy ? book.askOrdersStream(true) : book.bidOrdersStream(true)).iterator();
        long remaining = cmd.size;
        long total = 0;
        try {
            while (makers.hasNext()) {
                final IOrder maker = makers.next();
                if (IOrder.isExpired(maker.getExpireAt(), cmd.timestamp)) {
                    // matching will remove it
                    continue;
                }
                if (stpMode == OrdersProcessingConfiguration.SelfTradeProtectionMode.CANCEL_NEWEST
                        && maker.getUidHi() == cmd.uidHi && maker.getUidLo() == cmd.uidLo) {
                    return false;
                }
                final long quantity = Math.min(remaining, maker.getSize() - maker.getFilled());
                total = Math.addExact(total, Math.multiplyExact(quantity, maker.getPrice()));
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

    static boolean canFill(IOrderBook book, OrderCommand cmd,
                           OrdersProcessingConfiguration.SelfTradeProtectionMode stpMode) {
        if (cmd.size <= 0) {
            return false;
        }

        final boolean buy = cmd.action == OrderAction.BID;
        final Iterator<? extends IOrder> makers =
                (buy ? book.askOrdersStream(true) : book.bidOrdersStream(true)).iterator();
        long remaining = cmd.size;

        while (makers.hasNext()) {
            final IOrder maker = makers.next();

            if (buy ? maker.getPrice() > cmd.price : maker.getPrice() < cmd.price) {
                return false;
            }

            if (IOrder.isExpired(maker.getExpireAt(), cmd.timestamp)) {
                // matching will remove it
                continue;
            }

            if (stpMode == OrdersProcessingConfiguration.SelfTradeProtectionMode.CANCEL_NEWEST
                    && maker.getUidHi() == cmd.uidHi && maker.getUidLo() == cmd.uidLo) {
                return false;
            }

            remaining -= Math.min(remaining, maker.getSize() - maker.getFilled());
            if (remaining == 0) {
                return true;
            }
        }
        return false;
    }

    /**
     * IOC_BUDGET: how many lots fill in execution order while the average price stays within price / size
     * (BID at most, ASK at least).
     * Stops at the first own order under CANCEL_NEWEST, as matching would. Expired orders do not count: matching removes them.
     */
    static long fillableBudgetLots(IOrderBook book, OrderCommand cmd,
                                   OrdersProcessingConfiguration.SelfTradeProtectionMode stpMode) {
        if (cmd.size <= 0) {
            return 0;
        }

        final boolean buy = cmd.action == OrderAction.BID;
        final Iterator<? extends IOrder> makers =
                (buy ? book.askOrdersStream(true) : book.bidOrdersStream(true)).iterator();
        long filled = 0;
        long total = 0;
        while (makers.hasNext()) {
            final IOrder maker = makers.next();
            if (IOrder.isExpired(maker.getExpireAt(), cmd.timestamp)) {
                // matching will remove it
                continue;
            }
            if (stpMode == OrdersProcessingConfiguration.SelfTradeProtectionMode.CANCEL_NEWEST
                    && maker.getUidHi() == cmd.uidHi && maker.getUidLo() == cmd.uidLo) {
                return filled;
            }

            final long makerPrice = maker.getPrice();
            final long available = maker.getSize() - maker.getFilled();
            final long taken = lotsThatFit(buy, cmd.price, cmd.size, total, filled, makerPrice,
                    Math.min(available, cmd.size - filled));
            total += taken * makerPrice; // lotsThatFit checked that this fits a long
            filled += taken;

            if (taken < available) {
                // lots left at this maker: the order is full or the next lot breaks the average
                return filled;
            }
        }
        return filled;
    }

    /**
     * IOC_BUDGET: the most lots at {@code p}, up to {@code cap}, that keep the average within price / size
     * (BID at most, ASK at least) after {@code filled} lots for {@code total}.
     * As k grows the answer only goes from "fits" to "does not fit" (each lot past the limit pulls the average
     * further away), so it checks {@code cap} first and otherwise searches for the last k that fits.
     */
    static long lotsThatFit(boolean buy, long price, long size, long total, long filled, long p, long cap) {
        if (fitsAverage(buy, price, size, total, filled, p, cap)) {
            return cap;
        }
        long fits = 0; // no more lots: the lots so far are within the limit
        long doesNotFit = cap;
        while (doesNotFit - fits > 1) {
            final long k = fits + (doesNotFit - fits) / 2;
            if (fitsAverage(buy, price, size, total, filled, p, k)) {
                fits = k;
            } else {
                doesNotFit = k;
            }
        }
        return fits;
    }

    /**
     * Whether {@code k} more lots at {@code p} keep the average within the limit:
     * (total + k * p) * size <= price * (filled + k) for a BID, >= for an ASK, compared as exact 128-bit products.
     * When total + k * p does not fit a long the lots do not fit: an amount that large cannot be settled.
     * Prices can be negative (futures), so both checks are signed.
     */
    private static boolean fitsAverage(boolean buy, long price, long size, long total, long filled, long p, long k) {
        final long cost = k * p;
        if (Math.multiplyHigh(k, p) != (cost >> 63)) {
            return false; // k * p does not fit a long: the high word is not the sign of the low word
        }
        final long spent = total + cost;
        if (((total ^ spent) & (cost ^ spent)) < 0) {
            return false; // total + k * p does not fit a long: the sum's sign differs from both operands' signs
        }
        final int cmp = compareProducts(spent, size, price, filled + k);
        return buy ? cmp <= 0 : cmp >= 0;
    }

    /**
     * Compares a * b with c * d exactly, for signed longs: the 128-bit products as high (signed) and low (unsigned) 64 bits.
     */
    private static int compareProducts(long a, long b, long c, long d) {
        final int high = Long.compare(Math.multiplyHigh(a, b), Math.multiplyHigh(c, d));
        return high != 0 ? high : Long.compareUnsigned(a * b, c * d);
    }

    @FunctionalInterface
    interface OrderBookFactory {

        IOrderBook create(CoreSymbolSpecification spec, ObjectsPool pool, OrderBookEventsHelper eventsHelper, LoggingConfiguration loggingCfg);

        default IOrderBook create(CoreSymbolSpecification spec, ObjectsPool pool, OrderBookEventsHelper eventsHelper, LoggingConfiguration loggingCfg, OrdersProcessingConfiguration ordersProcCfg) {
            return create(spec, pool, eventsHelper, loggingCfg);
        }
    }

    @FunctionalInterface
    interface ConfiguredOrderBookFactory extends OrderBookFactory {
        @Override
        default IOrderBook create(CoreSymbolSpecification spec, ObjectsPool pool, OrderBookEventsHelper eventsHelper,
                                  LoggingConfiguration loggingCfg) {
            return create(spec, pool, eventsHelper, loggingCfg, OrdersProcessingConfiguration.DEFAULT);
        }

        @Override
        IOrderBook create(CoreSymbolSpecification spec, ObjectsPool pool, OrderBookEventsHelper eventsHelper,
                          LoggingConfiguration loggingCfg, OrdersProcessingConfiguration ordersProcCfg);
    }

    enum OrderBookImplType {
        NAIVE(0),
        DIRECT(2);

        private byte code;

        OrderBookImplType(int code) {
            this.code = (byte) code;
        }

        public static OrderBookImplType of(byte code) {
            switch (code) {
                case 0:
                    return NAIVE;
                case 2:
                    return DIRECT;
                default:
                    throw new IllegalArgumentException("unknown OrderBookImplType:" + code);
            }
        }

        public byte getCode() {
            return this.code;
        }
    }


}
