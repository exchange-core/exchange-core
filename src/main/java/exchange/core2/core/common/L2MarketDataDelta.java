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

/**
 * Absolute changes to one symbol's L2 book. For each side, only entries below its size are valid.
 * A row with zero orders removes the level. Row order is unspecified.
 *
 * The raw results consumer may read this object and its arrays during its callback. Use {@link #copy()}
 * to retain them. Full async responses already own their copy.
 *
 * Sequence numbers are local to the exchange instance. To start consuming deltas, buffer them and request
 * a full snapshot. Discard buffered deltas with a command sequence at or below the snapshot's reference
 * sequence. The first applied delta must have a previous update sequence at or below that reference.
 * Each later delta must link to the last applied delta for that symbol.
 *
 * RESET produces no delta. Consumers empty their books when they see it, and continue from its sequence.
 * A new book starts empty, with a previous update sequence of -1.
 */
public final class L2MarketDataDelta {

    private static final int INLINE_CAPACITY = 4;
    private static final long[] EMPTY = new long[0];

    public int askSize;
    public int bidSize;
    public long[] askPrices;
    public long[] askVolumes;
    public long[] askOrders;
    public long[] bidPrices;
    public long[] bidVolumes;
    public long[] bidOrders;

    /**
     * Sequence of the preceding change of this book in this core instance, or -1 if there is none.
     * Removing and recreating a symbol, RESET, and restarting the core start a new chain. Changes made by journal
     * replay are part of the chain although their deltas are not delivered.
     */
    public long previousUpdateSeq = -1;

    private final OverflowPool pool;
    private final Rows inlineAsks;
    private final Rows inlineBids;
    private Rows asks;
    private Rows bids;

    public L2MarketDataDelta(OverflowPool pool) {
        this(pool, INLINE_CAPACITY, INLINE_CAPACITY);
    }

    private L2MarketDataDelta(OverflowPool pool, int askCapacity, int bidCapacity) {
        this.pool = pool;
        this.inlineAsks = new Rows(askCapacity);
        this.inlineBids = new Rows(bidCapacity);
        setAsks(inlineAsks);
        setBids(inlineBids);
    }

    public boolean isEmpty() {
        return askSize == 0 && bidSize == 0;
    }

    /** Appends a level the command changed. A command must append each level at most once. */
    public void append(OrderAction action, long price, long volume, int orders) {
        if (action == OrderAction.ASK) {
            appendAsk(price, volume, orders);
        } else {
            appendBid(price, volume, orders);
        }
    }

    private void appendAsk(long price, long volume, int orders) {
        if (askSize == askPrices.length) {
            setAsks(grow(asks, inlineAsks));
        }
        asks.write(askSize++, price, volume, orders);
    }

    private void appendBid(long price, long volume, int orders) {
        if (bidSize == bidPrices.length) {
            setBids(grow(bids, inlineBids));
        }
        bids.write(bidSize++, price, volume, orders);
    }

    public L2MarketDataDelta copy() {
        final L2MarketDataDelta copy = new L2MarketDataDelta(null, askSize, bidSize);
        copy.askSize = askSize;
        copy.bidSize = bidSize;
        copy.previousUpdateSeq = previousUpdateSeq;
        asks.copyTo(copy.asks, askSize);
        bids.copyTo(copy.bids, bidSize);
        return copy;
    }

    /** Called by matching when it begins writing a new command into this slot. */
    public void resetRows() {
        askSize = 0;
        bidSize = 0;
    }

    /** Releases pooled storage after the last consumer. Inline rows need no cleanup on the results thread. */
    public void releaseOverflow() {
        if (asks != inlineAsks) {
            pool.release(asks);
            setAsks(inlineAsks);
        }
        if (bids != inlineBids) {
            pool.release(bids);
            setBids(inlineBids);
        }
    }

    private Rows grow(Rows rows, Rows inline) {
        final int length = rows.prices.length;
        final Rows larger = pool.acquire(Math.multiplyExact(length, 2));
        rows.copyTo(larger, length);
        if (rows != inline) {
            pool.release(rows);
        }
        return larger;
    }

    private void setAsks(Rows rows) {
        asks = rows;
        askPrices = rows.prices;
        askVolumes = rows.volumes;
        askOrders = rows.orders;
    }

    private void setBids(Rows rows) {
        bids = rows;
        bidPrices = rows.prices;
        bidVolumes = rows.volumes;
        bidOrders = rows.orders;
    }

    private static final class Rows {
        final long[] prices;
        final long[] volumes;
        final long[] orders;
        Rows next;

        Rows(int capacity) {
            prices = capacity == 0 ? EMPTY : new long[capacity];
            volumes = capacity == 0 ? EMPTY : new long[capacity];
            orders = capacity == 0 ? EMPTY : new long[capacity];
        }

        void write(int index, long price, long volume, int orderCount) {
            prices[index] = price;
            volumes[index] = volume;
            orders[index] = orderCount;
        }

        void copyTo(Rows target, int size) {
            System.arraycopy(prices, 0, target.prices, 0, size);
            System.arraycopy(volumes, 0, target.volumes, 0, size);
            System.arraycopy(orders, 0, target.orders, 0, size);
        }
    }

    /**
     * Shared by matching and results threads. Only sweeps that exceed the inline capacity use this pool.
     * A new block is allocated when concurrent sweeps exceed the pool's previous high-water mark.
     */
    public static final class OverflowPool {
        private final Rows[] available = new Rows[Integer.SIZE - 1];

        private Rows acquire(int capacity) {
            final int index = Integer.numberOfTrailingZeros(capacity);
            synchronized (this) {
                final Rows rows = available[index];
                if (rows != null) {
                    available[index] = rows.next;
                    rows.next = null;
                    return rows;
                }
            }
            return new Rows(capacity);
        }

        private synchronized void release(Rows rows) {
            final int index = Integer.numberOfTrailingZeros(rows.prices.length);
            rows.next = available[index];
            available[index] = rows;
        }
    }
}
