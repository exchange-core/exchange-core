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

import exchange.core2.core.common.api.ApiPlaceOrder;
import exchange.core2.core.orderbook.IOrderBook;
import org.eclipse.collections.impl.map.mutable.primitive.IntIntHashMap;

import java.util.*;
import java.util.function.IntFunction;

public final class TestOrdersGeneratorSession {

    public final IOrderBook orderBook;

    public final int transactionsNumber;
    public final int targetOrderBookOrdersHalf;

    public final long priceDeviation;

    public final boolean avalancheIOC;

    public final int numUsers;
    public final IntFunction<UUID> uidMapper;

    public final int symbol;

    public final Random rand;

    public final IntIntHashMap orderPrices = new IntIntHashMap();
    public final IntIntHashMap orderSizes = new IntIntHashMap();
    // Keep the immutable identifiers only while the order is resting. Iteration order determines the seeded workload.
    public final Map<Integer, ApiPlaceOrder> activeOrders = new LinkedHashMap<>();

    public final long minPrice;
    public final long maxPrice;

    public final int lackOrOrdersFastFillThreshold;

    public long lastTradePrice;

    // set to 1 to make price move up and down
    public int priceDirection;

    public boolean initialOrdersPlaced = false;

    public long numCompleted = 0;
    public long numRejected = 0;
    public long numReduced = 0;

    public long counterPlaceMarket = 0;
    public long counterPlaceLimit = 0;
    public long counterCancel = 0;
    public long counterMove = 0;
    public long counterReduce = 0;

    public int seq = 1;

    public Integer filledAtSeq = null;

    // Statistics for controlling the order book size
    public int lastOrderBookOrdersSizeAsk = 0;
    public int lastOrderBookOrdersSizeBid = 0;
    public long lastTotalVolumeAsk = 0;
    public long lastTotalVolumeBid = 0;

    void reduceSize(int orderId, long size) {
        final int remaining = orderSizes.addToValue(orderId, -Math.toIntExact(size));
        if (remaining < 0) {
            throw new IllegalStateException("Incorrect filled size for order " + orderId);
        }
        if (remaining == 0) {
            orderSizes.remove(orderId);
            orderPrices.remove(orderId);
        }
    }

    public TestOrdersGeneratorSession(IOrderBook orderBook,
                                      int transactionsNumber,
                                      int targetOrderBookOrdersHalf,
                                      boolean avalancheIOC,
                                      int numUsers,
                                      IntFunction<UUID> uidMapper,
                                      int symbol,
                                      boolean enableSlidingPrice,
                                      int seed) {
        this.orderBook = orderBook;
        this.transactionsNumber = transactionsNumber;
        this.targetOrderBookOrdersHalf = targetOrderBookOrdersHalf;
        this.avalancheIOC = avalancheIOC;
        this.numUsers = numUsers;
        this.uidMapper = uidMapper;
        this.symbol = symbol;
        this.rand = new Random(Objects.hash(symbol * -177277, seed * 10037 + 198267));

        int price = (int) Math.pow(10, 3.3 + rand.nextDouble() * 1.5 + rand.nextDouble() * 1.5);

        this.lastTradePrice = price;
        this.priceDeviation = Math.min((int) (price * 0.05), 10000);
        this.minPrice = price - priceDeviation * 5;
        this.maxPrice = price + priceDeviation * 5;

        // log.debug("Symbol:{} price={} dev={} range({},{})", symbol, price, priceDeviation, minPrice, maxPrice);

        this.priceDirection = enableSlidingPrice ? 1 : 0;

        this.lackOrOrdersFastFillThreshold = Math.min(TestOrdersGenerator.CHECK_ORDERBOOK_STAT_EVERY_NTH_COMMAND, targetOrderBookOrdersHalf * 3 / 4);
    }
}
