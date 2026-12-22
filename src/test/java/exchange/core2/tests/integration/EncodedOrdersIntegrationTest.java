/*
 * Copyright 2019-2026 Maksim Zheravin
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
package exchange.core2.tests.integration;

import exchange.core2.core.ExchangeApi;
import exchange.core2.core.ExchangeCore;
import exchange.core2.core.common.OrderAction;
import exchange.core2.core.common.OrderType;
import exchange.core2.core.common.api.ApiCancelOrder;
import exchange.core2.core.common.api.ApiCommand;
import exchange.core2.core.common.api.ApiMoveOrder;
import exchange.core2.core.common.api.ApiNop;
import exchange.core2.core.common.api.ApiPlaceOrder;
import exchange.core2.core.common.api.ApiReduceOrder;
import exchange.core2.core.common.cmd.CommandResultCode;
import exchange.core2.core.common.cmd.OrderCommand;
import exchange.core2.core.common.cmd.OrderCommandType;
import exchange.core2.core.common.config.ExchangeConfiguration;
import exchange.core2.core.common.config.PerformanceConfiguration;
import exchange.core2.core.common.config.PipelineType;
import exchange.core2.core.pipeline.OrderCommandFrame;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.UUID;

import static exchange.core2.core.pipeline.OrderCommandFrame.PAYLOAD_LONGS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Timeout(15)
class EncodedOrdersIntegrationTest {

    private static final int RING_SIZE = 64;
    private static final PipelineType[] PIPELINES =
            {PipelineType.DISRUPTOR, PipelineType.DISRUPTOR_SINGLE, PipelineType.REVELATOR};
    // no symbols: the orders are rejected and come back as they were submitted
    private static final int SYMBOL = 40_001;
    private static final UUID USER = new UUID(3L, 4L);

    private static final List<ApiCommand> ORDERS = List.of(
            ApiPlaceOrder.builder().orderId(new UUID(1L, 11L)).uid(USER).symbol(SYMBOL).price(100_500L)
                    .reservePrice(100_700L).size(42L).action(OrderAction.BID).orderType(OrderType.GTC)
                    .userCookie(-7).orderTakerFee(3L).orderMakerFee(2L).expireAt(1_800_000_000_000_000_000L).build(),
            ApiMoveOrder.builder().orderId(new UUID(1L, 12L)).uid(USER).symbol(SYMBOL).newPrice(100_400L).build(),
            ApiCancelOrder.builder().orderId(new UUID(1L, 13L)).uid(USER).symbol(SYMBOL).build(),
            ApiReduceOrder.builder().orderId(new UUID(1L, 14L)).uid(USER).symbol(SYMBOL).reduceSize(5L).build());

    private static ExchangeCore start(final PipelineType type, final List<OrderCommand> results) {
        final var performance = PerformanceConfiguration.baseBuilder()
                .pipelineType(type).ringBufferSize(RING_SIZE).msgsInGroupLimit(4).build();
        final var cfg = ExchangeConfiguration.defaultBuilder().performanceCfg(performance).build();
        final var core = ExchangeCore.builder().exchangeConfiguration(cfg)
                .resultsConsumer((cmd, seq) -> results.add(cmd.copy())).build();
        core.startup();
        return core;
    }

    private static void awaitAll(final ExchangeApi api) throws Exception {
        assertEquals(CommandResultCode.SUCCESS, api.submitCommandAsync(ApiNop.builder().build()).get(3, SECONDS));
    }

    private static List<OrderCommandType> types(final List<OrderCommand> results) {
        return results.stream().map(cmd -> cmd.command).toList();
    }

    // the frame of a result without the service flags, which the pipeline sets
    private static long[] frame(final OrderCommand cmd) {
        final long[] frame = new long[PAYLOAD_LONGS];
        OrderCommandFrame.encode(cmd, frame, 0);
        frame[0] &= 0xFFFF_FFFFL;
        return frame;
    }

    @Test
    void encodedOrdersArriveInOrderWithTheirFields() throws Exception {
        final long[] frames = ExchangeApi.encodeOrders(ORDERS);
        for (final PipelineType type : PIPELINES) {
            final List<OrderCommand> results = Collections.synchronizedList(new ArrayList<>());
            final var core = start(type, results);
            try {
                // more than one group (4 commands each), a part of the array
                core.getApi().submitEncodedOrders(frames, 0, 4);
                core.getApi().submitEncodedOrders(frames, PAYLOAD_LONGS, 3);
                awaitAll(core.getApi());
                assertEquals(8, results.size(), type.name());
                long group = 0L;
                long time = 0L;
                for (int i = 0; i < 7; i++) {
                    final OrderCommand cmd = results.get(i);
                    final int src = (i < 4 ? i : i - 3) * PAYLOAD_LONGS;
                    final long[] expected = new long[PAYLOAD_LONGS];
                    System.arraycopy(frames, src, expected, 0, PAYLOAD_LONGS);
                    assertArrayEquals(expected, frame(cmd), type + " order " + i);
                    assertTrue(cmd.eventsGroup >= group, type + " group of order " + i);
                    assertTrue(cmd.timestamp > 0L && cmd.timestamp >= time, type + " time of order " + i);
                    group = cmd.eventsGroup;
                    time = cmd.timestamp;
                }
                assertTrue(results.get(6).eventsGroup > results.get(0).eventsGroup, type.name());
            } finally {
                core.shutdown(2, SECONDS);
            }
        }
    }

    @Test
    void ordersEncodedInsideAnotherPublicationFollowIt() throws Exception {
        final long[] frames = ExchangeApi.encodeOrders(ORDERS);
        for (final PipelineType type : PIPELINES) {
            final List<OrderCommand> results = Collections.synchronizedList(new ArrayList<>());
            final var core = start(type, results);
            try {
                final ExchangeApi api = core.getApi();
                api.groupingControl(0, 1, seq -> api.submitEncodedOrders(frames, 0, 2));
                awaitAll(api);
                assertEquals(List.of(OrderCommandType.GROUPING_CONTROL, OrderCommandType.PLACE_ORDER,
                        OrderCommandType.MOVE_ORDER, OrderCommandType.NOP), types(results), type.name());
            } finally {
                core.shutdown(2, SECONDS);
            }
        }
    }

    @Test
    void invalidFramesPublishNothing() throws Exception {
        final long[] frames = ExchangeApi.encodeOrders(ORDERS);
        frames[2 * PAYLOAD_LONGS] = (frames[2 * PAYLOAD_LONGS] & ~0xFFL) | OrderCommandType.ADD_USER.getCode();
        for (final PipelineType type : PIPELINES) {
            final List<OrderCommand> results = Collections.synchronizedList(new ArrayList<>());
            final var core = start(type, results);
            try {
                final ExchangeApi api = core.getApi();
                assertThrows(IllegalArgumentException.class, () -> api.submitEncodedOrders(frames, 0, 4));
                assertThrows(IllegalArgumentException.class, () -> api.submitEncodedOrders(frames, 0, 0));
                assertThrows(IllegalArgumentException.class,
                        () -> api.submitEncodedOrders(new long[(RING_SIZE + 1) * PAYLOAD_LONGS], 0, RING_SIZE + 1));
                assertThrows(IndexOutOfBoundsException.class, () -> api.submitEncodedOrders(frames, 1, 4));
                awaitAll(api);
                assertEquals(List.of(OrderCommandType.NOP), types(results), type.name());
            } finally {
                core.shutdown(2, SECONDS);
            }
        }
    }

    @Test
    void onlyOrdersCanBeEncoded() {
        assertThrows(IllegalArgumentException.class, () -> ExchangeApi.encodeOrders(List.of(ApiNop.builder().build())));
    }
}
