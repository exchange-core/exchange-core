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
package exchange.core2.core.pipeline;

import exchange.core2.core.common.OrderAction;
import exchange.core2.core.common.OrderType;
import exchange.core2.core.common.cmd.CommandResultCode;
import exchange.core2.core.common.cmd.OrderCommand;
import exchange.core2.core.common.cmd.OrderCommandType;
import org.junit.jupiter.api.Test;

import static exchange.core2.core.pipeline.OrderCommandFrame.PAYLOAD_LONGS;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

class OrderCommandFrameTest {

    private static OrderCommand place() {
        final OrderCommand cmd = new OrderCommand();
        cmd.resetForReuse();
        cmd.command = OrderCommandType.PLACE_ORDER;
        cmd.action = OrderAction.BID;
        cmd.orderType = OrderType.FOK_BUDGET;
        cmd.symbol = -40_001;
        cmd.userCookie = -7;
        cmd.expireAt = 1_800_000_000_000_000_000L;
        cmd.orderIdHi = 0x0123_4567_89AB_CDEFL;
        cmd.orderIdLo = -2L;
        cmd.uidHi = 0xFEDC_BA98_7654_3210L;
        cmd.uidLo = 5L;
        cmd.price = 100_500L;
        cmd.reserveBidPrice = 100_700L;
        cmd.size = 42L;
        cmd.orderTakerFee = 3L;
        cmd.orderMakerFee = -1L;
        // assigned by the pipeline, not encoded
        cmd.serviceFlags = 1;
        cmd.eventsGroup = 77L;
        cmd.timestamp = 99L;
        cmd.resultCode = CommandResultCode.SUCCESS;
        return cmd;
    }

    @Test
    void decodeRestoresEveryEncodedField() {
        final OrderCommand src = place();
        final long[] frames = new long[3 * PAYLOAD_LONGS];
        OrderCommandFrame.encode(src, frames, PAYLOAD_LONGS);
        assertEquals(0L, frames[0]);
        assertEquals(0L, frames[2 * PAYLOAD_LONGS]);

        final OrderCommand dst = new OrderCommand();
        OrderCommandFrame.decode(frames, PAYLOAD_LONGS, dst);
        assertEquals(src.command, dst.command);
        assertEquals(src.action, dst.action);
        assertEquals(src.orderType, dst.orderType);
        assertEquals(src.symbol, dst.symbol);
        assertEquals(src.userCookie, dst.userCookie);
        assertEquals(src.expireAt, dst.expireAt);
        assertEquals(src.orderIdHi, dst.orderIdHi);
        assertEquals(src.orderIdLo, dst.orderIdLo);
        assertEquals(src.uidHi, dst.uidHi);
        assertEquals(src.uidLo, dst.uidLo);
        assertEquals(src.price, dst.price);
        assertEquals(src.reserveBidPrice, dst.reserveBidPrice);
        assertEquals(src.size, dst.size);
        assertEquals(src.orderTakerFee, dst.orderTakerFee);
        assertEquals(src.orderMakerFee, dst.orderMakerFee);
        assertEquals(0, dst.serviceFlags);
        assertEquals(0L, dst.eventsGroup);
        assertEquals(0L, dst.timestamp);
        assertEquals(CommandResultCode.NEW, dst.resultCode);
    }

    @Test
    void ordersWithoutActionAndTypeDecodeToNull() {
        final OrderCommand cancel = new OrderCommand();
        cancel.resetForReuse();
        cancel.command = OrderCommandType.CANCEL_ORDER;
        cancel.orderIdLo = 9L;
        final long[] frame = new long[PAYLOAD_LONGS];
        OrderCommandFrame.encode(cancel, frame, 0);

        final OrderCommand dst = place();
        dst.setRiskPrices(101, 100);
        OrderCommandFrame.decode(frame, 0, dst);
        assertFalse(dst.hasRiskPrices());
        assertEquals(OrderCommandType.CANCEL_ORDER, dst.command);
        assertNull(dst.action);
        assertNull(dst.orderType);
        assertEquals(9L, dst.orderIdLo);
    }

    @Test
    void serviceFlagsReplaceOnlyTheHighHalf() {
        final long[] frame = new long[PAYLOAD_LONGS];
        OrderCommandFrame.encode(place(), frame, 0);
        final long meta = OrderCommandFrame.withServiceFlags(frame[0], 0);
        assertEquals(frame[0] & 0xFFFF_FFFFL, meta);
        assertEquals((1L << 32) | meta, OrderCommandFrame.withServiceFlags(frame[0], 1));
        assertEquals(OrderCommandType.PLACE_ORDER, OrderCommandFrame.commandType(meta));
    }

    @Test
    void onlyOrdersWithinTheArrayAndTheRingAreAccepted() {
        final long[] frames = new long[4 * PAYLOAD_LONGS];
        final OrderCommandType[] orders = {OrderCommandType.PLACE_ORDER, OrderCommandType.MOVE_ORDER,
                OrderCommandType.CANCEL_ORDER, OrderCommandType.REDUCE_ORDER};
        for (int i = 0; i < orders.length; i++) {
            frames[i * PAYLOAD_LONGS] = orders[i].getCode();
        }
        assertDoesNotThrow(() -> OrderCommandFrame.checkEncodedOrders(frames, 0, 4, 4));
        assertDoesNotThrow(() -> OrderCommandFrame.checkEncodedOrders(frames, PAYLOAD_LONGS, 3, 4));

        assertThrows(IllegalArgumentException.class, () -> OrderCommandFrame.checkEncodedOrders(frames, 0, 0, 4));
        assertThrows(IllegalArgumentException.class, () -> OrderCommandFrame.checkEncodedOrders(frames, 0, 4, 3));
        assertThrows(IndexOutOfBoundsException.class, () -> OrderCommandFrame.checkEncodedOrders(frames, 1, 4, 4));
        assertThrows(IndexOutOfBoundsException.class, () -> OrderCommandFrame.checkEncodedOrders(frames, -1, 1, 4));

        frames[2 * PAYLOAD_LONGS] = OrderCommandType.ADD_USER.getCode();
        assertThrows(IllegalArgumentException.class, () -> OrderCommandFrame.checkEncodedOrders(frames, 0, 4, 4));
        frames[2 * PAYLOAD_LONGS] = 0xFF;
        assertThrows(IllegalArgumentException.class, () -> OrderCommandFrame.checkEncodedOrders(frames, 0, 4, 4));
    }
}
