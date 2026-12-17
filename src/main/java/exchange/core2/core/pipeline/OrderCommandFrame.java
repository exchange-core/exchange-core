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
import exchange.core2.revelator.Revelator;
import exchange.core2.revelator.Ring;

/**
 * Fixed 12-long payload codec for {@link OrderCommand} frames stored in a {@link Revelator} ring.
 * <p>
 * Together with Revelator's 4-long frame header ({@code msgType}, {@code correlationId}, {@code timestamp},
 * {@code payloadSize}), each command occupies exactly 16 longs (128 bytes = 2 cache lines). The header carries
 * {@code timestamp} and {@code eventsGroup} (as the 56-bit correlation id).
 */
final class OrderCommandFrame {

    static final byte MSG_TYPE = 1;
    static final int PAYLOAD_LONGS = 12;
    static final int FRAME_LONGS = Revelator.MSG_HEADER_SIZE + PAYLOAD_LONGS;

    static final int OFFSET_META = 0;
    static final int OFFSET_SYMBOL_COOKIE = 1;
    static final int OFFSET_EXPIRE_AT = 2;
    static final int OFFSET_ORDER_ID_HI = 3;
    static final int OFFSET_ORDER_ID_LO = 4;
    static final int OFFSET_UID_HI = 5;
    static final int OFFSET_UID_LO = 6;
    static final int OFFSET_PRICE = 7;
    static final int OFFSET_RESERVE_BID_PRICE = 8;
    static final int OFFSET_SIZE = 9;
    static final int OFFSET_ORDER_TAKER_FEE = 10;
    static final int OFFSET_ORDER_MAKER_FEE = 11;

    private static final OrderCommandType[] CMD_BY_CODE = new OrderCommandType[256];
    private static final OrderType[] ORDER_TYPE_BY_CODE = new OrderType[256];

    static {
        for (final OrderCommandType type : OrderCommandType.values()) {
            CMD_BY_CODE[type.getCode() & 0xFF] = type;
        }
        for (final OrderType type : OrderType.values()) {
            ORDER_TYPE_BY_CODE[type.getCode() & 0xFF] = type;
        }
    }

    private OrderCommandFrame() {
    }

    static void resetCommand(final OrderCommand cmd) {
        cmd.command = null;
        cmd.orderIdHi = 0L;
        cmd.orderIdLo = 0L;
        cmd.symbol = 0;
        cmd.price = 0L;
        cmd.size = 0L;
        cmd.orderTakerFee = -1L;
        cmd.orderMakerFee = -1L;
        cmd.reserveBidPrice = 0L;
        cmd.action = null;
        cmd.orderType = null;
        cmd.uidHi = 0L;
        cmd.uidLo = 0L;
        cmd.timestamp = 0L;
        cmd.expireAt = 0L;
        cmd.userCookie = 0;
        cmd.eventsGroup = 0L;
        cmd.serviceFlags = 0;
        cmd.resultCode = CommandResultCode.NEW;
        cmd.matcherEvent = null;
        cmd.marketData = null;
    }

    static void encode(final Revelator revelator, final long payloadPosition, final OrderCommand src) {
        final long cmdCode = src.command.getCode() & 0xFFL;
        final long actionCode = src.action == null ? 0xFFL : (src.action.getCode() & 0xFFL);
        final long orderTypeCode = src.orderType == null ? 0xFFL : (src.orderType.getCode() & 0xFFL);
        final long w0 = cmdCode
                | (actionCode << 8)
                | (orderTypeCode << 16)
                | (((long) src.serviceFlags) << 32);
        final long w1 = (src.symbol & 0xFFFF_FFFFL) | (((long) src.userCookie) << 32);

        revelator.writeLongData(
                payloadPosition,
                0,
                w0,
                w1,
                src.expireAt,
                src.orderIdHi,
                src.orderIdLo,
                src.uidHi);
        revelator.writeLongData(
                payloadPosition,
                6,
                src.uidLo,
                src.price,
                src.reserveBidPrice,
                src.size,
                src.orderTakerFee,
                src.orderMakerFee);
    }

    static OrderCommandType readCommandType(final Ring buffer, final int index) {
        return CMD_BY_CODE[(int) buffer.get(index + OFFSET_META) & 0xFF];
    }

    static int readSymbol(final Ring buffer, final int index) {
        return (int) buffer.get(index + OFFSET_SYMBOL_COOKIE);
    }

    static long readUidHi(final Ring buffer, final int index) {
        return buffer.get(index + OFFSET_UID_HI);
    }

    static long readUidLo(final Ring buffer, final int index) {
        return buffer.get(index + OFFSET_UID_LO);
    }

    /**
     * @param timestamp     frame header timestamp: the exchange time of the command
     * @param correlationId frame header correlation id: the events group of the command
     */
    static void decodeInto(final Ring buffer,
                           final int index,
                           final long timestamp,
                           final long correlationId,
                           final OrderCommand dst) {
        final long w0 = buffer.get(index + OFFSET_META);
        final long w1 = buffer.get(index + OFFSET_SYMBOL_COOKIE);

        dst.command = CMD_BY_CODE[(int) w0 & 0xFF];
        final int actionCode = (byte) (w0 >>> 8);
        dst.action = actionCode < 0 ? null : (actionCode == 0 ? OrderAction.ASK : OrderAction.BID);
        final int orderTypeCode = (byte) (w0 >>> 16);
        dst.orderType = orderTypeCode < 0 ? null : ORDER_TYPE_BY_CODE[orderTypeCode];
        dst.serviceFlags = (int) (w0 >>> 32);

        dst.symbol = (int) w1;
        dst.userCookie = (int) (w1 >>> 32);

        dst.eventsGroup = correlationId;
        dst.expireAt = buffer.get(index + OFFSET_EXPIRE_AT);
        dst.orderIdHi = buffer.get(index + OFFSET_ORDER_ID_HI);
        dst.orderIdLo = buffer.get(index + OFFSET_ORDER_ID_LO);
        dst.uidHi = buffer.get(index + OFFSET_UID_HI);
        dst.uidLo = buffer.get(index + OFFSET_UID_LO);
        dst.price = buffer.get(index + OFFSET_PRICE);
        dst.reserveBidPrice = buffer.get(index + OFFSET_RESERVE_BID_PRICE);
        dst.size = buffer.get(index + OFFSET_SIZE);
        dst.orderTakerFee = buffer.get(index + OFFSET_ORDER_TAKER_FEE);
        dst.orderMakerFee = buffer.get(index + OFFSET_ORDER_MAKER_FEE);
        dst.timestamp = timestamp;

        dst.resultCode = CommandResultCode.NEW;
        dst.matcherEvent = null;
        dst.marketData = null;
    }
}
