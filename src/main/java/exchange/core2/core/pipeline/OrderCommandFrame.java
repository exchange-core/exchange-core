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

import java.util.Objects;

/**
 * Fixed 12-long payload codec for {@link OrderCommand} frames stored in a {@link Revelator} ring.
 * <p>
 * Together with Revelator's 4-long frame header ({@code msgType}, {@code correlationId}, {@code timestamp},
 * {@code payloadSize}), each command occupies exactly 16 longs (128 bytes = 2 cache lines). The header carries
 * {@code timestamp} and {@code eventsGroup} (as the 56-bit correlation id).
 * <p>
 * The payload is also the format of encoded orders ({@link ICommandPublisher#publishEncodedOrders}), which an
 * external writer such as a gateway or an FPGA can produce without {@link OrderCommand} objects. Longs:
 * <ol start="0">
 *   <li>bits 0-7 command code ({@link OrderCommandType#getCode()}), bits 8-15 action code (0xFF if none),
 *       bits 16-23 order type code (0xFF if none), bits 32-63 service flags (set by the pipeline);</li>
 *   <li>bits 0-31 symbol, bits 32-63 user cookie;</li>
 *   <li>expireAt;</li>
 *   <li>order id, high 64 bits;</li>
 *   <li>order id, low 64 bits;</li>
 *   <li>user id, high 64 bits;</li>
 *   <li>user id, low 64 bits;</li>
 *   <li>price;</li>
 *   <li>reserve bid price;</li>
 *   <li>size;</li>
 *   <li>taker fee;</li>
 *   <li>maker fee.</li>
 * </ol>
 */
public final class OrderCommandFrame {

    static final byte MSG_TYPE = 1;

    /**
     * Longs in one encoded command.
     */
    public static final int PAYLOAD_LONGS = 12;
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

    private static long meta(final OrderCommand src) {
        final long cmdCode = src.command.getCode() & 0xFFL;
        final long actionCode = src.action == null ? 0xFFL : (src.action.getCode() & 0xFFL);
        final long orderTypeCode = src.orderType == null ? 0xFFL : (src.orderType.getCode() & 0xFFL);
        return cmdCode
                | (actionCode << 8)
                | (orderTypeCode << 16)
                | (((long) src.serviceFlags) << 32);
    }

    private static long symbolCookie(final OrderCommand src) {
        return (src.symbol & 0xFFFF_FFFFL) | (((long) src.userCookie) << 32);
    }

    private static OrderAction action(final long meta) {
        final int actionCode = (byte) (meta >>> 8);
        return actionCode < 0 ? null : (actionCode == 0 ? OrderAction.ASK : OrderAction.BID);
    }

    private static OrderType orderType(final long meta) {
        final int orderTypeCode = (byte) (meta >>> 16);
        return orderTypeCode < 0 ? null : ORDER_TYPE_BY_CODE[orderTypeCode];
    }

    static OrderCommandType commandType(final long meta) {
        return CMD_BY_CODE[(int) meta & 0xFF];
    }

    /**
     * @param meta         first payload long
     * @param serviceFlags service flags to put into it
     * @return first payload long with these service flags
     */
    static long withServiceFlags(final long meta, final int serviceFlags) {
        return (meta & 0xFFFF_FFFFL) | (((long) serviceFlags) << 32);
    }

    /**
     * Writes the payload of {@code src} into {@code dst}: the format of {@link ICommandPublisher#publishEncodedOrders}.
     *
     * @param src    command to encode, its time and events group are not encoded
     * @param dst    destination
     * @param offset index of the first of {@link #PAYLOAD_LONGS} longs to write
     */
    public static void encode(final OrderCommand src, final long[] dst, final int offset) {
        Objects.checkFromIndexSize(offset, PAYLOAD_LONGS, dst.length);
        dst[offset + OFFSET_META] = meta(src);
        dst[offset + OFFSET_SYMBOL_COOKIE] = symbolCookie(src);
        dst[offset + OFFSET_EXPIRE_AT] = src.expireAt;
        dst[offset + OFFSET_ORDER_ID_HI] = src.orderIdHi;
        dst[offset + OFFSET_ORDER_ID_LO] = src.orderIdLo;
        dst[offset + OFFSET_UID_HI] = src.uidHi;
        dst[offset + OFFSET_UID_LO] = src.uidLo;
        dst[offset + OFFSET_PRICE] = src.price;
        dst[offset + OFFSET_RESERVE_BID_PRICE] = src.reserveBidPrice;
        dst[offset + OFFSET_SIZE] = src.size;
        dst[offset + OFFSET_ORDER_TAKER_FEE] = src.orderTakerFee;
        dst[offset + OFFSET_ORDER_MAKER_FEE] = src.orderMakerFee;
    }

    /**
     * Reads a payload written by {@link #encode(OrderCommand, long[], int)}. The command gets time 0, events group 0,
     * no service flags and result code {@link CommandResultCode#NEW}: the pipeline assigns them.
     *
     * @param src    source
     * @param offset index of the first of {@link #PAYLOAD_LONGS} longs to read
     * @param dst    command to fill
     */
    public static void decode(final long[] src, final int offset, final OrderCommand dst) {
        Objects.checkFromIndexSize(offset, PAYLOAD_LONGS, src.length);
        final long w0 = src[offset + OFFSET_META];
        final long w1 = src[offset + OFFSET_SYMBOL_COOKIE];
        dst.command = commandType(w0);
        dst.action = action(w0);
        dst.orderType = orderType(w0);
        dst.serviceFlags = 0;
        dst.symbol = (int) w1;
        dst.userCookie = (int) (w1 >>> 32);
        dst.eventsGroup = 0L;
        dst.expireAt = src[offset + OFFSET_EXPIRE_AT];
        dst.orderIdHi = src[offset + OFFSET_ORDER_ID_HI];
        dst.orderIdLo = src[offset + OFFSET_ORDER_ID_LO];
        dst.uidHi = src[offset + OFFSET_UID_HI];
        dst.uidLo = src[offset + OFFSET_UID_LO];
        dst.price = src[offset + OFFSET_PRICE];
        dst.reserveBidPrice = src[offset + OFFSET_RESERVE_BID_PRICE];
        dst.size = src[offset + OFFSET_SIZE];
        dst.orderTakerFee = src[offset + OFFSET_ORDER_TAKER_FEE];
        dst.orderMakerFee = src[offset + OFFSET_ORDER_MAKER_FEE];
        dst.timestamp = 0L;
        dst.resultCode = CommandResultCode.NEW;
        dst.matcherEvent = null;
        dst.marketData = null;
        dst.hasRiskPrices = false;
    }

    /**
     * Checks the arguments of {@link ICommandPublisher#publishEncodedOrders}.
     *
     * @throws IllegalArgumentException  if {@code count} is outside {@code 1..maxCount} or a frame is not an order
     *                                   (place, move, cancel or reduce)
     * @throws IndexOutOfBoundsException if the frames do not fit into the array
     */
    static void checkEncodedOrders(final long[] frames, final int offset, final int count, final int maxCount) {
        if (count <= 0 || count > maxCount) {
            throw new IllegalArgumentException("count must be within 1.." + maxCount + ": " + count);
        }
        Objects.checkFromIndexSize(offset, Math.multiplyExact(count, PAYLOAD_LONGS), frames.length);
        for (int i = 0; i < count; i++) {
            final OrderCommandType type = commandType(frames[offset + i * PAYLOAD_LONGS]);
            if (type != OrderCommandType.PLACE_ORDER
                    && type != OrderCommandType.MOVE_ORDER
                    && type != OrderCommandType.CANCEL_ORDER
                    && type != OrderCommandType.REDUCE_ORDER) {
                throw new IllegalArgumentException("frame " + i + " is not an order: " + type);
            }
        }
    }

    static void encode(final Revelator revelator, final long payloadPosition, final OrderCommand src) {
        final long w0 = meta(src);
        final long w1 = symbolCookie(src);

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

        dst.command = commandType(w0);
        dst.action = action(w0);
        dst.orderType = orderType(w0);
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
        dst.hasRiskPrices = false;
    }
}
