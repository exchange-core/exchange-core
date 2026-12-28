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
package exchange.core2.core.orderbook;

import exchange.core2.core.common.MatcherTradeEvent;
import exchange.core2.core.common.cmd.OrderCommand;
import net.openhft.chronicle.bytes.Bytes;
import net.openhft.chronicle.bytes.NativeBytes;
import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

class OrderBookEventsHelperTest {

    @Test
    void noEventsProduceNoReportSections() {
        assertTrue(OrderBookEventsHelper.deserializeEvents(new OrderCommand()).isEmpty());
    }

    @Test
    void interleavedEventsRoundTripInSectionOrderWithoutChangingTheChain() {
        final var payload = ByteBuffer.allocate(14 * Long.BYTES).putLong(Long.MIN_VALUE);
        for (int i = 1; i < 13; i++) {
            payload.putLong(-i);
        }
        payload.putLong(Long.MAX_VALUE);
        final var other = ByteBuffer.allocate(7 * Long.BYTES).putLong(1234L).array();
        final var first = events(7, payload.array());
        final var middle = events(2, other);
        final var last = first.nextEvent;
        first.nextEvent = middle;
        middle.nextEvent = last;
        final var cmd = new OrderCommand();
        cmd.matcherEvent = first;

        for (int read = 0; read < 2; read++) {
            final var sections = OrderBookEventsHelper.deserializeEvents(cmd);
            try {
                assertEquals(List.of(2, 7), List.copyOf(sections.keySet()));
                assertArrayEquals(other, sections.get(2).bytes().toByteArray());
                assertArrayEquals(payload.array(), sections.get(7).bytes().toByteArray());
                assertSame(first, cmd.matcherEvent);
                assertSame(middle, first.nextEvent);
                assertSame(last, middle.nextEvent);
            } finally {
                sections.values().forEach(wire -> wire.bytes().releaseLast());
            }
        }
    }

    private static MatcherTradeEvent events(int section, byte[] payload) {
        final NativeBytes<Void> bytes = Bytes.allocateElasticDirect(payload.length);
        try {
            bytes.write(payload);
            return OrderBookEventsHelper.NON_POOLED_EVENTS_HELPER.createBinaryEventsChain(0L, section, bytes);
        } finally {
            bytes.releaseLast();
        }
    }
}
