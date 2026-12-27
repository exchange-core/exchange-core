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
package exchange.core2.core.utils;

import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class SerializationUtilsTest {

    @Test
    void packsWholePayloadsAsBigEndianWordsAndPadsTheLastFrame() {
        assertArrayEquals(new long[0], SerializationUtils.toLongsArray(new byte[0], 7));
        final byte[] payload = ByteBuffer.allocate(57).putLong(Long.MIN_VALUE).put(56, (byte) 0xff).array();
        assertArrayEquals(new long[]{
                Long.MIN_VALUE, 0, 0, 0, 0, 0, 0,
                0xff00000000000000L, 0, 0, 0, 0, 0, 0
        }, SerializationUtils.toLongsArray(payload, 7));
    }

    @Test
    void packsOnlyTheSelectedBytesForEveryPartialWordLength() {
        final byte[] payload = {99, 1, 2, 3, 4, 5, 6, 7, 8, -1, -2, -3, -4, -5, -6, -7, 99};
        for (int length = 1; length <= 15; length++) {
            final long[] expected = new long[6];
            ByteBuffer.allocate(6 * Long.BYTES).put(payload, 1, length).rewind().asLongBuffer().get(expected);
            assertArrayEquals(expected, SerializationUtils.toLongsArray(payload, 1, length, 6), "length " + length);
        }
        assertArrayEquals(new long[]{0x0102030405060708L}, SerializationUtils.toLongsArray(payload, 1, 8, 1));
        assertThrows(IndexOutOfBoundsException.class,
                () -> SerializationUtils.toLongsArray(payload, 1, payload.length, 6));
    }
}
