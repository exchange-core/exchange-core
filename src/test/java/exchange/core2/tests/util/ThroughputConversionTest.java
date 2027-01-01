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
package exchange.core2.tests.util;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class ThroughputConversionTest {

    @Test
    void convertsCommandsAndNanosToMtps() {
        assertEquals(2.0f, ExchangeTestContainer.toMtps(500, 250_000L));
        assertEquals(30.0f, ExchangeTestContainer.toMtps(3_000_000, 100_000_000L));
    }

    @Test
    void largeCountsDoNotOverflow() {
        // 3 billion commands do not fit in an int
        assertEquals(3.0f, ExchangeTestContainer.toMtps(3_000_000_000L, 1_000_000_000_000L));
    }

    @Test
    void rejectsZeroAndNegativeDuration() {
        assertThrows(IllegalStateException.class, () -> ExchangeTestContainer.toMtps(1, 0));
        assertThrows(IllegalStateException.class, () -> ExchangeTestContainer.toMtps(1, -5));
    }
}
