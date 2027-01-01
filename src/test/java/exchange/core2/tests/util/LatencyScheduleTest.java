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

class LatencyScheduleTest {

    @Test
    void highRateKeepsTheFractionalInterval() {
        assertEquals(0, LatencyTestsModule.plannedOffsetNs(0, 30_000_000));
        assertEquals(100_000, LatencyTestsModule.plannedOffsetNs(3_000, 30_000_000));
    }

    @Test
    void lowRateOffsetsAreExact() {
        assertEquals(3_000_000, LatencyTestsModule.plannedOffsetNs(3_000, 1_000_000));
        assertEquals(5_000, LatencyTestsModule.plannedOffsetNs(1, 200_000));
    }

    @Test
    void largeIndexesDoNotOverflow() {
        assertEquals(3_000_000_000L, LatencyTestsModule.plannedOffsetNs(3_000_000_000L, 1_000_000_000));
    }
}
