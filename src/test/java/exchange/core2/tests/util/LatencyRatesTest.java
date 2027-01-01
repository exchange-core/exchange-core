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

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class LatencyRatesTest {

    @Test
    void absentOrBlankOverrideMeansNoOverride() {
        assertNull(LatencyTestsModule.parseRates("perf.latency.rates", null));
        assertNull(LatencyTestsModule.parseRates("perf.latency.rates", "  "));
    }

    @Test
    void keepsOrderRepeatsAndSurroundingWhitespace() {
        assertArrayEquals(new int[]{300_000, 200_000, 300_000},
                LatencyTestsModule.parseRates("perf.latency.rates", " 300000 ,200000,  300000"));
    }

    @Test
    void rejectsMalformedRates() {
        for (final String bad : new String[]{"0", "-1", ",", "200000,", ",200000", "200000,,300000", "abc", "1.5",
                "99999999999"}) {
            assertThrows(IllegalArgumentException.class,
                    () -> LatencyTestsModule.parseRates("perf.latency.rates", bad), bad);
        }
    }

    @Test
    void messageNamesTheSettingAndTheValue() {
        final IllegalArgumentException ex = assertThrows(IllegalArgumentException.class,
                () -> LatencyTestsModule.parseRates("perf.latency.rates", "200000,"));
        assertTrue(ex.getMessage().contains("perf.latency.rates"), ex.getMessage());
        final IllegalArgumentException zero = assertThrows(IllegalArgumentException.class,
                () -> LatencyTestsModule.parseRates("perf.latency.rates", "0"));
        assertTrue(zero.getMessage().contains("0"), zero.getMessage());
    }

    @Test
    void warmupRateDefaultsWhenAbsentOrBlank() {
        assertArrayEquals(new int[]{1_000_000}, LatencyTestsModule.parseWarmupRates(null));
        assertArrayEquals(new int[]{1_000_000}, LatencyTestsModule.parseWarmupRates(" "));
        assertArrayEquals(new int[]{100_000, 2_000_000}, LatencyTestsModule.parseWarmupRates("100000, 2000000"));
        assertThrows(IllegalArgumentException.class, () -> LatencyTestsModule.parseWarmupRates("0"));
    }

    @Test
    void explicitRateArraysAreChecked() {
        assertNull(LatencyTestsModule.requireValidRates("rates", null));
        assertArrayEquals(new int[]{1}, LatencyTestsModule.requireValidRates("rates", new int[]{1}));
        assertThrows(IllegalArgumentException.class, () -> LatencyTestsModule.requireValidRates("rates", new int[0]));
        assertThrows(IllegalArgumentException.class,
                () -> LatencyTestsModule.requireValidRates("rates", new int[]{100, -5}));
    }
}
