/*
 * Copyright 2019-2027 Maksim Zheravin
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
package exchange.core2.core.common.api.reports;

import org.eclipse.collections.impl.map.mutable.primitive.IntLongHashMap;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class TotalCurrencyBalanceReportResultTest {

    private static final int SYMBOL_A = 101;
    private static final int SYMBOL_B = 202;

    private static TotalCurrencyBalanceReportResult reportOf(
            IntLongHashMap openInterestLong, IntLongHashMap openInterestShort) {
        return new TotalCurrencyBalanceReportResult(
                null, null, null, null, null, openInterestLong, openInterestShort);
    }

    @Test
    void createEmptyIsBalanced() {
        assertTrue(TotalCurrencyBalanceReportResult.createEmpty().isOpenInterestBalanced());
    }

    @Test
    void emptyMapsAreBalanced() {
        assertTrue(reportOf(new IntLongHashMap(), new IntLongHashMap()).isOpenInterestBalanced());
    }

    @Test
    void matchingLongAndShortLotsAreBalanced() {
        final var longs = IntLongHashMap.newWithKeysValues(SYMBOL_A, 3L);
        final var shorts = IntLongHashMap.newWithKeysValues(SYMBOL_A, 3L);
        final var report = reportOf(longs, shorts);

        assertTrue(report.isOpenInterestBalanced());
        // Repeated calls leave both input maps unchanged
        assertTrue(report.isOpenInterestBalanced());
        assertEquals(IntLongHashMap.newWithKeysValues(SYMBOL_A, 3L), longs);
        assertEquals(IntLongHashMap.newWithKeysValues(SYMBOL_A, 3L), shorts);
    }

    @Test
    void differentSymbolsAreNotBalanced() {
        final var longs = IntLongHashMap.newWithKeysValues(SYMBOL_A, 3L);
        final var shorts = IntLongHashMap.newWithKeysValues(SYMBOL_B, 3L);

        assertFalse(reportOf(longs, shorts).isOpenInterestBalanced());
    }

    @Test
    void unequalLotsOnSameSymbolAreNotBalanced() {
        final var longs = IntLongHashMap.newWithKeysValues(SYMBOL_A, 3L);
        final var shorts = IntLongHashMap.newWithKeysValues(SYMBOL_A, 2L);

        assertFalse(reportOf(longs, shorts).isOpenInterestBalanced());
    }

    @Test
    void shortOnlyEntryIsNotBalanced() {
        final var longs = new IntLongHashMap();
        final var shorts = IntLongHashMap.newWithKeysValues(SYMBOL_A, 1L);

        assertFalse(reportOf(longs, shorts).isOpenInterestBalanced());
    }

    @Test
    void zeroLotWithAbsentCounterpartIsBalanced() {
        final var longs = IntLongHashMap.newWithKeysValues(SYMBOL_A, 0L);
        final var shorts = new IntLongHashMap();

        assertTrue(reportOf(longs, shorts).isOpenInterestBalanced());
    }
}
