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

import exchange.core2.core.common.CoreSymbolSpecification;
import exchange.core2.core.common.SymbolType;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.BitSet;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class UserCurrencyAccountsGeneratorTest {

    @Test
    void oneEligibleUserIsSelectedOnce() {
        final UserCurrencyAccountsGenerator.CompactUserAccounts compact =
                UserCurrencyAccountsGenerator.generateUsersCompact(1, List.of(TestConstants.CURRENECY_USD));
        assertEquals(1, compact.numUsers());

        assertArrayEquals(new int[]{1}, compact.createUserListForSymbol(TestConstants.SYMBOLSPEC_EUR_USD, 10));
        assertArrayEquals(new int[]{1}, UserCurrencyAccountsGenerator.createUserListForSymbol(
                compact.toBitSetList(), TestConstants.SYMBOLSPEC_EUR_USD, 10));
    }

    @Test
    void sparsePoolReturnsTheOnlyEligibleUserOnce() {
        final int[] codes = {TestConstants.CURRENECY_EUR, TestConstants.CURRENECY_USD};
        Arrays.sort(codes);
        final long eurBit = 1L << Arrays.binarySearch(codes, TestConstants.CURRENECY_EUR);
        final long usdBit = 1L << Arrays.binarySearch(codes, TestConstants.CURRENECY_USD);

        // uid 0 is reserved; uid 1 holds both required currencies, uid 2 only USD, uid 4 only EUR.
        final UserCurrencyAccountsGenerator.CompactUserAccounts compact =
                new UserCurrencyAccountsGenerator.CompactUserAccounts(
                        codes, new long[]{0L, eurBit | usdBit, usdBit, 0L, eurBit}, 3);

        final CoreSymbolSpecification spec = CoreSymbolSpecification.builder()
                .symbolId(1)
                .type(SymbolType.CURRENCY_EXCHANGE_PAIR)
                .baseCurrency(TestConstants.CURRENECY_EUR)
                .quoteCurrency(TestConstants.CURRENECY_USD)
                .baseScaleK(1)
                .quoteScaleK(1)
                .takerFee(0)
                .makerFee(0)
                .build();

        assertArrayEquals(new int[]{1}, compact.createUserListForSymbol(spec, 10));

        final List<BitSet> legacy = new ArrayList<>();
        legacy.add(new BitSet());
        legacy.add(bits(TestConstants.CURRENECY_EUR, TestConstants.CURRENECY_USD));
        legacy.add(bits(TestConstants.CURRENECY_USD));
        legacy.add(new BitSet());
        legacy.add(bits(TestConstants.CURRENECY_EUR));
        assertArrayEquals(new int[]{1}, UserCurrencyAccountsGenerator.createUserListForSymbol(
                legacy, spec, 10));
    }

    @Test
    void fullScanVisitsEachEligibleUserAtMostOnce() {
        final int[] codes = {TestConstants.CURRENECY_EUR, TestConstants.CURRENECY_USD};
        Arrays.sort(codes);
        final long eurBit = 1L << Arrays.binarySearch(codes, TestConstants.CURRENECY_EUR);
        final long usdBit = 1L << Arrays.binarySearch(codes, TestConstants.CURRENECY_USD);

        final UserCurrencyAccountsGenerator.CompactUserAccounts compact =
                new UserCurrencyAccountsGenerator.CompactUserAccounts(
                        codes, new long[]{0L, eurBit | usdBit, 0L, eurBit | usdBit}, 2);

        final int[] selected = compact.createUserListForSymbol(TestConstants.SYMBOLSPEC_EUR_USD, 10);
        assertEquals(2, selected.length);
        assertEquals(2, Arrays.stream(selected).distinct().count());
        for (int uid : selected) {
            assertTrue(uid == 1 || uid == 3, "unexpected uid " + uid);
        }
    }

    private static BitSet bits(int... currencyCodes) {
        final BitSet bitSet = new BitSet();
        for (int code : currencyCodes) {
            bitSet.set(code);
        }
        return bitSet;
    }
}
