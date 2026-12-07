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
package exchange.core2.core.common;

import exchange.core2.core.utils.HashingUtils;
import exchange.core2.core.utils.SerializationUtils;
import exchange.core2.tests.util.TestConstants;
import net.openhft.chronicle.bytes.Bytes;
import org.eclipse.collections.impl.map.mutable.primitive.IntLongHashMap;
import org.eclipse.collections.impl.map.mutable.primitive.IntObjectHashMap;
import org.junit.jupiter.api.Test;

import java.util.ArrayDeque;
import java.util.Deque;
import java.util.Objects;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

class UserProfileAccountsAndCopyTest {

    private static final UUID UID = TestConstants.uidOf(99);

    private static UserProfile newProfile() {
        return new UserProfile(UID.getMostSignificantBits(), UID.getLeastSignificantBits(), UserStatus.ACTIVE);
    }

    private static SymbolPositionRecord position(int symbol, int currency, long openVolume, long profit) {
        final SymbolPositionRecord record = new SymbolPositionRecord();
        record.initialize(UID.getMostSignificantBits(), UID.getLeastSignificantBits(), symbol, currency);
        record.direction = PositionDirection.LONG;
        record.openVolume = openVolume;
        record.openPriceSum = openVolume * 100L;
        record.profit = profit;
        record.pendingBuySize = 3L;
        record.pendingSellSize = 2L;
        return record;
    }

    @Test
    void emptyProfileHasNoAccounts() {
        final UserProfile profile = newProfile();
        assertEquals(0, profile.accountsCount());
        assertEquals(0L, profile.getAccountBalance(0));
        assertEquals(0L, profile.getAccountBalance(1));
        assertFalse(profile.hasNonZeroAccount());
        assertTrue(profile.copyAccounts().isEmpty());
        assertEquals("{}", profile.accountsToString());
    }

    @Test
    void supportsEdgeCurrenciesNegativeBalancesZeroesAndGrowth() {
        final UserProfile profile = newProfile();

        // edge currency ids, including 0 and negative ints
        assertEquals(0L, profile.addAccountBalance(0, 0L));
        assertEquals(1, profile.accountsCount());
        assertFalse(profile.hasNonZeroAccount());

        assertEquals(-500L, profile.addAccountBalance(Integer.MIN_VALUE, -500L));
        assertTrue(profile.hasNonZeroAccount());
        assertEquals(-500L, profile.getAccountBalance(Integer.MIN_VALUE));

        profile.setAccountBalance(Integer.MAX_VALUE, Long.MAX_VALUE);
        profile.setAccountBalance(-1, Long.MIN_VALUE);
        assertEquals(Long.MAX_VALUE, profile.getAccountBalance(Integer.MAX_VALUE));
        assertEquals(Long.MIN_VALUE, profile.getAccountBalance(-1));

        // grow past several power-of-2 boundaries (2 -> 4 -> 8 -> 16 -> 32 -> 64)
        for (int c = 1; c <= 50; c++) {
            assertEquals(c * 10L, profile.addAccountBalance(c, c * 10L));
        }
        assertEquals(54, profile.accountsCount());
        for (int c = 1; c <= 50; c++) {
            assertEquals(c * 10L, profile.getAccountBalance(c));
            assertEquals(c * 15L, profile.addAccountBalance(c, c * 5L));
        }

        // zeroing all entries leaves hasNonZeroAccount == false while keeping entries
        final UserProfile zeroed = newProfile();
        zeroed.setAccountBalance(1, 100L);
        zeroed.setAccountBalance(2, -50L);
        assertTrue(zeroed.hasNonZeroAccount());
        zeroed.addAccountBalance(1, -100L);
        assertTrue(zeroed.hasNonZeroAccount());
        zeroed.addAccountBalance(2, 50L);
        assertFalse(zeroed.hasNonZeroAccount());
        assertEquals(2, zeroed.accountsCount());
        assertEquals(0L, zeroed.getAccountBalance(1));
        assertEquals(0L, zeroed.getAccountBalance(2));
    }

    @Test
    void forEachAccountMatchesCopyAccounts() {
        final UserProfile profile = newProfile();
        profile.setAccountBalance(10, 1000L);
        profile.setAccountBalance(0, -250L);
        profile.setAccountBalance(42, 0L);
        profile.setAccountBalance(7, 999_999L);

        final IntLongHashMap visited = new IntLongHashMap();
        profile.forEachAccount((c, b) -> {
            assertFalse(visited.containsKey(c), "duplicate currency: " + c);
            visited.put(c, b);
        });
        assertEquals(profile.copyAccounts(), visited);
        assertEquals(4, visited.size());
    }

    @Test
    void stateHashMatchesIntLongHashMapIndependentOfInsertionOrder() {
        final int[] currencies = {0, -1, 1, 42, Integer.MIN_VALUE, Integer.MAX_VALUE};
        final long[] balances = {0L, -1L, 1234567890123L, -9876543210L, Long.MIN_VALUE, Long.MAX_VALUE};

        final UserProfile forward = newProfile();
        final UserProfile reverse = newProfile();
        final IntLongHashMap reference = new IntLongHashMap();

        for (int i = 0; i < currencies.length; i++) {
            forward.setAccountBalance(currencies[i], balances[i]);
            reference.put(currencies[i], balances[i]);
        }
        for (int i = currencies.length - 1; i >= 0; i--) {
            reverse.setAccountBalance(currencies[i], balances[i]);
        }

        final int expected = Objects.hash(
                UID.getMostSignificantBits(),
                UID.getLeastSignificantBits(),
                HashingUtils.stateHash(new IntObjectHashMap<>()),
                0L,
                reference.hashCode(),
                UserStatus.ACTIVE.hashCode());

        assertEquals(expected, forward.stateHash());
        assertEquals(expected, reverse.stateHash());
    }

    @Test
    void serializationRoundTripKeepsWireFormatAndHandlesOddSizes() {
        final int[] counts = {0, 1, 3, 40};
        for (int count : counts) {
            final UserProfile profile = newProfile();
            profile.adjustmentsCounter = 77L + count;
            final IntLongHashMap refAccounts = new IntLongHashMap();
            for (int i = 0; i < count; i++) {
                final int currency = 100 + i;
                final long balance = (i % 3 == 0 ? -1L : 1L) * (1000L + i * 17L);
                profile.setAccountBalance(currency, balance);
                refAccounts.put(currency, balance);
            }

            final Bytes<?> bytes = Bytes.allocateElasticOnHeap(1024);
            final Bytes<?> refBytes = Bytes.allocateElasticOnHeap(1024);
            try {
                profile.writeMarshallable(bytes);

                refBytes.writeLong(UID.getMostSignificantBits());
                refBytes.writeLong(UID.getLeastSignificantBits());
                refBytes.writeInt(0); // positions
                refBytes.writeLong(profile.adjustmentsCounter);
                SerializationUtils.marshallIntLongHashMap(refAccounts, refBytes);
                refBytes.writeByte(profile.userStatus.getCode());

                assertEquals(refBytes.readRemaining(), bytes.readRemaining(), "count=" + count);
                if (count <= 1) {
                    assertEquals(refBytes.toHexString(), bytes.toHexString(), "count=" + count);
                }

                final UserProfile restored = new UserProfile(bytes);
                assertEquals(0, bytes.readRemaining());
                assertEquals(profile.stateHash(), restored.stateHash(), "count=" + count);
                assertEquals(refAccounts, restored.copyAccounts(), "count=" + count);

                // appending after restoring an exact-sized (including odd) array must grow cleanly
                restored.setAccountBalance(9999, 555L);
                assertEquals(count + 1, restored.accountsCount());
                assertEquals(555L, restored.getAccountBalance(9999));
            } finally {
                bytes.releaseLast();
                refBytes.releaseLast();
            }
        }

        // negative count is rejected
        final Bytes<?> badBytes = Bytes.allocateElasticOnHeap(64);
        try {
            badBytes.writeLong(UID.getMostSignificantBits());
            badBytes.writeLong(UID.getLeastSignificantBits());
            badBytes.writeInt(0);
            badBytes.writeLong(0L);
            badBytes.writeInt(-1);
            assertThrows(IllegalStateException.class, () -> new UserProfile(badBytes));
        } finally {
            badBytes.releaseLast();
        }
    }

    @Test
    void deepCopyIsolatesAccountsPositionsAndMetadata() {
        // 1. empty profile
        final UserProfile empty = newProfile();
        final UserProfile emptyCopy = empty.deepCopy();
        assertNotSame(empty, emptyCopy);
        assertEquals(empty.stateHash(), emptyCopy.stateHash());
        emptyCopy.setAccountBalance(1, 50L);
        assertEquals(0, empty.accountsCount());

        // 2. single position (outside positionsMap) + accounts
        final UserProfile single = newProfile();
        single.adjustmentsCounter = 12L;
        single.setAccountBalance(1, 1000L);
        single.setAccountBalance(2, 2000L);
        single.putPosition(position(10, 1, 5, 40));

        final UserProfile singleCopy = single.deepCopy();
        assertEquals(single.stateHash(), singleCopy.stateHash());
        assertNotNull(singleCopy.getSinglePosition());
        assertNull(singleCopy.getPositionsMap());
        assertNotSame(single.getSinglePosition(), singleCopy.getSinglePosition());

        // mutate copy thoroughly
        singleCopy.adjustmentsCounter = 99L;
        singleCopy.userStatus = UserStatus.SUSPENDED;
        singleCopy.addAccountBalance(1, 500L);
        singleCopy.setAccountBalance(3, 3000L);
        singleCopy.setAccountBalance(4, 4000L);
        singleCopy.getSinglePosition().openVolume = 999L;
        singleCopy.getSinglePosition().profit = -123L;
        singleCopy.putPosition(position(20, 2, 7, 10));

        // original untouched
        assertEquals(12L, single.adjustmentsCounter);
        assertEquals(UserStatus.ACTIVE, single.userStatus);
        assertEquals(2, single.accountsCount());
        assertEquals(1000L, single.getAccountBalance(1));
        assertEquals(2000L, single.getAccountBalance(2));
        assertEquals(0L, single.getAccountBalance(3));
        assertEquals(1, single.positionsCount());
        assertEquals(5L, single.getSinglePosition().openVolume);
        assertEquals(40L, single.getSinglePosition().profit);

        // 3. multiple positions (positionsMap) with pooled supplier
        final UserProfile multi = newProfile();
        multi.setAccountBalance(1, 500L);
        multi.setAccountBalance(2, 600L);
        multi.setAccountBalance(3, 700L);
        multi.putPosition(position(10, 1, 5, 10));
        multi.putPosition(position(20, 2, 8, -20));
        multi.putPosition(position(30, 3, 12, 30));

        final Deque<SymbolPositionRecord> pool = new ArrayDeque<>();
        final SymbolPositionRecord pooled1 = new SymbolPositionRecord();
        final SymbolPositionRecord pooled2 = new SymbolPositionRecord();
        final SymbolPositionRecord pooled3 = new SymbolPositionRecord();
        pool.add(pooled1);
        pool.add(pooled2);
        pool.add(pooled3);

        final UserProfile multiCopy = multi.deepCopy(pool::removeFirst);
        assertTrue(pool.isEmpty(), "all pooled records should be consumed");
        assertEquals(multi.stateHash(), multiCopy.stateHash());
        assertNull(multiCopy.getSinglePosition());
        assertNotNull(multiCopy.getPositionsMap());
        assertNotSame(multi.getPositionsMap(), multiCopy.getPositionsMap());
        for (int sym : new int[]{10, 20, 30}) {
            assertNotSame(multi.getPosition(sym), multiCopy.getPosition(sym));
            assertEquals(multi.getPosition(sym).stateHash(), multiCopy.getPosition(sym).stateHash());
        }

        // mutate original -> copy must remain unchanged
        final int copyHashBefore = multiCopy.stateHash();
        multi.addAccountBalance(2, 9999L);
        multi.getPosition(20).openVolume = 777L;
        multi.removePosition(30);
        assertEquals(copyHashBefore, multiCopy.stateHash());
        assertEquals(600L, multiCopy.getAccountBalance(2));
        assertEquals(8L, multiCopy.getPosition(20).openVolume);
        assertNotNull(multiCopy.getPosition(30));
    }
}
