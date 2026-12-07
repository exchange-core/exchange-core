/*
 * Copyright 2019 Maksim Zheravin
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

import exchange.core2.collections.hashtable.IntLongConsumer;
import exchange.core2.core.utils.HashingUtils;
import exchange.core2.core.utils.SerializationUtils;
import net.openhft.chronicle.bytes.BytesIn;
import net.openhft.chronicle.bytes.BytesOut;
import net.openhft.chronicle.bytes.WriteBytesMarshallable;
import org.eclipse.collections.impl.map.mutable.primitive.IntLongHashMap;
import org.eclipse.collections.impl.map.mutable.primitive.IntObjectHashMap;

import java.util.Arrays;
import java.util.Objects;
import java.util.UUID;
import java.util.function.Consumer;
import java.util.function.Predicate;
import java.util.function.Supplier;

public final class UserProfile implements WriteBytesMarshallable, StateHash {

    private static final int INITIAL_ACCOUNTS_CAPACITY = 2;
    private static final int MAX_ACCOUNTS_LENGTH = (Integer.MAX_VALUE - 8) & ~1;

    // user UUID: the most and the least significant bits
    public final long uidHi;
    public final long uidLo;

    // Margin positions by symbol. Most users hold none or one, so one position is kept in a field and the
    // map (~200 bytes even when empty) is created for the second one. At most one of the two is not null;
    // the map stays until its last position is removed.
    private SymbolPositionRecord singlePosition;
    private IntObjectHashMap<SymbolPositionRecord> positionsMap;

    // protects from double adjustment
    public long adjustmentsCounter;

    // Currency accounts packed as consecutive (currency, balance) pairs in one flat array; null when empty.
    // Encapsulated here so whale accounts can later switch to sorted binary search or a separate table node.
    private long[] accounts;
    private int accountsEnd;

    public UserStatus userStatus;

    public UserProfile(long uidHi, long uidLo, UserStatus userStatus) {
        this.uidHi = uidHi;
        this.uidLo = uidLo;
        this.adjustmentsCounter = 0L;
        this.userStatus = userStatus;
    }

    public UserProfile(BytesIn bytesIn) {

        this.uidHi = bytesIn.readLong();
        this.uidLo = bytesIn.readLong();

        // positions
        final int positionsCount = bytesIn.readInt();
        if (positionsCount == 1) {
            bytesIn.readInt(); // symbol, also stored in the record
            this.singlePosition = new SymbolPositionRecord(uidHi, uidLo, bytesIn);
        } else if (positionsCount > 1) {
            this.positionsMap = new IntObjectHashMap<>(positionsCount);
            for (int i = 0; i < positionsCount; i++) {
                this.positionsMap.put(bytesIn.readInt(), new SymbolPositionRecord(uidHi, uidLo, bytesIn));
            }
        }

        // adjustmentsCounter
        this.adjustmentsCounter = bytesIn.readLong();

        // account balances, same format as SerializationUtils.readIntLongHashtable
        final int accountsCount = bytesIn.readInt();
        if (accountsCount < 0 || accountsCount > (MAX_ACCOUNTS_LENGTH >>> 1)) {
            throw new IllegalStateException("invalid accounts count: " + accountsCount);
        }
        if (accountsCount > 0) {
            final int end = accountsCount << 1;
            final long[] arr = new long[end];
            for (int i = 0; i < end; i += 2) {
                arr[i] = bytesIn.readInt();
                arr[i + 1] = bytesIn.readLong();
            }
            this.accounts = arr;
            this.accountsEnd = end;
        }

        // suspended
        this.userStatus = UserStatus.of(bytesIn.readByte());
    }

    /**
     * Returns an independent deep copy of this profile (accounts array and all position records),
     * suitable for copy-on-edit snapshot collections.
     */
    public UserProfile deepCopy() {
        return deepCopy(SymbolPositionRecord::new);
    }

    /**
     * Returns an independent deep copy of this profile, obtaining copied position records from {@code positionSupplier}
     * (for example, an {@link exchange.core2.collections.objpool.ObjectsPool}).
     */
    public UserProfile deepCopy(final Supplier<SymbolPositionRecord> positionSupplier) {
        final UserProfile copy = new UserProfile(uidHi, uidLo, userStatus);
        copy.adjustmentsCounter = adjustmentsCounter;

        final int end = accountsEnd;
        if (end > 0) {
            copy.accounts = Arrays.copyOf(accounts, end);
            copy.accountsEnd = end;
        }

        final SymbolPositionRecord single = singlePosition;
        if (single != null) {
            final SymbolPositionRecord posCopy = positionSupplier.get();
            posCopy.copyFrom(single);
            copy.singlePosition = posCopy;
        } else {
            final IntObjectHashMap<SymbolPositionRecord> map = positionsMap;
            if (map != null) {
                final IntObjectHashMap<SymbolPositionRecord> mapCopy = new IntObjectHashMap<>(map.size());
                map.forEachKeyValue((sym, pos) -> {
                    final SymbolPositionRecord posCopy = positionSupplier.get();
                    posCopy.copyFrom(pos);
                    mapCopy.put(sym, posCopy);
                });
                copy.positionsMap = mapCopy;
            }
        }

        return copy;
    }

    /**
     * @return balance for the currency, or {@code 0L} if absent
     */
    public long getAccountBalance(final int currency) {
        final long[] arr = accounts;
        final int end = accountsEnd;
        final long key = currency;
        for (int i = 0; i < end; i += 2) {
            if (arr[i] == key) {
                return arr[i + 1];
            }
        }
        return 0L;
    }

    /**
     * Sets the balance for the currency, inserting it if absent.
     */
    public void setAccountBalance(final int currency, final long balance) {
        final long[] arr = accounts;
        final int end = accountsEnd;
        final long key = currency;
        for (int i = 0; i < end; i += 2) {
            if (arr[i] == key) {
                arr[i + 1] = balance;
                return;
            }
        }
        appendAccount(key, balance);
    }

    /**
     * Adds {@code delta} to the currency balance (absent currency starts at 0) and returns the new balance.
     */
    public long addAccountBalance(final int currency, final long delta) {
        final long[] arr = accounts;
        final int end = accountsEnd;
        final long key = currency;
        for (int i = 0; i < end; i += 2) {
            if (arr[i] == key) {
                return arr[i + 1] += delta;
            }
        }
        appendAccount(key, delta);
        return delta;
    }

    private void appendAccount(final long key, final long balance) {
        long[] arr = accounts;
        final int end = accountsEnd;
        if (arr == null) {
            arr = new long[INITIAL_ACCOUNTS_CAPACITY << 1];
            accounts = arr;
        } else if (end == arr.length) {
            final int newLen = (arr.length >= (MAX_ACCOUNTS_LENGTH >>> 1))
                    ? MAX_ACCOUNTS_LENGTH
                    : arr.length << 1;
            if (newLen <= end) {
                throw new IllegalStateException("accounts array capacity exceeded");
            }
            arr = Arrays.copyOf(arr, newLen);
            accounts = arr;
        }
        arr[end] = key;
        arr[end + 1] = balance;
        accountsEnd = end + 2;
    }

    public int accountsCount() {
        return accountsEnd >>> 1;
    }

    public boolean hasNonZeroAccount() {
        final long[] arr = accounts;
        final int end = accountsEnd;
        for (int i = 0; i < end; i += 2) {
            if (arr[i + 1] != 0L) {
                return true;
            }
        }
        return false;
    }

    public void forEachAccount(final IntLongConsumer consumer) {
        final long[] arr = accounts;
        final int end = accountsEnd;
        for (int i = 0; i < end; i += 2) {
            consumer.accept((int) arr[i], arr[i + 1]);
        }
    }

    public IntLongHashMap copyAccounts() {
        final int end = accountsEnd;
        final IntLongHashMap snapshot = new IntLongHashMap(end >>> 1);
        final long[] arr = accounts;
        for (int i = 0; i < end; i += 2) {
            snapshot.put((int) arr[i], arr[i + 1]);
        }
        return snapshot;
    }

    public String accountsToString() {
        final int end = accountsEnd;
        if (end == 0) {
            return "{}";
        }
        final StringBuilder sb = new StringBuilder(end * 8);
        sb.append('{');
        final long[] arr = accounts;
        for (int i = 0; i < end; i += 2) {
            if (i > 0) {
                sb.append(", ");
            }
            sb.append((int) arr[i]).append('=').append(arr[i + 1]);
        }
        sb.append('}');
        return sb.toString();
    }

    public SymbolPositionRecord getPositionRecordOrThrowEx(int symbol) {
        final SymbolPositionRecord record = getPosition(symbol);
        if (record == null) {
            throw new IllegalStateException("not found position for symbol " + symbol);
        }
        return record;
    }

    /**
     * @return the position for the symbol, or null
     */
    public SymbolPositionRecord getPosition(final int symbol) {
        final SymbolPositionRecord single = singlePosition;
        if (single != null) {
            return single.symbol == symbol ? single : null;
        }
        final IntObjectHashMap<SymbolPositionRecord> map = positionsMap;
        return map != null ? map.get(symbol) : null;
    }

    /**
     * Adds the position under its symbol, replacing the one held for that symbol.
     */
    public void putPosition(final SymbolPositionRecord position) {
        final IntObjectHashMap<SymbolPositionRecord> map = positionsMap;
        if (map != null) {
            map.put(position.symbol, position);
        } else if (singlePosition == null || singlePosition.symbol == position.symbol) {
            singlePosition = position;
        } else {
            final IntObjectHashMap<SymbolPositionRecord> created = new IntObjectHashMap<>();
            created.put(singlePosition.symbol, singlePosition);
            created.put(position.symbol, position);
            singlePosition = null;
            positionsMap = created;
        }
    }

    /**
     * Removes the position for the symbol, if any.
     */
    public void removePosition(final int symbol) {
        final SymbolPositionRecord single = singlePosition;
        if (single != null) {
            if (single.symbol == symbol) {
                singlePosition = null;
            }
            return;
        }
        final IntObjectHashMap<SymbolPositionRecord> map = positionsMap;
        if (map != null) {
            map.remove(symbol);
            if (map.isEmpty()) {
                positionsMap = null;
            }
        }
    }

    public int positionsCount() {
        if (singlePosition != null) {
            return 1;
        }
        return positionsMap != null ? positionsMap.size() : 0;
    }

    /**
     * Hot loops use this and {@link #getPositionsMap()} directly to avoid lambdas: one of them is null.
     *
     * @return the position held outside the map, or null
     */
    public SymbolPositionRecord getSinglePosition() {
        return singlePosition;
    }

    /**
     * @return the positions map (two or more positions, or one left after removals), or null
     */
    public IntObjectHashMap<SymbolPositionRecord> getPositionsMap() {
        return positionsMap;
    }

    public void forEachPosition(final Consumer<SymbolPositionRecord> consumer) {
        if (singlePosition != null) {
            consumer.accept(singlePosition);
        } else if (positionsMap != null) {
            positionsMap.forEachValue(consumer::accept);
        }
    }

    public boolean anyPosition(final Predicate<SymbolPositionRecord> predicate) {
        if (singlePosition != null) {
            return predicate.test(singlePosition);
        }
        return positionsMap != null && positionsMap.anySatisfy(predicate::test);
    }

    @Override
    public void writeMarshallable(BytesOut bytes) {

        bytes.writeLong(uidHi);
        bytes.writeLong(uidLo);

        // positions, same format as SerializationUtils.marshallIntHashMap
        if (singlePosition != null) {
            bytes.writeInt(1);
            bytes.writeInt(singlePosition.symbol);
            singlePosition.writeMarshallable(bytes);
        } else if (positionsMap != null) {
            SerializationUtils.marshallIntHashMap(positionsMap, bytes);
        } else {
            bytes.writeInt(0);
        }

        // adjustmentsCounter
        bytes.writeLong(adjustmentsCounter);

        // account balances, same format as SerializationUtils.marshallIntLongHashtable
        final int end = accountsEnd;
        bytes.writeInt(end >>> 1);
        final long[] arr = accounts;
        for (int i = 0; i < end; i += 2) {
            bytes.writeInt((int) arr[i]);
            bytes.writeLong(arr[i + 1]);
        }

        // suspended
        bytes.writeByte(userStatus.getCode());
    }


    // allocates; for reports and logs
    public UUID uid() {
        return new UUID(uidHi, uidLo);
    }

    @Override
    public String toString() {
        return "UserProfile{" +
                "uid=" + uid() +
                ", positions=" + positionsCount() +
                ", accounts=" + accountsToString() +
                ", adjustmentsCounter=" + adjustmentsCounter +
                ", userStatus=" + userStatus +
                '}';
    }

    @Override
    public int stateHash() {
        return Objects.hash(
                uidHi,
                uidLo,
                positionsStateHash(),
                adjustmentsCounter,
                accountsStateHash(),
                userStatus.hashCode());
    }

    // same value as IntLongHashMap.hashCode() over all account balances
    private int accountsStateHash() {
        int result = 0;
        final long[] arr = accounts;
        final int end = accountsEnd;
        for (int i = 0; i < end; i += 2) {
            result += Integer.hashCode((int) arr[i]) ^ Long.hashCode(arr[i + 1]);
        }
        return result;
    }

    // same value as HashingUtils.stateHash(IntObjectHashMap) over all positions
    private int positionsStateHash() {
        if (singlePosition != null) {
            return Long.hashCode(Objects.hash(singlePosition.symbol, singlePosition.stateHash()));
        }
        return positionsMap != null ? HashingUtils.stateHash(positionsMap) : Long.hashCode(0L);
    }
}
