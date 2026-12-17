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
package exchange.core2.tests.util;

import exchange.core2.core.common.CoreSymbolSpecification;
import exchange.core2.core.common.SymbolType;
import org.apache.commons.math3.distribution.ParetoDistribution;
import org.apache.commons.math3.distribution.RealDistribution;
import org.apache.commons.math3.random.JDKRandomGenerator;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.*;

public final class UserCurrencyAccountsGenerator {

    private static final Logger log = LoggerFactory.getLogger(UserCurrencyAccountsGenerator.class);

    /**
     * Allocates the requested number of currency accounts across generated users.
     * The number of users depends on how many currencies each user receives.
     *
     * @param accountsToCreate total number of currency accounts to generate
     * @param currencies currencies available to each generated user
     * @return each user's currency set indexed by UID, with an empty entry at index zero
     */
    public static List<BitSet> generateUsers(final int accountsToCreate, Collection<Integer> currencies) {
        log.debug("Generating users with {} accounts ({} currencies)...", accountsToCreate, currencies.size());
        final ExecutionTime executionTime = new ExecutionTime();
        final List<BitSet> result = new ArrayList<>();
        result.add(new BitSet()); // uid=0 no accounts

        final Random rand = new Random(1);

        final RealDistribution paretoDistribution = new ParetoDistribution(new JDKRandomGenerator(0), 1, 1.5);
        final int[] currencyCodes = currencyCodes(accountsToCreate, currencies);

        int totalAccountsQuota = accountsToCreate;
        while (totalAccountsQuota > 0) {
            // TODO prefer some currencies more
            final int accountsToOpen = Math.min(Math.min(1 + (int) paretoDistribution.sample(), currencyCodes.length), totalAccountsQuota);
            final BitSet bitSet = new BitSet();
            do {
                final int currencyCode = currencyCodes[rand.nextInt(currencyCodes.length)];
                bitSet.set(currencyCode);
            } while (bitSet.cardinality() != accountsToOpen);

            totalAccountsQuota -= accountsToOpen;
            result.add(bitSet);

//            log.debug("{}", bitSet);

        }

        log.debug("Generated {} users with {} accounts up to {} different currencies in {}", result.size(), accountsToCreate, currencies.size(), executionTime.getTimeFormatted());
        return result;
    }

    private static int[] currencyCodes(final int accountsToCreate, final Collection<Integer> currencies) {
        if (accountsToCreate < 0 || (accountsToCreate > 0 && currencies.isEmpty())) {
            throw new IllegalArgumentException("Invalid account count or empty currency set");
        }
        // Never request more distinct accounts than the sampling pool can provide.
        return currencies.stream().mapToInt(Integer::intValue).distinct().toArray();
    }

    /**
     * Compact bitmask representation of generated user currency accounts (up to 64 distinct currencies).
     * Stores one 64-bit mask per user instead of a sparse {@link BitSet} indexed by ISO currency codes up to 4150.
     * Bit {@code b} in {@code userMasks[uid]} corresponds to {@code sortedCurrencyCodes[b]}.
     */
    public static final class CompactUserAccounts {
        private final int[] sortedCurrencyCodes;
        private final long[] userMasks;
        private final int totalAccounts;

        CompactUserAccounts(final int[] sortedCurrencyCodes, final long[] userMasks, final int totalAccounts) {
            this.sortedCurrencyCodes = sortedCurrencyCodes;
            this.userMasks = userMasks;
            this.totalAccounts = totalAccounts;
        }

        public int size() {
            return userMasks.length;
        }

        public int numUsers() {
            return userMasks.length - 1;
        }

        public int totalAccounts() {
            return totalAccounts;
        }

        public int[] getSortedCurrencyCodes() {
            return sortedCurrencyCodes;
        }

        public long[] getUserMasks() {
            return userMasks;
        }

        public int[] createUserListForSymbol(final CoreSymbolSpecification spec, final int symbolMessagesExpected) {
            final int quoteBit = Arrays.binarySearch(sortedCurrencyCodes, spec.quoteCurrency);
            if (quoteBit < 0 || numUsers() == 0) {
                return new int[0];
            }
            long requiredMask = 1L << quoteBit;
            if (spec.type != SymbolType.FUTURES_CONTRACT) {
                final int baseBit = Arrays.binarySearch(sortedCurrencyCodes, spec.baseCurrency);
                if (baseBit < 0) {
                    return new int[0];
                }
                requiredMask |= 1L << baseBit;
            }

            final int totalUsersPlusZero = userMasks.length;
            final int numUsersToSelect = Math.min(totalUsersPlusZero, Math.max(2, symbolMessagesExpected / 5));
            final int[] uids = new int[numUsersToSelect];
            int count = 0;

            final Random rand = new Random(spec.symbolId);
            int uid = 1 + rand.nextInt(totalUsersPlusZero - 1);
            int c = 0;
            do {
                if ((userMasks[uid] & requiredMask) == requiredMask) {
                    uids[count++] = uid;
                }
                if (++uid == totalUsersPlusZero) {
                    uid = 1;
                }
                c++;
            } while (count < numUsersToSelect && c < totalUsersPlusZero);

            return count == uids.length ? uids : Arrays.copyOf(uids, count);
        }

        public List<BitSet> toBitSetList() {
            final List<BitSet> list = new ArrayList<>(userMasks.length);
            for (final long maskVal : userMasks) {
                final BitSet bs = new BitSet();
                long m = maskVal;
                while (m != 0L) {
                    final int bit = Long.numberOfTrailingZeros(m);
                    bs.set(sortedCurrencyCodes[bit]);
                    m &= m - 1L;
                }
                list.add(bs);
            }
            return list;
        }
    }

    /**
     * Generates the exact same user-to-currencies mapping as {@link #generateUsers(int, Collection)} in a compact
     * {@code long[]} bitmask form (8 bytes per user instead of ~560 bytes per {@link BitSet}).
     */
    public static CompactUserAccounts generateUsersCompact(final int accountsToCreate, final Collection<Integer> currencies) {
        log.debug("Generating users (compact) with {} accounts ({} currencies)...", accountsToCreate, currencies.size());
        final ExecutionTime executionTime = new ExecutionTime();

        final int[] rawCodes = currencyCodes(accountsToCreate, currencies);
        final int[] sortedCodes = rawCodes.clone();
        Arrays.sort(sortedCodes);
        if (sortedCodes.length > Long.SIZE) {
            throw new IllegalArgumentException("CompactUserAccounts supports at most 64 distinct currencies, got " + sortedCodes.length);
        }

        final int[] rawToSortedBit = new int[rawCodes.length];
        for (int i = 0; i < rawCodes.length; i++) {
            rawToSortedBit[i] = Arrays.binarySearch(sortedCodes, rawCodes[i]);
        }

        // Mean of Pareto(1, 1.5) is 3, plus 1 -> ~3.3 accounts/user on average; size slightly above to avoid resizing.
        int capacity = Math.max(16, (int) (accountsToCreate / 3L) + 1024);
        long[] masks = new long[capacity];
        int size = 1; // uid=0 has no accounts (mask 0L)

        final Random rand = new Random(1);
        final RealDistribution paretoDistribution = new ParetoDistribution(new JDKRandomGenerator(0), 1, 1.5);

        int totalAccountsQuota = accountsToCreate;
        while (totalAccountsQuota > 0) {
            final int accountsToOpen = Math.min(Math.min(1 + (int) paretoDistribution.sample(), sortedCodes.length), totalAccountsQuota);
            long mask = 0L;
            do {
                final int bit = rawToSortedBit[rand.nextInt(rawCodes.length)];
                mask |= 1L << bit;
            } while (Long.bitCount(mask) != accountsToOpen);

            totalAccountsQuota -= accountsToOpen;
            if (size == masks.length) {
                masks = Arrays.copyOf(masks, masks.length + Math.max(16, masks.length >>> 1));
            }
            masks[size++] = mask;
        }

        final long[] trimmed = (size == masks.length) ? masks : Arrays.copyOf(masks, size);
        log.debug("Generated {} users with {} accounts up to {} different currencies in {}",
                trimmed.length, accountsToCreate, currencies.size(), executionTime.getTimeFormatted());
        return new CompactUserAccounts(sortedCodes, trimmed, accountsToCreate);
    }

    public static int[] createUserListForSymbol(final List<BitSet> users2currencies, final CoreSymbolSpecification spec, int symbolMessagesExpected) {

        if (users2currencies.size() <= 1) {
            return new int[0];
        }

        // Target one eligible user per five expected commands, with a minimum target of two if the pool allows.
        int numUsersToSelect = Math.min(users2currencies.size(), Math.max(2, symbolMessagesExpected / 5));

        final int[] uids = new int[numUsersToSelect];
        int count = 0;
        final Random rand = new Random(spec.symbolId);
        int uid = 1 + rand.nextInt(users2currencies.size() - 1);
        int c = 0;
        do {
            BitSet accounts = users2currencies.get(uid);
            if (accounts.get(spec.quoteCurrency) && (spec.type == SymbolType.FUTURES_CONTRACT || accounts.get(spec.baseCurrency))) {
                uids[count++] = uid;
            }
            if (++uid == users2currencies.size()) {
                uid = 1;
            }
            //uid = 1 + rand.nextInt(users2currencies.size() - 1);

            c++;
        } while (count < numUsersToSelect && c < users2currencies.size());

//        int expectedUsers = symbolMessagesExpected / 20000;
//        if (uids.size() < Math.max(2, expectedUsers)) {
//            // less than 2 uids
//            throw new IllegalStateException("Insufficient accounts density - can not find more than " + uids.size() + " matching users for symbol " + spec.symbolId
//                    + " total users:" + users2currencies.size()
//                    + " symbolMessagesExpected=" + symbolMessagesExpected
//                    + " numUsersToSelect=" + numUsersToSelect);
//        }

//        log.debug("sym: " + spec.symbolId + " " + spec.type + " uids:" + uids.size() + " msg=" + symbolMessagesExpected + " numUsersToSelect=" + numUsersToSelect + " c=" + c);

        return count == uids.length ? uids : Arrays.copyOf(uids, count);
    }


}
