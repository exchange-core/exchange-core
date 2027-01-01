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
package exchange.core2.core.common.config;

/**
 * Exchange initialization configuration
 * <p>
 * TODO use interface with different implementations for Clean, Snapshot, Journal
 */
public final class InitialStateConfiguration {

    public static InitialStateConfiguration DEFAULT = InitialStateConfiguration.cleanStart("MY_EXCHANGE");

    public static InitialStateConfiguration CLEAN_TEST = InitialStateConfiguration.cleanStart("EC0");
    /*
     * Exchange ID string.
     * Should not have special characters because it is used for file names.
     */
    private final String exchangeId;

    /*
     * SnapshotID to load.
     * Set to 0 fot clean start.
     */
    private final long snapshotId;

    private final long snapshotBaseSeq;

    /*
     * When true, discover the latest complete snapshot and its base sequence
     * from the storage folder. Intended for lastKnownStateFromJournal(exchangeId).
     * Discovery does not look at snapshot time, so it requires journalTimestampNs to be 0 or Long.MAX_VALUE.
     */
    private final boolean discoverLatestSnapshot;

    /*
     * When loading from journal, commands with an exchange time up to and including this timestamp are replayed,
     * and replay stops at the first later command. A binary message split into several commands takes effect
     * only if its last command is within the limit.
     * Set to 0 to ignore the journal, or Long.MAX_VALUE to read full available journal (or until reading error).
     * Any other value requires journaling to be disabled in SerializationConfiguration, otherwise building ExchangeCore fails.
     * Such historical replay also needs an explicitly selected snapshot taken at or before this time,
     * or a replay from the beginning; it cannot be combined with discoverLatestSnapshot.
     */
    private final long journalTimestampNs;

    /*
     * When requested loading from snapshot, and snapshot was not found - throw an exception,
     * if throwIfSnapshotNotFound true. Otherwise, will initialize empty exchange.
     */
    private final boolean throwIfSnapshotNotFound;

    public boolean fromSnapshot() {
        return snapshotId != 0 || discoverLatestSnapshot;
    }

    /**
     * Clean start configuration
     *
     * @param exchangeId Exchange ID
     * @return clean start configuration without journaling.
     */
    public static InitialStateConfiguration cleanStart(String exchangeId) {

        return InitialStateConfiguration.builder()
                .exchangeId(exchangeId)
                .snapshotId(0)
                .build();
    }

    /**
     * Clean start configuration with journaling on.
     *
     * @param exchangeId Exchange ID
     * @return clean start configuration with journaling on.
     */
    public static InitialStateConfiguration cleanStartJournaling(String exchangeId) {

        return InitialStateConfiguration.builder()
                .exchangeId(exchangeId)
                .snapshotId(0)
                .snapshotBaseSeq(0)
                .throwIfSnapshotNotFound(true)
                .build();
    }

    /**
     * Configuration that loads from snapshot, without journal replay with journaling off.
     *
     * @param exchangeId Exchange ID
     * @param snapshotId snapshot ID
     * @param baseSeq    bas seq
     * @return configuration that loads from snapshot, without journal replay with journaling off.
     */
    public static InitialStateConfiguration fromSnapshotOnly(String exchangeId, long snapshotId, long baseSeq) {

        return InitialStateConfiguration.builder()
                .exchangeId(exchangeId)
                .snapshotId(snapshotId)
                .snapshotBaseSeq(baseSeq)
                .throwIfSnapshotNotFound(true)
                .build();
    }


    /**
     * Restore the specified snapshot, replay its journal, and resume journaling.
     *
     * @param exchangeId Exchange ID
     * @param snapshotId snapshot ID
     * @param baseSeq    journal sequence at the snapshot boundary
     * @return configuration for restoring a snapshot and its journal
     */
    public static InitialStateConfiguration lastKnownStateFromJournal(String exchangeId, long snapshotId, long baseSeq) {

        return InitialStateConfiguration.builder()
                .exchangeId(exchangeId)
                .snapshotId(snapshotId)
                .snapshotBaseSeq(baseSeq)
                .throwIfSnapshotNotFound(true)
                .journalTimestampNs(Long.MAX_VALUE)
                .build();
    }

    /**
     * Restore the latest complete snapshot found on disk, replay its journal,
     * and resume journaling. Fails if no complete snapshot can be used.
     *
     * @param exchangeId Exchange ID
     * @return configuration that discovers the latest complete snapshot automatically
     */
    public static InitialStateConfiguration lastKnownStateFromJournal(String exchangeId) {
        return InitialStateConfiguration.builder()
                .exchangeId(exchangeId)
                .discoverLatestSnapshot(true)
                .throwIfSnapshotNotFound(true)
                .journalTimestampNs(Long.MAX_VALUE)
                .build();
    }

    public InitialStateConfiguration(
            String exchangeId,
            long snapshotId,
            long snapshotBaseSeq,
            long journalTimestampNs,
            boolean throwIfSnapshotNotFound) {
        this(exchangeId, snapshotId, snapshotBaseSeq, journalTimestampNs, throwIfSnapshotNotFound, false);
    }

    public InitialStateConfiguration(
            String exchangeId,
            long snapshotId,
            long snapshotBaseSeq,
            long journalTimestampNs,
            boolean throwIfSnapshotNotFound,
            boolean discoverLatestSnapshot) {
        this.exchangeId = exchangeId;
        this.snapshotId = snapshotId;
        this.snapshotBaseSeq = snapshotBaseSeq;
        this.journalTimestampNs = journalTimestampNs;
        this.throwIfSnapshotNotFound = throwIfSnapshotNotFound;
        this.discoverLatestSnapshot = discoverLatestSnapshot;
    }

    public static InitialStateConfigurationBuilder builder() {
        return new InitialStateConfigurationBuilder();
    }

    public String getExchangeId() {
        return this.exchangeId;
    }

    public long getSnapshotId() {
        return this.snapshotId;
    }

    public long getSnapshotBaseSeq() {
        return this.snapshotBaseSeq;
    }

    public boolean isDiscoverLatestSnapshot() {
        return this.discoverLatestSnapshot;
    }

    public long getJournalTimestampNs() {
        return this.journalTimestampNs;
    }

    public boolean isThrowIfSnapshotNotFound() {
        return this.throwIfSnapshotNotFound;
    }

    @Override
    public String toString() {
        return "InitialStateConfiguration(exchangeId=" + this.getExchangeId()
                + ", snapshotId=" + this.getSnapshotId()
                + ", snapshotBaseSeq=" + this.getSnapshotBaseSeq()
                + ", journalTimestampNs=" + this.getJournalTimestampNs()
                + ", throwIfSnapshotNotFound=" + this.isThrowIfSnapshotNotFound()
                + ", discoverLatestSnapshot=" + this.isDiscoverLatestSnapshot() + ")";
    }

    public static class InitialStateConfigurationBuilder {
        private String exchangeId;
        private long snapshotId;
        private long snapshotBaseSeq;
        private long journalTimestampNs;
        private boolean throwIfSnapshotNotFound;
        private boolean discoverLatestSnapshot;

        InitialStateConfigurationBuilder() {
        }

        public InitialStateConfigurationBuilder exchangeId(String exchangeId) {
            this.exchangeId = exchangeId;
            return this;
        }

        public InitialStateConfigurationBuilder snapshotId(long snapshotId) {
            this.snapshotId = snapshotId;
            return this;
        }

        public InitialStateConfigurationBuilder snapshotBaseSeq(long snapshotBaseSeq) {
            this.snapshotBaseSeq = snapshotBaseSeq;
            return this;
        }

        public InitialStateConfigurationBuilder journalTimestampNs(long journalTimestampNs) {
            this.journalTimestampNs = journalTimestampNs;
            return this;
        }

        public InitialStateConfigurationBuilder throwIfSnapshotNotFound(boolean throwIfSnapshotNotFound) {
            this.throwIfSnapshotNotFound = throwIfSnapshotNotFound;
            return this;
        }

        public InitialStateConfigurationBuilder discoverLatestSnapshot(boolean discoverLatestSnapshot) {
            this.discoverLatestSnapshot = discoverLatestSnapshot;
            return this;
        }

        public InitialStateConfiguration build() {
            return new InitialStateConfiguration(
                    this.exchangeId,
                    this.snapshotId,
                    this.snapshotBaseSeq,
                    this.journalTimestampNs,
                    this.throwIfSnapshotNotFound,
                    this.discoverLatestSnapshot);
        }

        @Override
        public String toString() {
            return "InitialStateConfiguration.InitialStateConfigurationBuilder(exchangeId=" + this.exchangeId
                    + ", snapshotId=" + this.snapshotId
                    + ", snapshotBaseSeq=" + this.snapshotBaseSeq
                    + ", journalTimestampNs=" + this.journalTimestampNs
                    + ", throwIfSnapshotNotFound=" + this.throwIfSnapshotNotFound
                    + ", discoverLatestSnapshot=" + this.discoverLatestSnapshot + ")";
        }
    }
}
