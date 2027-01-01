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
package exchange.core2.core.processors.journaling;

import exchange.core2.tests.util.TestConstants;
import com.lmax.disruptor.RingBuffer;
import exchange.core2.core.ExchangeApi;
import exchange.core2.core.ExchangeCore;
import exchange.core2.core.common.Order;
import exchange.core2.core.common.OrderAction;
import exchange.core2.core.common.OrderFees;
import exchange.core2.core.common.OrderType;
import exchange.core2.core.common.cmd.OrderCommand;
import exchange.core2.core.common.cmd.OrderCommandType;
import exchange.core2.core.common.config.ExchangeConfiguration;
import exchange.core2.core.common.config.InitialStateConfiguration;
import exchange.core2.core.common.config.PerformanceConfiguration;
import exchange.core2.core.common.config.PipelineType;
import exchange.core2.core.common.config.SerializationConfiguration;
import exchange.core2.core.orderbook.OrderBookDirectImpl.DirectOrder;
import net.jpountz.lz4.LZ4Compressor;
import net.openhft.chronicle.bytes.Bytes;
import net.jpountz.lz4.LZ4Factory;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.Arrays;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class DiskSerializationProcessorTest {


    @Test
    void generatedSnapshotIdsIncreaseAcrossRestartsAndAvoidExplicitIds(@TempDir Path journalDirectory) throws IOException {
        final var compressor = LZ4Factory.fastestJavaInstance().fastCompressor();
        final String exchangeId = "generated";
        Files.writeString(journalDirectory.resolve(exchangeId + "_snapshot_5_ME0.ecs"), "");
        Files.writeString(journalDirectory.resolve(exchangeId + "_snapshot_5_RE0.ecs"), "");
        Files.writeString(journalDirectory.resolve(exchangeId + ".eca"),
                "0 seq=1 timestampNs=1 snapshotId=5 type=RE instance=0 journalSeq=50\n");

        final InitialStateConfiguration cfg = InitialStateConfiguration.cleanStartJournaling(exchangeId);
        final var processor = createProcessor(journalDirectory, cfg, compressor);
        assertEquals(6L, processor.generateSnapshotId());
        assertEquals(7L, processor.generateSnapshotId());
        processor.registerSnapshotId(20L);
        assertEquals(21L, processor.generateSnapshotId());

        Files.writeString(journalDirectory.resolve(exchangeId + "_snapshot_20_ME0.ecs"), "");
        Files.writeString(journalDirectory.resolve(exchangeId + ".eca"),
                "0 seq=2 timestampNs=2 snapshotId=20 type=RE instance=0 journalSeq=60\n",
                StandardOpenOption.APPEND);
        final var restarted = createProcessor(journalDirectory, cfg, compressor);
        assertEquals(21L, restarted.generateSnapshotId());
    }

    @Test
    void generatedIdSkipsAnOrphanJournal(@TempDir Path journalDirectory) throws IOException {
        final var compressor = LZ4Factory.fastestJavaInstance().fastCompressor();
        Files.createFile(journalDirectory.resolve("generated_journal_1_0001.ecj"));
        final var cfg = InitialStateConfiguration.cleanStartJournaling("generated");
        final var processor = createProcessor(journalDirectory, cfg, compressor);
        assertEquals(2L, processor.generateSnapshotId());
    }

    @Test
    void generatedIdFailsClearlyWhenScanIsIncomplete(@TempDir Path journalDirectory) throws IOException {
        final var compressor = LZ4Factory.fastestJavaInstance().fastCompressor();
        final String exchangeId = "unreadable";
        Files.createDirectory(journalDirectory.resolve(exchangeId + ".eca"));
        final var cfg = InitialStateConfiguration.cleanStartJournaling(exchangeId);
        final var processor = createProcessor(journalDirectory, cfg, compressor);
        final var ex = assertThrows(IllegalStateException.class, processor::generateSnapshotId);
        assertTrue(ex.getMessage().contains("unreadable.eca") && ex.getMessage().contains("explicit nonzero dumpId"),
                ex.getMessage());
        processor.registerSnapshotId(10L);
        final var stillFailing = assertThrows(IllegalStateException.class, processor::generateSnapshotId);
        assertTrue(stillFailing.getMessage().contains("explicit nonzero dumpId"), stillFailing.getMessage());
    }

    @Test
    void lateDirectoryReadFailureDisablesAutomaticIds(@TempDir Path journalDirectory) {
        final var compressor = LZ4Factory.fastestJavaInstance().fastCompressor();
        final var cfg = InitialStateConfiguration.cleanStartJournaling("scan");
        final var listing = Stream.concat(
                Stream.of(journalDirectory.resolve("scan_journal_7_0001.ecj")),
                Stream.<Path>generate(() -> {
                    throw new UncheckedIOException(new IOException("simulated read failure"));
                }));

        final DiskSerializationProcessor processor;
        try (var files = org.mockito.Mockito.mockStatic(Files.class, call -> {
            if (call.getMethod().getName().equals("list") && journalDirectory.equals(call.getArgument(0))) {
                return listing;
            }
            return call.callRealMethod();
        })) {
            processor = createProcessor(journalDirectory, cfg, compressor);
        }

        processor.registerSnapshotId(10L);
        final var ex = assertThrows(IllegalStateException.class, processor::generateSnapshotId);
        assertTrue(ex.getMessage().contains("simulated read failure"), ex.getMessage());
    }


    @Test
    void autoSelectsLatestCompleteSnapshotAndSkipsIncomplete(@TempDir Path journalDirectory) throws IOException {
        final var compressor = LZ4Factory.fastestJavaInstance().fastCompressor();
        final String exchangeId = "auto";
        writeSnapshotFile(journalDirectory, exchangeId, 7, "ME", 0);
        writeSnapshotFile(journalDirectory, exchangeId, 7, "RE", 0);
        writeSnapshotFile(journalDirectory, exchangeId, 8, "ME", 0); // interrupted: no RE part
        Files.writeString(journalDirectory.resolve(exchangeId + ".eca"),
                logLine(7, "ME", 0, "100") + logLine(7, "RE", 0, "100") + logLine(8, "ME", 0, "200"));

        final InitialStateConfiguration cfg = InitialStateConfiguration.lastKnownStateFromJournal(exchangeId);
        final var processor = createProcessor(journalDirectory, cfg, compressor);
        assertEquals(7L, processor.resolveSnapshotId(cfg));
        assertEquals(100L, processor.resolveSnapshotBaseSeq(cfg));
    }


    @Test
    void autoSelectsHighestJournalSeqNotHighestId(@TempDir Path journalDirectory) throws IOException {
        final var compressor = LZ4Factory.fastestJavaInstance().fastCompressor();
        final String exchangeId = "ranked";
        writeSnapshotFile(journalDirectory, exchangeId, 101, "ME", 0);
        writeSnapshotFile(journalDirectory, exchangeId, 101, "RE", 0);
        writeSnapshotFile(journalDirectory, exchangeId, 50, "ME", 0);
        writeSnapshotFile(journalDirectory, exchangeId, 50, "RE", 0);
        Files.writeString(journalDirectory.resolve(exchangeId + ".eca"),
                logLine(101, "ME", 0, "100") + logLine(101, "RE", 0, "100")
                        + logLine(50, "ME", 0, "150") + logLine(50, "RE", 0, "150")
                        + logLine(6, "ME", 0, "200") + logLine(6, "RE", 0, "200"));

        final InitialStateConfiguration cfg = InitialStateConfiguration.lastKnownStateFromJournal(exchangeId);
        final var processor = createProcessor(journalDirectory, cfg, compressor);
        assertEquals(50L, processor.resolveSnapshotId(cfg));
        assertEquals(150L, processor.resolveSnapshotBaseSeq(cfg));
    }

    @Test
    void discoversANegativeSnapshotId(@TempDir Path journalDirectory) throws IOException {
        assertLatest(journalDirectory, -50, 200, new long[][]{{101, 100}, {-50, 200}});
    }

    @Test
    void ignoresATieBelowTheHighestSequence(@TempDir Path journalDirectory) throws IOException {
        assertLatest(journalDirectory, 101, 200, new long[][]{{103, 100}, {102, 100}, {101, 200}});
    }

    @Test
    void ignoresAZeroSnapshotId(@TempDir Path journalDirectory) throws IOException {
        assertLatest(journalDirectory, 101, 100, new long[][]{{101, 100}, {0, 200}});
    }

    private static void assertLatest(Path journalDirectory, long expectedId, long expectedBaseSeq,
                                     long[][] snapshots) throws IOException {
        final String exchangeId = "ranked";
        final var log = new StringBuilder();
        for (final long[] pair : snapshots) {
            for (final String type : new String[]{"ME", "RE"}) {
                writeSnapshotFile(journalDirectory, exchangeId, pair[0], type, 0);
                log.append(logLine(pair[0], type, 0, Long.toString(pair[1])));
            }
        }
        Files.writeString(journalDirectory.resolve(exchangeId + ".eca"), log.toString());
        final InitialStateConfiguration cfg = InitialStateConfiguration.lastKnownStateFromJournal(exchangeId);
        final var processor = createProcessor(journalDirectory, cfg,
                LZ4Factory.fastestJavaInstance().fastCompressor());
        assertEquals(expectedId, processor.resolveSnapshotId(cfg));
        assertEquals(expectedBaseSeq, processor.resolveSnapshotBaseSeq(cfg));
    }

    @Test
    void autoFailsClearlyWhenJournalSeqDoesNotOrderSnapshots(@TempDir Path journalDirectory) throws IOException {
        final var compressor = LZ4Factory.fastestJavaInstance().fastCompressor();
        final String exchangeId = "tied";
        writeSnapshotFile(journalDirectory, exchangeId, 7, "ME", 0);
        writeSnapshotFile(journalDirectory, exchangeId, 7, "RE", 0);
        writeSnapshotFile(journalDirectory, exchangeId, 8, "ME", 0);
        writeSnapshotFile(journalDirectory, exchangeId, 8, "RE", 0);
        Files.writeString(journalDirectory.resolve(exchangeId + ".eca"),
                logLine(7, "ME", 0, "100") + logLine(7, "RE", 0, "100")
                        + logLine(8, "ME", 0, "100") + logLine(8, "RE", 0, "100"));

        final InitialStateConfiguration cfg = InitialStateConfiguration.lastKnownStateFromJournal(exchangeId);
        final var ex = assertThrows(IllegalStateException.class,
                () -> createProcessor(journalDirectory, cfg, compressor));
        assertTrue(ex.getMessage().contains("same journalSeq"), ex.getMessage());
    }

    @Test
    void autoAcceptsValidLastMainLogLineWithoutNewline(@TempDir Path journalDirectory) throws IOException {
        final var compressor = LZ4Factory.fastestJavaInstance().fastCompressor();
        final String exchangeId = "trimmed";
        writeSnapshotFile(journalDirectory, exchangeId, 7, "ME", 0);
        writeSnapshotFile(journalDirectory, exchangeId, 7, "RE", 0);
        final String content = logLine(7, "ME", 0, "100") + logLine(7, "RE", 0, "100");
        Files.writeString(journalDirectory.resolve(exchangeId + ".eca"),
                content.substring(0, content.length() - 1));

        final InitialStateConfiguration cfg = InitialStateConfiguration.lastKnownStateFromJournal(exchangeId);
        final var processor = createProcessor(journalDirectory, cfg, compressor);
        assertEquals(7L, processor.resolveSnapshotId(cfg));
        assertEquals(100L, processor.resolveSnapshotBaseSeq(cfg));
    }

    @Test
    void autoIgnoresDamagedLastMainLogLineAndFallsBackToCompleteSnapshot(@TempDir Path journalDirectory) throws IOException {
        final var compressor = LZ4Factory.fastestJavaInstance().fastCompressor();
        final String exchangeId = "damaged";
        writeSnapshotFile(journalDirectory, exchangeId, 7, "ME", 0);
        writeSnapshotFile(journalDirectory, exchangeId, 7, "RE", 0);
        writeSnapshotFile(journalDirectory, exchangeId, 9, "ME", 0);
        writeSnapshotFile(journalDirectory, exchangeId, 9, "RE", 0);
        Files.writeString(journalDirectory.resolve(exchangeId + ".eca"),
                logLine(7, "ME", 0, "100") + logLine(7, "RE", 0, "100")
                        + logLine(9, "ME", 0, "200") + "0 seq=4 snapshotId=9 type=RE instance=0 journalS");

        final InitialStateConfiguration cfg = InitialStateConfiguration.lastKnownStateFromJournal(exchangeId);
        final var processor = createProcessor(journalDirectory, cfg, compressor);
        assertEquals(7L, processor.resolveSnapshotId(cfg));
        assertEquals(100L, processor.resolveSnapshotBaseSeq(cfg));
    }

    @Test
    void autoFailsClearlyWithNoCompleteSnapshot(@TempDir Path journalDirectory) throws IOException {
        final var compressor = LZ4Factory.fastestJavaInstance().fastCompressor();
        writeSnapshotFile(journalDirectory, "none", 3, "ME", 0); // incomplete
        final InitialStateConfiguration cfg = InitialStateConfiguration.lastKnownStateFromJournal("none");
        final var ex = assertThrows(IllegalStateException.class, () -> createProcessor(journalDirectory, cfg, compressor));
        assertTrue(ex.getMessage().contains("No complete snapshot"), ex.getMessage());
    }

    @Test
    void autoFailsClearlyWhenMainLogIsMissing(@TempDir Path journalDirectory) throws IOException {
        final var compressor = LZ4Factory.fastestJavaInstance().fastCompressor();
        writeSnapshotFile(journalDirectory, "nolog", 3, "ME", 0);
        writeSnapshotFile(journalDirectory, "nolog", 3, "RE", 0);
        final InitialStateConfiguration cfg = InitialStateConfiguration.lastKnownStateFromJournal("nolog");
        final var ex = assertThrows(IllegalStateException.class, () -> createProcessor(journalDirectory, cfg, compressor));
        assertTrue(ex.getMessage().contains("main log") && ex.getMessage().contains("missing"), ex.getMessage());
    }

    @Test
    void autoFailsClearlyWhenBaseSequenceIsMissing(@TempDir Path journalDirectory) throws IOException {
        final var compressor = LZ4Factory.fastestJavaInstance().fastCompressor();
        writeSnapshotFile(journalDirectory, "legacy", 3, "ME", 0);
        writeSnapshotFile(journalDirectory, "legacy", 3, "RE", 0);
        Files.writeString(journalDirectory.resolve("legacy.eca"), logLine(3, "ME", 0, null) + logLine(3, "RE", 0, null));
        final InitialStateConfiguration cfg = InitialStateConfiguration.lastKnownStateFromJournal("legacy");
        final var ex = assertThrows(IllegalStateException.class, () -> createProcessor(journalDirectory, cfg, compressor));
        assertTrue(ex.getMessage().contains("no journalSeq"), ex.getMessage());
    }

    private static void writeSnapshotFile(Path directory, String exchangeId, long snapshotId, String type, int instanceId)
            throws IOException {
        Files.writeString(directory.resolve(exchangeId + "_snapshot_" + snapshotId + "_" + type + instanceId + ".ecs"), "");
    }

    private static String logLine(long snapshotId, String type, int instanceId, String journalSeq) {
        return "0 seq=1 timestampNs=1 snapshotId=" + snapshotId + " type=" + type
                + " instance=" + instanceId + (journalSeq == null ? "" : " journalSeq=" + journalSeq) + "\n";
    }


    @Test
    void autoRequiresEveryConfiguredEnginePart(@TempDir Path journalDirectory) throws IOException {
        final var compressor = LZ4Factory.fastestJavaInstance().fastCompressor();
        final String exchangeId = "multi";
        writeSnapshotFile(journalDirectory, exchangeId, 4, "ME", 0);
        writeSnapshotFile(journalDirectory, exchangeId, 4, "ME", 1);
        writeSnapshotFile(journalDirectory, exchangeId, 4, "RE", 0);
        Files.writeString(journalDirectory.resolve(exchangeId + ".eca"),
                logLine(4, "ME", 0, "10") + logLine(4, "ME", 1, "10") + logLine(4, "RE", 0, "10"));

        final InitialStateConfiguration cfg = InitialStateConfiguration.lastKnownStateFromJournal(exchangeId);
        final var perf = exchange.core2.core.common.config.PerformanceConfiguration.baseBuilder()
                .matchingEnginesNum(2).riskEnginesNum(1).build();
        final var processor = createProcessor(journalDirectory, cfg, compressor, perf);
        assertEquals(4L, processor.resolveSnapshotId(cfg));
        assertEquals(10L, processor.resolveSnapshotBaseSeq(cfg));

        Files.delete(journalDirectory.resolve(exchangeId + "_snapshot_4_ME1.ecs"));
        final var ex = assertThrows(IllegalStateException.class,
                () -> createProcessor(journalDirectory, cfg, compressor, perf));
        assertTrue(ex.getMessage().contains("No complete snapshot"), ex.getMessage());
    }

    @Test
    void shutdownBeforeFirstJournaledCommand(@TempDir Path journalDirectory) throws IOException {
        final LZ4Compressor compressor = LZ4Factory.fastestJavaInstance().fastCompressor();
        final InitialStateConfiguration initial = InitialStateConfiguration.cleanStartJournaling("test");
        final DiskSerializationProcessor processor = createProcessor(journalDirectory, initial, compressor);
        final ExchangeApi api = new ExchangeApi(RingBuffer.createSingleProducer(OrderCommand::new, 8), compressor);
        processor.enableJournaling(0, api);

        final OrderCommand shutdown = new OrderCommand();
        shutdown.command = OrderCommandType.SHUTDOWN_SIGNAL;
        processor.writeToJournal(shutdown, 1, true);

        try (Stream<Path> files = Files.list(journalDirectory)) {
            assertFalse(files.findAny().isPresent());
        }
    }

    @Test
    void continuesWritingAcrossRestartsAndSequenceGaps(@TempDir Path journalDirectory) throws IOException {
        final var compressor = LZ4Factory.fastestJavaInstance().fastCompressor();
        final var initial = InitialStateConfiguration.fromSnapshotOnly("test", 17L, 100L);
        final var recovery = InitialStateConfiguration.lastKnownStateFromJournal("test", 17L, 100L);
        final var writer = createProcessor(journalDirectory, initial, compressor);
        writer.enableJournaling(100L, new ExchangeApi(RingBuffer.createSingleProducer(OrderCommand::new, 16), compressor));

        final var reset = new OrderCommand();
        reset.command = OrderCommandType.RESET;
        final var shutdown = new OrderCommand();
        shutdown.command = OrderCommandType.SHUTDOWN_SIGNAL;
        writer.writeToJournal(addUser(1), 1L, true);
        writer.writeToJournal(reset, 2L, true);
        writer.writeToJournal(addUser(2), 3L, true);
        writer.writeToJournal(shutdown, 4L, true);

        final var firstRestart = createProcessor(journalDirectory, recovery, compressor);
        final var firstRing = RingBuffer.createSingleProducer(OrderCommand::new, 16);
        firstRestart.replayJournalFullAndThenEnableJouraling(recovery, new ExchangeApi(firstRing, compressor));
        firstRestart.writeToJournal(firstRing.get(1L), 1L, true);
        final long firstNewSequence = firstRing.getCursor() + 1L;
        firstRestart.writeToJournal(addUser(3), firstNewSequence, true);
        // Read-only commands consume ring slots but are absent from the journal.
        firstRestart.writeToJournal(addUser(4), firstNewSequence + 12L, true);
        firstRestart.writeToJournal(shutdown, firstNewSequence + 13L, true);

        final var secondRestart = createProcessor(journalDirectory, recovery, compressor);
        final var secondRing = RingBuffer.createSingleProducer(OrderCommand::new, 16);
        secondRestart.replayJournalFullAndThenEnableJouraling(recovery, new ExchangeApi(secondRing, compressor));
        final long secondNewSequence = secondRing.getCursor() + 1L;
        secondRestart.writeToJournal(addUser(5), secondNewSequence, true);
        secondRestart.writeToJournal(shutdown, secondNewSequence + 1L, true);

        final var reader = createProcessor(journalDirectory, recovery, compressor);
        final var ring = RingBuffer.createSingleProducer(OrderCommand::new, 16);
        assertEquals(117L, reader.replayJournalFull(recovery, new ExchangeApi(ring, compressor)));
        assertEquals(6L, ring.getCursor());
        assertEquals(TestConstants.uidOf(1), ring.get(1L).getUid());
        assertEquals(OrderCommandType.RESET, ring.get(2L).command);
        assertEquals(TestConstants.uidOf(2), ring.get(3L).getUid());
        assertEquals(TestConstants.uidOf(3), ring.get(4L).getUid());
        assertEquals(TestConstants.uidOf(4), ring.get(5L).getUid());
        assertEquals(TestConstants.uidOf(5), ring.get(6L).getUid());
    }

    // ADD_USER record: opcode, seq, timestamp, serviceFlags, eventsGroup, uid
    private static final int ADD_USER_RECORD_LENGTH = 1 + 8 + 8 + 4 + 8 + 16;

    @Test
    void replaysPlainBatchAfterShortWrites(@TempDir Path journalDirectory) throws Exception {
        checkShortWrites(journalDirectory, false);
    }

    @Test
    void replaysCompressedBatchAfterShortWrites(@TempDir Path journalDirectory) throws Exception {
        checkShortWrites(journalDirectory, true);
    }

    private static void checkShortWrites(Path journalDirectory, boolean compressed) throws Exception {
        final var compressor = LZ4Factory.fastestJavaInstance().fastCompressor();
        final var initial = InitialStateConfiguration.cleanStartJournaling("test");
        final var writer = createProcessor(journalDirectory, initial, compressor, 4096, compressed ? 1 : 2048);
        writer.enableJournaling(0, new ExchangeApi(RingBuffer.createSingleProducer(OrderCommand::new, 8), compressor));
        try {
            writer.writeToJournal(addUser(1), 1, false);
            final var limited = mock(FileChannel.class);
            final var file = replaceJournalChannel(writer, limited);
            when(limited.write(any(ByteBuffer.class))).thenAnswer(invocation -> writeChunk(file, invocation.getArgument(0)));
            writer.writeToJournal(addUser(2), 2, true);
        } finally {
            writer.closeJournal();
        }

        final byte[] data = Files.readAllBytes(journalDirectory.resolve("test_journal_0_0001.ecj"));
        if (compressed) {
            final var header = ByteBuffer.wrap(data);
            assertEquals(OrderCommandType.RESERVED_COMPRESSED.getCode(), header.get());
            assertEquals(9 + header.getInt(), data.length);
            assertEquals(2 * ADD_USER_RECORD_LENGTH, header.getInt());
        } else {
            assertEquals(2 * ADD_USER_RECORD_LENGTH, data.length);
        }

        final var replay = InitialStateConfiguration.lastKnownStateFromJournal("test", 0, 0);
        final var reader = createProcessor(journalDirectory, replay, compressor);
        final var ring = RingBuffer.createSingleProducer(OrderCommand::new, 8);
        assertEquals(2L, reader.replayJournalFull(replay, new ExchangeApi(ring, compressor)));
        assertEquals(2L, ring.getCursor());
        assertEquals(OrderCommandType.ADD_USER, ring.get(1).command);
        assertEquals(TestConstants.uidOf(1), ring.get(1).getUid());
        assertEquals(OrderCommandType.ADD_USER, ring.get(2).command);
        assertEquals(TestConstants.uidOf(2), ring.get(2).getUid());
    }

    @Test
    void stalledWriteFailsWithoutRewritingThePrefixOnClose(@TempDir Path journalDirectory) throws Exception {
        final var compressor = LZ4Factory.fastestJavaInstance().fastCompressor();
        final var writer = createProcessor(journalDirectory, InitialStateConfiguration.cleanStartJournaling("test"), compressor);
        writer.enableJournaling(0, new ExchangeApi(RingBuffer.createSingleProducer(OrderCommand::new, 8), compressor));
        try {
            writer.writeToJournal(addUser(1), 1, false);
            final var stalled = mock(FileChannel.class);
            final var file = replaceJournalChannel(writer, stalled);
            when(stalled.write(any(ByteBuffer.class)))
                    .thenAnswer(invocation -> writeChunk(file, invocation.getArgument(0)))
                    .thenReturn(0)
                    .thenThrow(new AssertionError("Retried a stalled write"));
            final var failure = assertThrows(IOException.class, writer::flushJournal);
            assertSame(failure, assertThrows(IOException.class, writer::flushJournal).getCause());
            assertSame(failure, assertThrows(IOException.class, () -> writer.writeToJournal(addUser(2), 2, true)).getCause());
        } finally {
            writer.closeJournal();
        }
        assertEquals(8L, Files.size(journalDirectory.resolve("test_journal_0_0001.ecj")));
    }

    private static int writeChunk(FileChannel file, ByteBuffer buffer) throws IOException {
        final int limit = buffer.limit();
        try {
            buffer.limit(Math.min(limit, buffer.position() + 8));
            return file.write(buffer);
        } finally {
            buffer.limit(limit);
        }
    }

    private static FileChannel replaceJournalChannel(DiskSerializationProcessor writer, FileChannel replacement)
            throws ReflectiveOperationException {
        final var field = DiskSerializationProcessor.class.getDeclaredField("channel");
        field.setAccessible(true);
        final var file = (FileChannel) field.get(writer);
        field.set(writer, replacement);
        return file;
    }

    @Test
    void incompleteLastRecordIsNotReplayedAndRemovedOnRecovery(@TempDir Path journalDirectory) throws IOException {
        checkIncompleteRecord(journalDirectory, 20); // cut in the header
    }

    @Test
    void incompleteUserIdDoesNotAdvanceTheReplaySequence(@TempDir Path journalDirectory) throws IOException {
        checkIncompleteRecord(journalDirectory, ADD_USER_RECORD_LENGTH - 1);
    }

    private static void checkIncompleteRecord(Path journalDirectory, int partialLength) throws IOException {
        final var compressor = LZ4Factory.fastestJavaInstance().fastCompressor();
        final Path file = writeThreeUsers(journalDirectory, compressor);
        final long completeLength = 2L * ADD_USER_RECORD_LENGTH;
        // a write cut by a crash
        truncate(file, completeLength + partialLength);

        final var replay = InitialStateConfiguration.lastKnownStateFromJournal("test", 0, 0);
        final var ring = RingBuffer.createSingleProducer(OrderCommand::new, 16);
        assertEquals(2L, createProcessor(journalDirectory, replay, compressor).replayJournalFull(replay, new ExchangeApi(ring, compressor)));
        assertEquals(2L, ring.getCursor());
        assertEquals(TestConstants.uidOf(2), ring.get(2L).getUid());
        // reading alone does not change the file
        assertEquals(completeLength + partialLength, Files.size(file));

        // the recovery removes the incomplete record, because journaling goes on in the next file
        final var restart = createProcessor(journalDirectory, replay, compressor);
        final var restartRing = RingBuffer.createSingleProducer(OrderCommand::new, 16);
        restart.replayJournalFullAndThenEnableJouraling(replay, new ExchangeApi(restartRing, compressor));
        assertEquals(completeLength, Files.size(file));
        final long newSequence = restartRing.getCursor() + 1L;
        restart.writeToJournal(addUser(4), newSequence, true);
        restart.writeToJournal(shutdown(), newSequence + 1L, true);
        assertTrue(Files.exists(journalDirectory.resolve("test_journal_0_0002.ecj")));

        final var afterRestart = RingBuffer.createSingleProducer(OrderCommand::new, 16);
        assertEquals(3L, createProcessor(journalDirectory, replay, compressor).replayJournalFull(replay, new ExchangeApi(afterRestart, compressor)));
        assertEquals(3L, afterRestart.getCursor());
        assertEquals(TestConstants.uidOf(4), afterRestart.get(3L).getUid());
    }

    @Test
    void incompleteRecordInsideTheJournalStopsReplay(@TempDir Path journalDirectory) throws IOException {
        final var compressor = LZ4Factory.fastestJavaInstance().fastCompressor();
        final Path file = writeThreeUsers(journalDirectory, compressor);
        Files.copy(file, journalDirectory.resolve("test_journal_0_0002.ecj"));
        truncate(file, 2L * ADD_USER_RECORD_LENGTH + 20);

        final var replay = InitialStateConfiguration.lastKnownStateFromJournal("test", 0, 0);
        final var reader = createProcessor(journalDirectory, replay, compressor);
        final var api = new ExchangeApi(RingBuffer.createSingleProducer(OrderCommand::new, 16), compressor);
        final var ex = assertThrows(IllegalStateException.class, () -> reader.replayJournalFull(replay, api));
        assertTrue(ex.getMessage().contains("incomplete record"), ex.getMessage());
    }

    @Test
    void replaysBatchLargerThanOneMillionBytesBeforeCompression(@TempDir Path journalDirectory) throws IOException {
        final var compressor = LZ4Factory.fastestJavaInstance().fastCompressor();
        final int bufferSize = 1024 * 1024;
        final int users = 1_000_000 / ADD_USER_RECORD_LENGTH + 1;
        final var initial = InitialStateConfiguration.cleanStartJournaling("test");
        final var writer = createProcessor(journalDirectory, initial, compressor, bufferSize);
        writer.enableJournaling(0, new ExchangeApi(RingBuffer.createSingleProducer(OrderCommand::new, 8), compressor));
        for (int i = 1; i <= users; i++) {
            writer.writeToJournal(addUser(i), i, i == users);
        }
        writer.closeJournal();

        final var replay = InitialStateConfiguration.lastKnownStateFromJournal("test", 0, 0);
        final var reader = createProcessor(journalDirectory, replay, compressor, bufferSize);
        final var ring = RingBuffer.createSingleProducer(OrderCommand::new, 32768);
        assertEquals(users, reader.replayJournalFull(replay, new ExchangeApi(ring, compressor)));
        assertEquals(users, ring.getCursor());
        assertEquals(TestConstants.uidOf(1), ring.get(1).getUid());
        assertEquals(TestConstants.uidOf(users), ring.get(users).getUid());
    }

    @Test
    void rejectsOversizedBlockLengthsBeforeReadingPayload(@TempDir Path journalDirectory) throws IOException {
        final var compressor = LZ4Factory.fastestJavaInstance().fastCompressor();
        final var replay = InitialStateConfiguration.lastKnownStateFromJournal("test", 0, 0);
        final var reader = createProcessor(journalDirectory, replay, compressor);
        final var api = new ExchangeApi(RingBuffer.createSingleProducer(OrderCommand::new, 8), compressor);
        final var file = journalDirectory.resolve("test_journal_0_0001.ecj");
        final var header = ByteBuffer.allocate(9).put(OrderCommandType.RESERVED_COMPRESSED.getCode());

        Files.write(file, header.putInt(1_000_001).putInt(100).array());
        assertThrows(IllegalStateException.class, () -> reader.replayJournalFull(replay, api));
        Files.write(file, header.putInt(1, 100).putInt(5, 1_000_001).array());
        assertThrows(IllegalStateException.class, () -> reader.replayJournalFull(replay, api));
    }

    @Test
    void compressedBlockCutAtTheEndIsIncompleteButCutCommandInsideIsCorruption(@TempDir Path journalDirectory) throws IOException {
        final var compressor = LZ4Factory.fastestJavaInstance().fastCompressor();
        final byte[] records = Files.readAllBytes(writeThreeUsers(journalDirectory, compressor));
        final var replay = InitialStateConfiguration.lastKnownStateFromJournal("test", 0, 0);
        final Path file = journalDirectory.resolve("test_journal_0_0001.ecj");

        // user 1 as a plain record, users 2 and 3 in a compressed block cut by a crash
        final byte[] firstRecord = Arrays.copyOf(records, ADD_USER_RECORD_LENGTH);
        final byte[] block = compressedBlock(compressor, Arrays.copyOfRange(records, ADD_USER_RECORD_LENGTH, records.length));
        Files.write(file, concat(firstRecord, Arrays.copyOf(block, block.length - 5)));
        final var ring = RingBuffer.createSingleProducer(OrderCommand::new, 16);
        assertEquals(1L, createProcessor(journalDirectory, replay, compressor).replayJournalFull(replay, new ExchangeApi(ring, compressor)));
        assertEquals(1L, ring.getCursor());

        // a complete block holding a cut command
        Files.write(file, compressedBlock(compressor, Arrays.copyOf(records, 2 * ADD_USER_RECORD_LENGTH + 20)));
        final var reader = createProcessor(journalDirectory, replay, compressor);
        final var api = new ExchangeApi(RingBuffer.createSingleProducer(OrderCommand::new, 16), compressor);
        final var ex = assertThrows(IllegalStateException.class, () -> reader.replayJournalFull(replay, api));
        assertTrue(ex.getMessage().contains("compressed block"), ex.getMessage());
    }

    @Test
    void replayStopsAfterTheJournalTimestampLimit(@TempDir Path journalDirectory) throws IOException {
        final var compressor = LZ4Factory.fastestJavaInstance().fastCompressor();
        writeTimedUsers(journalDirectory, compressor, 100, 200, 200, 300);

        // limit -> number of replayed commands, the limit itself is included
        final long[][] cases = {{99, 0}, {100, 1}, {150, 1}, {200, 3}, {299, 3}, {300, 4}, {Long.MAX_VALUE, 4}};
        for (final long[] testCase : cases) {
            final var replay = replayUpTo(testCase[0]);
            final var ring = RingBuffer.createSingleProducer(OrderCommand::new, 16);
            final long lastSeq = createProcessor(journalDirectory, replay, compressor)
                    .replayJournalFull(replay, new ExchangeApi(ring, compressor));
            assertEquals(testCase[1], lastSeq, "limit " + testCase[0]);
            // slot 0 takes the grouping control command
            assertEquals(testCase[1], ring.getCursor(), "limit " + testCase[0]);
        }
    }

    @Test
    void timestampLimitAppliesInsideCompressedBlockAndStopsLaterPartitions(@TempDir Path journalDirectory) throws IOException {
        final var compressor = LZ4Factory.fastestJavaInstance().fastCompressor();
        final Path file = writeTimedUsers(journalDirectory, compressor, 100, 200, 300);
        final byte[] records = Files.readAllBytes(file);
        Files.write(file, compressedBlock(compressor, records));
        // the next partition must not be reached
        Files.write(journalDirectory.resolve("test_journal_0_0002.ecj"), records);

        final var replay = replayUpTo(200);
        final var ring = RingBuffer.createSingleProducer(OrderCommand::new, 16);
        assertEquals(2L, createProcessor(journalDirectory, replay, compressor)
                .replayJournalFull(replay, new ExchangeApi(ring, compressor)));
        assertEquals(2L, ring.getCursor());
    }

    @Test
    void startupWithTimestampLimitRejectsJournaling(@TempDir Path journalDirectory) throws IOException {
        final var compressor = LZ4Factory.fastestJavaInstance().fastCompressor();
        final Path file = writeTimedUsers(journalDirectory, compressor, 100, 200);
        // an incomplete last record, which a full recovery would remove
        truncate(file, ADD_USER_RECORD_LENGTH + 20);

        final var replay = replayUpTo(150);

        assertThrows(IllegalStateException.class,
                () -> createProcessor(journalDirectory, replay, compressor, SerializationConfiguration.DISK_JOURNALING));
        assertEquals(ADD_USER_RECORD_LENGTH + 20, Files.size(file));
    }

    @Test
    void autoDiscoveryRejectsFiniteCutoffBeforeSnapshot(@TempDir Path dir) throws IOException {
        final var compressor = LZ4Factory.fastestJavaInstance().fastCompressor();
        final var disk = SerializationConfiguration.DISK_SNAPSHOT_ONLY;
        writeSnapshotFile(dir, "auto", 7, "ME", 0);
        writeSnapshotFile(dir, "auto", 7, "RE", 0);
        Files.writeString(dir.resolve("auto.eca"),
                "0 seq=10 timestampNs=200 snapshotId=7 type=ME instance=0 journalSeq=10\n"
              + "0 seq=10 timestampNs=200 snapshotId=7 type=RE instance=0 journalSeq=10\n");
        // Control: the snapshot is complete and eligible for unrestricted recovery.
        final var full = InitialStateConfiguration.lastKnownStateFromJournal("auto");
        assertEquals(7L, createProcessor(dir, full, compressor, disk).resolveSnapshotId(full));
        final var limited = InitialStateConfiguration.builder()
                .exchangeId("auto")
                .discoverLatestSnapshot(true)
                .throwIfSnapshotNotFound(true)
                .journalTimestampNs(150L)
                .build();
        final var ex = assertThrows(IllegalStateException.class,
                () -> createProcessor(dir, limited, compressor, disk));
        assertTrue(ex.getMessage().contains("journalTimestampNs"), ex.getMessage());
    }

    @Test
    void invalidCutoffLeavesNoWorkers(@TempDir Path journalDirectory) {
        final var threads = new CopyOnWriteArrayList<Thread>();
        final var perf = PerformanceConfiguration.baseBuilder()
                .pipelineType(PipelineType.DISRUPTOR)
                .threadFactory(task -> {
                    final Thread thread = new Thread(task);
                    threads.add(thread);
                    return thread;
                })
                .build();
        final var compressor = LZ4Factory.fastestJavaInstance().fastCompressor();
        final var disk = diskConfig(journalDirectory, compressor, 64 * 1024, 2048);
        final var config = ExchangeConfiguration.defaultBuilder()
                .performanceCfg(perf)
                .initStateCfg(replayUpTo(150))
                .serializationCfg(new SerializationConfiguration(true, cfg -> new DiskSerializationProcessor(cfg, disk)))
                .build();

        final var core = new AtomicReference<ExchangeCore>();
        try {
            final var ex = assertThrows(IllegalStateException.class, () -> {
                core.set(new ExchangeCore((cmd, seq) -> {
                }, config));
                threads.clear(); // exclude the loader threads used during construction
                core.get().startup();
            });
            assertTrue(ex.getMessage().contains("journalTimestampNs"), ex.getMessage());
            assertFalse(threads.stream().anyMatch(Thread::isAlive));
        } finally {
            if (core.get() != null && threads.stream().anyMatch(Thread::isAlive)) {
                core.get().shutdown(5, TimeUnit.SECONDS);
            }
        }
    }

    @Test
    void startupWithTimestampLimitKeepsLaterRecordsWhenJournalingIsDisabled(@TempDir Path journalDirectory) throws IOException {
        final var compressor = LZ4Factory.fastestJavaInstance().fastCompressor();
        final Path file = writeTimedUsers(journalDirectory, compressor, 100, 200);
        // an incomplete last record stays as well: only a recovery that goes on journaling removes it
        truncate(file, ADD_USER_RECORD_LENGTH + 20);
        final byte[] before = Files.readAllBytes(file);

        for (final long limit : new long[]{150, 1000}) {
            final var replay = replayUpTo(limit);
            final var ring = RingBuffer.createSingleProducer(OrderCommand::new, 16);
            createProcessor(journalDirectory, replay, compressor)
                    .replayJournalFullAndThenEnableJouraling(replay, new ExchangeApi(ring, compressor));

            assertEquals(TestConstants.uidOf(1), ring.get(1).getUid());
            // grouping off, the first user, grouping on
            assertEquals(2L, ring.getCursor());
            assertArrayEquals(before, Files.readAllBytes(file));
        }
    }

    private static InitialStateConfiguration replayUpTo(long timestampNs) {
        return InitialStateConfiguration.builder()
                .exchangeId("test")
                .journalTimestampNs(timestampNs)
                .build();
    }

    private static Path writeTimedUsers(Path journalDirectory, LZ4Compressor compressor, long... timestamps) throws IOException {
        final var writer = createProcessor(journalDirectory, InitialStateConfiguration.cleanStartJournaling("test"), compressor);
        writer.enableJournaling(0, new ExchangeApi(RingBuffer.createSingleProducer(OrderCommand::new, 8), compressor));
        for (int i = 0; i < timestamps.length; i++) {
            final OrderCommand cmd = addUser(i + 1);
            cmd.timestamp = timestamps[i];
            writer.writeToJournal(cmd, i + 1, true);
        }
        writer.closeJournal();
        return journalDirectory.resolve("test_journal_0_0001.ecj");
    }

    private static Path writeThreeUsers(Path journalDirectory, LZ4Compressor compressor) throws IOException {
        final var writer = createProcessor(journalDirectory, InitialStateConfiguration.cleanStartJournaling("test"), compressor);
        writer.enableJournaling(0, new ExchangeApi(RingBuffer.createSingleProducer(OrderCommand::new, 8), compressor));
        writer.writeToJournal(addUser(1), 1, true);
        writer.writeToJournal(addUser(2), 2, true);
        writer.writeToJournal(addUser(3), 3, true);
        writer.writeToJournal(shutdown(), 4, true);
        final Path file = journalDirectory.resolve("test_journal_0_0001.ecj");
        assertEquals(3L * ADD_USER_RECORD_LENGTH, Files.size(file));
        return file;
    }

    private static byte[] compressedBlock(LZ4Compressor compressor, byte[] original) {
        final byte[] compressed = compressor.compress(original);
        final ByteBuffer block = ByteBuffer.allocate(9 + compressed.length);
        block.put(OrderCommandType.RESERVED_COMPRESSED.getCode()).putInt(compressed.length).putInt(original.length).put(compressed);
        return block.array();
    }

    private static byte[] concat(byte[] a, byte[] b) {
        final byte[] r = Arrays.copyOf(a, a.length + b.length);
        System.arraycopy(b, 0, r, a.length, b.length);
        return r;
    }

    private static void truncate(Path file, long length) throws IOException {
        try (FileChannel ch = FileChannel.open(file, StandardOpenOption.WRITE)) {
            ch.truncate(length);
        }
    }

    private static OrderCommand shutdown() {
        final var command = new OrderCommand();
        command.command = OrderCommandType.SHUTDOWN_SIGNAL;
        return command;
    }

    private static OrderCommand addUser(long uid) {
        final var command = new OrderCommand();
        command.command = OrderCommandType.ADD_USER;
        command.setUid(TestConstants.uidOf(uid));
        return command;
    }

    private static DiskSerializationProcessor createProcessor(Path journalDirectory, InitialStateConfiguration initial,
                                                              LZ4Compressor compressor) {
        return createProcessor(journalDirectory, initial, compressor, 4096);
    }

    private static DiskSerializationProcessor createProcessor(Path journalDirectory, InitialStateConfiguration initial,
                                                              LZ4Compressor compressor, int bufferSize) {
        return createProcessor(journalDirectory, initial, compressor, bufferSize, 2048);
    }

    private static DiskSerializationProcessor createProcessor(Path journalDirectory, InitialStateConfiguration initial,
                                                              LZ4Compressor compressor, int bufferSize, int compressThreshold) {
        return createProcessor(journalDirectory, initial, compressor, bufferSize, compressThreshold,
                exchange.core2.core.common.config.PerformanceConfiguration.DEFAULT);
    }

    private static DiskSerializationProcessor createProcessor(Path journalDirectory, InitialStateConfiguration initial,
                                                              LZ4Compressor compressor,
                                                              exchange.core2.core.common.config.PerformanceConfiguration perf) {
        return createProcessor(journalDirectory, initial, compressor, 4096, 2048, perf);
    }

    private static DiskSerializationProcessor createProcessor(Path journalDirectory, InitialStateConfiguration initial,
                                                              LZ4Compressor compressor, int bufferSize, int compressThreshold,
                                                              exchange.core2.core.common.config.PerformanceConfiguration perf) {
        return new DiskSerializationProcessor(
                ExchangeConfiguration.defaultBuilder()
                        .initStateCfg(initial)
                        .performanceCfg(perf)
                        .build(),
                diskConfig(journalDirectory, compressor, bufferSize, compressThreshold));
    }

    private static DiskSerializationProcessor createProcessor(Path journalDirectory, InitialStateConfiguration initial,
                                                              LZ4Compressor compressor, SerializationConfiguration serialization) {
        return new DiskSerializationProcessor(
                ExchangeConfiguration.defaultBuilder()
                        .initStateCfg(initial)
                        .serializationCfg(serialization)
                        .build(),
                diskConfig(journalDirectory, compressor, 64 * 1024, 2048));
    }

    private static DiskSerializationProcessorConfiguration diskConfig(Path journalDirectory, LZ4Compressor compressor,
                                                                      int bufferSize, int compressThreshold) {
        return DiskSerializationProcessorConfiguration.builder()
                        .storageFolder(journalDirectory.toString())
                        .journalFileMaxSize(2 * 1024 * 1024)
                        .journalBufferSize(bufferSize)
                        .journalBatchCompressThreshold(compressThreshold)
                        .snapshotLz4CompressorFactory(() -> compressor)
                        .journalLz4CompressorFactory(() -> compressor)
                        .build();
    }

    @Test
    void shouldReplayLegacyPlaceAndSuspendBetweenTaggedFeeOrders(@TempDir Path journalDirectory) throws IOException {
        final LZ4Compressor compressor = LZ4Factory.fastestJavaInstance().fastCompressor();
        final var initial = InitialStateConfiguration.cleanStartJournaling("test");
        final var writer = createProcessor(journalDirectory, initial, compressor);
        writer.enableJournaling(0, new ExchangeApi(RingBuffer.createSingleProducer(OrderCommand::new, 8), compressor));

        final OrderCommand first = OrderCommand.newOrder(OrderType.GTC, TestConstants.orderIdOf(100), TestConstants.uidOf(7), 10, 12, 3, OrderAction.BID);
        first.serviceFlags = OrderCommand.LEGACY_L2_REPLAY | 1;
        writer.writeToJournal(first, 1, true);
        final OrderCommand suspend = new OrderCommand();
        suspend.command = OrderCommandType.SUSPEND_USER;
        suspend.setUid(TestConstants.uidOf(42));
        writer.writeToJournal(suspend, 2, true);
        final OrderCommand withFees = OrderCommand.newOrder(OrderType.GTC, TestConstants.orderIdOf(101), TestConstants.uidOf(8), 11, 11, 4, OrderAction.ASK);
        withFees.orderTakerFee = 4;
        withFees.orderMakerFee = 9;
        writer.writeToJournal(withFees, 3, true);
        final OrderCommand withdrawal = new OrderCommand();
        withdrawal.command = OrderCommandType.BALANCE_ADJUSTMENT;
        withdrawal.setUid(TestConstants.uidOf(7));
        withdrawal.symbol = 20;
        withdrawal.orderIdLo = 2;
        withdrawal.price = -3;
        withdrawal.orderType = OrderType.GTC;
        withdrawal.serviceFlags = OrderCommand.LEGACY_WITHDRAWAL_REPLAY;
        writer.writeToJournal(withdrawal, 4, true);
        withdrawal.serviceFlags = 0;
        withdrawal.orderIdLo = 3;
        writer.writeToJournal(withdrawal, 5, true);
        final OrderCommand shutdown = new OrderCommand();
        shutdown.command = OrderCommandType.SHUTDOWN_SIGNAL;
        writer.writeToJournal(shutdown, 6, true);

        // Validate the boundaries of the two legacy records independently of the reader.
        final byte[] data = Files.readAllBytes(journalDirectory.resolve("test_journal_0_0001.ecj"));
        assertEquals(OrderCommandType.PLACE_ORDER.getCode(), data[0]);
        final int legacyPlaceOrderLength = 94;
        final int legacySuspendLength = 45;
        assertEquals(OrderCommandType.SUSPEND_USER.getCode(), data[legacyPlaceOrderLength]);
        assertEquals(5, data[legacyPlaceOrderLength + legacySuspendLength]);
        final int flagsOffset = Byte.BYTES + 2 * Long.BYTES;
        assertEquals(1, ByteBuffer.wrap(data).getInt(flagsOffset));

        final var replay = InitialStateConfiguration.lastKnownStateFromJournal("test", 0, 0);
        final var reader = createProcessor(journalDirectory, replay, compressor);
        final var ring = RingBuffer.createSingleProducer(OrderCommand::new, 8);
        assertEquals(5L, reader.replayJournalFull(replay, new ExchangeApi(ring, compressor)));
        assertEquals(TestConstants.orderIdOf(100), ring.get(1).getOrderId());
        assertEquals(-1L, ring.get(1).orderTakerFee);
        assertEquals(-1L, ring.get(1).orderMakerFee);
        assertEquals(OrderCommand.LEGACY_L2_REPLAY | 1, ring.get(1).serviceFlags);
        assertEquals(OrderCommandType.SUSPEND_USER, ring.get(2).command);
        assertEquals(TestConstants.uidOf(42), ring.get(2).getUid());
        assertEquals(TestConstants.orderIdOf(101), ring.get(3).getOrderId());
        assertEquals(4L, ring.get(3).orderTakerFee);
        assertEquals(9L, ring.get(3).orderMakerFee);
        assertEquals(0, ring.get(3).serviceFlags);
        assertEquals(OrderCommandType.BALANCE_ADJUSTMENT, ring.get(4).command);
        assertEquals(OrderCommand.LEGACY_WITHDRAWAL_REPLAY, ring.get(4).serviceFlags);
        assertEquals(OrderCommandType.BALANCE_ADJUSTMENT, ring.get(5).command);
        assertEquals(0, ring.get(5).serviceFlags);
    }

    @Test
    void shouldReadLegacyOrdersAndKeepFeeOverridesInSnapshots() {
        final var bytes = Bytes.allocateElasticOnHeap();
        try {
            bytes.writeLong(0).writeLong(77).writeLong(100).writeLong(5).writeLong(2).writeLong(110);
            bytes.writeByte(OrderAction.BID.getCode()).writeLong(0).writeLong(8).writeLong(1234);
            final var legacy = new Order(bytes);
            assertEquals(1234L, legacy.timestamp);
            assertEquals(-1L, legacy.orderTakerFee);
            assertEquals(-1L, legacy.orderMakerFee);

            bytes.clear();
            legacy.writeMarshallable(bytes);
            assertEquals(73L, bytes.writePosition());
            final var direct = new DirectOrder(bytes);
            assertEquals(0L, direct.orderIdHi);
            assertEquals(77L, direct.orderIdLo);
            assertEquals(legacy.stateHash(), direct.stateHash());

            bytes.clear();
            assertNull(direct.fees);
            direct.fees = OrderFees.of(4, 8);
            direct.writeMarshallable(bytes);
            final var withFees = new Order(bytes);
            assertEquals(1234L, withFees.timestamp);
            assertEquals(4L, withFees.orderTakerFee);
            assertEquals(8L, withFees.orderMakerFee);
            assertEquals(direct.stateHash(), withFees.stateHash());
        } finally {
            bytes.releaseLast();
        }
    }
}
