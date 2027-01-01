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
package exchange.core2.core.processors.journaling;

import exchange.core2.core.ExchangeApi;
import exchange.core2.core.common.BalanceAdjustmentType;
import exchange.core2.core.common.OrderAction;
import exchange.core2.core.common.OrderType;
import exchange.core2.core.common.cmd.OrderCommand;
import exchange.core2.core.common.cmd.OrderCommandType;
import exchange.core2.core.common.config.ExchangeConfiguration;
import exchange.core2.core.common.config.InitialStateConfiguration;
import exchange.core2.core.common.config.PerformanceConfiguration;
import net.jpountz.lz4.*;
import net.jpountz.xxhash.XXHashFactory;
import net.openhft.chronicle.bytes.Bytes;
import net.openhft.chronicle.bytes.BytesIn;
import net.openhft.chronicle.bytes.WriteBytesMarshallable;
import net.openhft.chronicle.wire.InputStreamToWire;
import net.openhft.chronicle.wire.Wire;
import net.openhft.chronicle.wire.WireType;
import org.agrona.collections.MutableLong;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.*;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;
import java.util.function.Function;

public final class DiskSerializationProcessor implements ISerializationProcessor {

    private static final Logger log = LoggerFactory.getLogger(DiskSerializationProcessor.class);

    // Journal-only opcode. Older PLACE_ORDER records carry symbol fees implicitly.
    private static final byte PLACE_ORDER_WITH_FEES = 5;

    // Untagged withdrawals were admitted under the legacy balance-only rule.
    private static final byte WITHDRAWAL_WITH_MARGIN_CHECK = 15;

    // Keep older blocks readable when replaying with a smaller journal buffer.
    private static final int LEGACY_BLOCK_LIMIT = 1_000_000;

    private final int journalBufferFlushTrigger;
    private final long journalFileMaxSize;
    private final int journalBatchCompressThreshold;

    private final String exchangeId; // TODO validate
    private final Path folder;

    private final long baseSeq;
    private final AtomicLong nextSnapshotId;
    private String snapshotIdScanFailure;
    private final long resolvedSnapshotId;

    private final ByteBuffer journalWriteBuffer;
    private final ByteBuffer lz4WriteBuffer;

    private final LZ4Compressor lz4CompressorSnapshot;
    private final LZ4Compressor lz4CompressorJournal;
    private final LZ4SafeDecompressor lz4SafeDecompressor = LZ4Factory.fastestInstance().safeDecompressor();

    private ConcurrentSkipListMap<Long, SnapshotDescriptor> snapshotsIndex;

    private SnapshotDescriptor lastSnapshotDescriptor;
    private JournalDescriptor lastJournalDescriptor;


    private long baseSnapshotId;

    private volatile JournalPosition journalPosition;

    private RandomAccessFile raf;
    private FileChannel channel;
    private IOException journalWriteFailure;

    private int filesCounter = 0;

    private long writtenBytes = 0;

    private long lastJournalTimestamp = 0;

    private static final int MAX_COMMAND_SIZE_BYTES = 256;

    // PLACE_ORDER: action is bit 0, order type bits 1-4; this flag says that expireAt follows
    private static final int PLACE_ORDER_EXPIRE_AT_FLAG = 0x40;

    private record JournalPosition(long sequenceOffset, long afterRingSequence) {}

    /**
     * @param incompleteFile   the last journal file if it ends with an incomplete record, otherwise null
     * @param completeLength   the length of its complete records
     */
    private record ReplayResult(long lastSequence, int lastPartition, Path incompleteFile, long completeLength) {}

    private record ResolvedState(long snapshotId, long baseSeq) {}

    private record MainLogRecord(long snapshotId, String type, int instanceId, Long journalSeq) {}

//    private List<Integer> batchSizes = new ArrayList<>(100000);
//    final SingleWriterRecorder hdrRecorderRaw = new SingleWriterRecorder(Integer.MAX_VALUE, 2);
//    final SingleWriterRecorder hdrRecorderLz4 = new SingleWriterRecorder(Integer.MAX_VALUE, 2);

    public DiskSerializationProcessor(ExchangeConfiguration exchangeConfig,
                                      DiskSerializationProcessorConfiguration diskConfig) {

        final InitialStateConfiguration initStateCfg = exchangeConfig.getInitStateCfg();

        // checked here, so that an invalid configuration fails before any worker thread is started
        final long timestampLimitNs = initStateCfg.getJournalTimestampNs();
        if (exchangeConfig.getSerializationCfg().isEnableJournaling()
                && timestampLimitNs != 0 && timestampLimitNs != Long.MAX_VALUE) {
            // new commands would follow a state that lacks the later records of the same journal
            throw new IllegalStateException("Journaling cannot be enabled after a replay up to journalTimestampNs="
                    + timestampLimitNs + ". Disable journaling, or use 0 or Long.MAX_VALUE");
        }
        if (initStateCfg.isDiscoverLatestSnapshot()
                && timestampLimitNs != 0 && timestampLimitNs != Long.MAX_VALUE) {
            // discovery ignores snapshot time, and the chosen snapshot may already contain later changes
            throw new IllegalStateException("Automatic snapshot discovery does not support journalTimestampNs="
                    + timestampLimitNs + ". Select a snapshot taken at or before that time, or replay from the beginning");
        }

        this.exchangeId = initStateCfg.getExchangeId();
        this.folder = Paths.get(diskConfig.getStorageFolder());

        final PerformanceConfiguration perfCfg = exchangeConfig.getPerformanceCfg();
        final ResolvedState initial = resolveInitialState(initStateCfg, perfCfg);
        this.resolvedSnapshotId = initial.snapshotId();
        this.baseSeq = initial.baseSeq();
        this.baseSnapshotId = this.resolvedSnapshotId;
        final long maxSnapshotId = findMaxSnapshotId();
        this.nextSnapshotId = new AtomicLong(maxSnapshotId == Long.MAX_VALUE ? Long.MAX_VALUE : maxSnapshotId + 1);

        this.lastJournalDescriptor = null; // no journal
        this.lastSnapshotDescriptor = SnapshotDescriptor.createEmpty(perfCfg.getMatchingEnginesNum(), perfCfg.getRiskEnginesNum());

        final int journalBufferSize = diskConfig.getJournalBufferSize();

        this.journalFileMaxSize = diskConfig.getJournalFileMaxSize() - journalBufferSize;

        this.journalBufferFlushTrigger = journalBufferSize - MAX_COMMAND_SIZE_BYTES; // less than max command size in bytes
        this.journalBatchCompressThreshold = diskConfig.getJournalBatchCompressThreshold();

        this.journalWriteBuffer = ByteBuffer.allocateDirect(journalBufferSize);

        this.lz4CompressorJournal = diskConfig.getJournalLz4CompressorFactory().get();
        this.lz4CompressorSnapshot = diskConfig.getSnapshotLz4CompressorFactory().get();

        final int maxCompressedBlockLength = lz4CompressorJournal.maxCompressedLength(journalBufferSize);
        this.lz4WriteBuffer = ByteBuffer.allocate(maxCompressedBlockLength);
    }

    @Override
    public boolean storeData(long snapshotId,
                             long seq,
                             long timestampNs,
                             SerializedModuleType type,
                             int instanceId,
                             WriteBytesMarshallable obj) {

        registerSnapshotId(snapshotId);
        final Path path = resolveSnapshotPath(snapshotId, type, instanceId);

        log.debug("Writing state into file {} ...", path);

        try (final OutputStream os = Files.newOutputStream(path, StandardOpenOption.CREATE_NEW);
             final OutputStream bos = new BufferedOutputStream(os);
             final LZ4FrameOutputStream lz4os = new LZ4FrameOutputStream(
                     bos,
                     LZ4FrameOutputStream.BLOCKSIZE.SIZE_4MB,
                     -1,
                     lz4CompressorSnapshot,
                     XXHashFactory.fastestInstance().hash32(),
                     LZ4FrameOutputStream.FLG.Bits.BLOCK_INDEPENDENCE);
             final WireToOutputStream2 wireToOutputStream = new WireToOutputStream2(WireType.RAW, lz4os)) {

            final Wire wire = wireToOutputStream.getWire();

            wire.writeBytes(obj);

            log.debug("done serializing, flushing {} ...", path);
            wireToOutputStream.flush();
            //bos.flush();
            log.debug("completed {}", path);

        } catch (final IOException ex) {
            log.error("Can not write snapshot file: ", ex);
            return false;
        }

        final JournalPosition position = journalPosition;
        final long journalSeq = (position == null ? baseSeq : position.sequenceOffset()) + seq;
        synchronized (this) {
            // TODO improve format
            try (final OutputStream os = Files.newOutputStream(resolveMainLogPath(), StandardOpenOption.CREATE, StandardOpenOption.APPEND)) {
                os.write((System.currentTimeMillis() + " seq=" + seq + " timestampNs=" + timestampNs + " snapshotId=" + snapshotId
                        + " type=" + type.code + " instance=" + instanceId + " journalSeq=" + journalSeq + "\n").getBytes());
            } catch (final IOException ex) {
                log.error("Can not write main log file: ", ex);
                return false;
            }
        }

        return true;
    }

    @Override
    public <T> T loadData(long snapshotId,
                          SerializedModuleType type,
                          int instanceId,
                          Function<BytesIn, T> initFunc) {

        final Path path = resolveSnapshotPath(snapshotId, type, instanceId);

        log.debug("Loading state from {}", path);
        try (final InputStream is = Files.newInputStream(path, StandardOpenOption.READ);
             final InputStream bis = new BufferedInputStream(is);
             final LZ4FrameInputStream lz4is = new LZ4FrameInputStream(bis)) {

            // TODO improve reading algorithm
            final InputStreamToWire inputStreamToWire = new InputStreamToWire(WireType.RAW, lz4is);
            final Wire wire = inputStreamToWire.readOne();

            log.debug("start de-serializing...");

            AtomicReference<T> ref = new AtomicReference<>();
            wire.readBytes(bytes -> ref.set(initFunc.apply(bytes)));

            return ref.get();

        } catch (final IOException ex) {
            log.error("Can not read snapshot file: ", ex);
            throw new IllegalStateException(ex);
        }
    }

    /*
     * Modified from OpenHFT Chronicle Wire 2.17.34's WireToOutputStream (Apache-2.0).
     * This version uses a larger buffer, writes its contents in chunks, and releases it on close.
     */
    public class WireToOutputStream2 implements AutoCloseable {
        private final Bytes<ByteBuffer> bytes = Bytes.elasticByteBuffer(128 * 1024 * 1024);
        private final Wire wire;
        private final DataOutputStream dos;

        public WireToOutputStream2(WireType wireType, OutputStream os) {
            wire = wireType.apply(bytes);
            dos = new DataOutputStream(os);
        }

        public Wire getWire() {
            wire.clear();
            return wire;
        }

        public void flush() throws IOException {
            int length = Math.toIntExact(bytes.readRemaining());
            dos.writeInt(length);

            final byte[] buf = new byte[1024 * 1024];

            while (bytes.readPosition() < bytes.readLimit()) {
                int read = bytes.read(buf);
                dos.write(buf, 0, read);
            }
        }

        @Override
        public void close() {
            bytes.releaseLast();
        }
    }


    // On disk the bit marks per-order pricing. In memory only legacy replay needs a flag.
    private static int translateOrderFlags(final OrderCommandType type, final int flags) {
        return switch (type) {
            case PLACE_ORDER, MOVE_ORDER, CANCEL_ORDER, REDUCE_ORDER -> flags ^ OrderCommand.LEGACY_L2_REPLAY;
            default -> flags;
        };
    }

    // single threaded
    @Override
    public void writeToJournal(OrderCommand cmd, long dSeq, boolean eob) throws IOException {

        final JournalPosition position = journalPosition;
        if (position == null || dSeq <= position.afterRingSequence()) {
            return;
        }
        final long journalSeq = position.sequenceOffset() + dSeq;
        if (dSeq == position.afterRingSequence() + 1) {
            log.info("Enabled journaling at seq = {} ({}+{})", journalSeq, position.sequenceOffset(), dSeq);
        }

        boolean debug = false;

//        log.debug("Writing {}", cmd);

        final OrderCommandType cmdType = cmd.command;

        if (cmdType == OrderCommandType.SHUTDOWN_SIGNAL) {
            if (cmd.timestamp != 0) {
                lastJournalTimestamp = cmd.timestamp;
            }
            closeJournal();
            return;
        }

        checkJournalWriteFailure();
        if (!cmdType.isMutate()) {
            if (eob) {
                flushJournal();
            }
            return;
        }

        lastJournalTimestamp = cmd.timestamp;

        if (channel == null) {
            startNewFile(cmd.timestamp);
        }

        final ByteBuffer buffer = journalWriteBuffer;

        // mandatory fields
        final boolean hasOrderFees = cmdType == OrderCommandType.PLACE_ORDER
                && (cmd.orderTakerFee != -1 || cmd.orderMakerFee != -1);
        final boolean checkedWithdrawal = cmdType == OrderCommandType.BALANCE_ADJUSTMENT && cmd.price < 0
                && (cmd.serviceFlags & OrderCommand.LEGACY_WITHDRAWAL_REPLAY) == 0;
        final byte opcode = hasOrderFees ? PLACE_ORDER_WITH_FEES
                : checkedWithdrawal ? WITHDRAWAL_WITH_MARGIN_CHECK : cmdType.getCode();
        buffer.put(opcode);
        buffer.putLong(journalSeq); // 8 bytes - can be compressed as delta
        buffer.putLong(cmd.timestamp); // 8 bytes - can be compressed as delta
        buffer.putInt(translateOrderFlags(cmdType, cmd.serviceFlags & ~OrderCommand.LEGACY_WITHDRAWAL_REPLAY));
        buffer.putLong(cmd.eventsGroup); // 8 bytes - can be compressed as delta

        if (debug)
            log.debug("LOG {} eventsGroup={} serviceFlags={}", String.format("seq=%d t=%d cmd=%X (%s) ", journalSeq, cmd.timestamp, cmdType.getCode(), cmdType), cmd.eventsGroup, cmd.serviceFlags);

        if (cmdType == OrderCommandType.MOVE_ORDER) {

            buffer.putLong(cmd.uidHi); // 16 bytes user UUID
            buffer.putLong(cmd.uidLo);
            buffer.putInt(cmd.symbol); // 4 bytes can be compressed as dictionary
            buffer.putLong(cmd.orderIdHi); // 16 bytes order UUID
            buffer.putLong(cmd.orderIdLo);
            buffer.putLong(cmd.price); // 8 bytes - can be compressed as delta

            if (debug)
                log.debug("move order seq={} t={} orderId={} symbol={} uid={} price={}", journalSeq, cmd.timestamp, cmd.getOrderId(), cmd.symbol, cmd.getUid(), cmd.price);

        } else if (cmdType == OrderCommandType.CANCEL_ORDER) {

            buffer.putLong(cmd.uidHi); // 16 bytes user UUID
            buffer.putLong(cmd.uidLo);
            buffer.putInt(cmd.symbol); // 4 bytes can be compressed as dictionary
            buffer.putLong(cmd.orderIdHi); // 16 bytes order UUID
            buffer.putLong(cmd.orderIdLo);

            if (debug)
                log.debug("cancel order seq={} t={} orderId={} symbol={} uid={}", journalSeq, cmd.timestamp, cmd.getOrderId(), cmd.symbol, cmd.getUid());

        } else if (cmdType == OrderCommandType.REDUCE_ORDER) {

            buffer.putLong(cmd.uidHi); // 16 bytes user UUID
            buffer.putLong(cmd.uidLo);
            buffer.putInt(cmd.symbol); // 4 bytes can be compressed as dictionary
            buffer.putLong(cmd.orderIdHi); // 16 bytes order UUID
            buffer.putLong(cmd.orderIdLo);
            buffer.putLong(cmd.size); // 8 bytes - can be compressed as low value

            if (debug)
                log.debug("reduce order seq={} t={} orderId={} symbol={} uid={} size={}", journalSeq, cmd.timestamp, cmd.getOrderId(), cmd.symbol, cmd.getUid(), cmd.size);

        } else if (cmdType == OrderCommandType.PLACE_ORDER) {

            buffer.putLong(cmd.uidHi); // 16 bytes user UUID
            buffer.putLong(cmd.uidLo);
            buffer.putInt(cmd.symbol); // 4 bytes can be compressed as dictionary
            buffer.putLong(cmd.orderIdHi); // 16 bytes order UUID
            buffer.putLong(cmd.orderIdLo);
            buffer.putLong(cmd.price); // 8 bytes - can be compressed as delta
            buffer.putLong(cmd.reserveBidPrice); // 8 bytes - can be compressed (diff to price or 0)
            buffer.putLong(cmd.size); // 8 bytes - can be compressed
            if (hasOrderFees) {
                buffer.putLong(cmd.orderTakerFee);
                buffer.putLong(cmd.orderMakerFee);
            }
            buffer.putInt(cmd.userCookie); // 4 bytes can be log-compressed

            final boolean hasExpireAt = cmd.expireAt != 0L;
            final int actionAndType = (cmd.orderType.getCode() << 1) | cmd.action.getCode()
                    | (hasExpireAt ? PLACE_ORDER_EXPIRE_AT_FLAG : 0);
            byte actionAndType1 = (byte) actionAndType;
            buffer.put(actionAndType1); // 1 byte
            if (hasExpireAt) {
                buffer.putLong(cmd.expireAt); // 8 bytes, GTT orders only
            }

            if (debug)
                log.debug("place order seq={} t={} orderId={} symbol={} uid={} price={} reserveBidPrice={} size={} userCookie={} {}/{} actionAndType={}",
                        journalSeq, cmd.timestamp, cmd.getOrderId(), cmd.symbol, cmd.getUid(), cmd.price, cmd.reserveBidPrice, cmd.size, cmd.userCookie, cmd.action, cmd.orderType, actionAndType1);

        } else if (cmdType == OrderCommandType.BALANCE_ADJUSTMENT) {

            buffer.putLong(cmd.uidHi); // 16 bytes user UUID
            buffer.putLong(cmd.uidLo);
            buffer.putInt(cmd.symbol); // 4 bytes can be compressed as dictionary (currency)
            buffer.putLong(cmd.orderIdLo); // 8 bytes can be compressed as delta (transaction)
            buffer.putLong(cmd.price); // 8 bytes - can be compressed as low value (amount)
            buffer.put(cmd.orderType.getCode()); // 1 byte (adjustment or suspend)

        } else if (cmdType == OrderCommandType.ADD_USER ||
                cmdType == OrderCommandType.SUSPEND_USER ||
                cmdType == OrderCommandType.RESUME_USER ||
                cmdType == OrderCommandType.REMOVE_USER) {

            buffer.putLong(cmd.uidHi); // 16 bytes user UUID
            buffer.putLong(cmd.uidLo);

        } else if (cmdType == OrderCommandType.BINARY_DATA_COMMAND) {

//            if (debug) log.debug("LOG BINARY_DATA_COMMAND {}", String.format("seq=%d f=%d word0=%X word1=%X word2=%X word3=%X word4=%X",
//                    journalSeq, (byte) cmd.symbol, cmd.orderId, cmd.price, cmd.reserveBidPrice, cmd.size, cmd.uid));

            buffer.put((byte) cmd.symbol); // 1 byte (0 or -1)
            buffer.putLong(cmd.orderIdLo); // 8 bytes word0
            buffer.putLong(cmd.price); // 8 bytes word1
            buffer.putLong(cmd.reserveBidPrice); // 8 bytes word2
            buffer.putLong(cmd.size); // 8 bytes word3
            buffer.putLong(cmd.uidHi); // 8 bytes word4
            buffer.putLong(cmd.uidLo); // 8 bytes word5

//        } else if (cmdType == OrderCommandType.PERSIST_STATE_MATCHING ||
//                cmdType == OrderCommandType.PERSIST_STATE_RISK) {
//            buffer.putLong(cmd.orderId); // 8 bytes
        }

        if (cmdType == OrderCommandType.PERSIST_STATE_RISK) {

            // register snapshot change
            registerNextSnapshot(cmd.orderIdLo, journalSeq, cmd.timestamp);

            // start new file
            baseSnapshotId = cmd.orderIdLo;
            filesCounter = 0;

            flushBufferSync(true, cmd.timestamp);

        } else if (cmdType == OrderCommandType.RESET) {

            // forcing to start next journal file on reset (useful for testing)
            flushBufferSync(true, cmd.timestamp);

        } else if (eob || buffer.position() >= journalBufferFlushTrigger) {

            // flushing on end of batch or when buffer is full
            flushBufferSync(false, cmd.timestamp);
        }

    }

    private void checkJournalWriteFailure() throws IOException {
        if (journalWriteFailure != null) {
            throw new IOException("Previous journal write failed", journalWriteFailure);
        }
    }

    public void flushJournal() throws IOException {
        checkJournalWriteFailure();
        if (channel != null && journalWriteBuffer.position() > 0) {
            flushBufferSync(false, lastJournalTimestamp);
        }
    }

    public void closeJournal() throws IOException {
        if (channel != null) {
            try {
                // After a partial write the buffer position counts bytes already on disk.
                // Leave the incomplete tail for recovery instead of writing that prefix again.
                if (journalWriteFailure == null) {
                    flushJournal();
                    log.debug("Shutdown signal received, flushed to disk");
                }
            } finally {
                raf.close();
                raf = null;
                channel = null;
            }
        }
    }

    @Override
    public void enableJournaling(long afterSeq, ExchangeApi api) {
        journalPosition = afterSeq == -1 ? null : new JournalPosition(baseSeq, afterSeq - baseSeq);
        api.groupingControl(0, 1);
    }

    public static String byteArrayToHex(byte[] a) {
        StringBuilder sb = new StringBuilder(a.length * 2);
        for (byte b : a)
            sb.append(String.format("%02x ", b));
        return sb.toString();
    }

    @Override
    public NavigableMap<Long, SnapshotDescriptor> findAllSnapshotPoints() {
        return snapshotsIndex;
    }

    @Override
    public void replayJournalStep(long snapshotId, long seqFrom, long seqTo, ExchangeApi exchangeApi) {
        throw new UnsupportedOperationException();
    }

    @Override
    public long replayJournalFull(InitialStateConfiguration initialCfg, ExchangeApi api) {
        return replayJournal(initialCfg, api).lastSequence();
    }

    private ReplayResult replayJournal(InitialStateConfiguration initialCfg, ExchangeApi api) {
        final long replayBaseSeq = resolveSnapshotBaseSeq(initialCfg);
        final long replaySnapshotId = resolveSnapshotId(initialCfg);
        if (initialCfg.getJournalTimestampNs() == 0) {
            log.debug("No need to replay journal, returning baseSeq={}", replayBaseSeq);

            return new ReplayResult(replayBaseSeq, 0, null, -1L);
        }
        log.debug("Replaying journal...");

//        log.info("Read total: {} bytes ", totalBytesRead);

        api.groupingControl(0, 0);


        final MutableLong lastSeq = new MutableLong(replayBaseSeq);

        int partitionCounter = 1;
        while (true) {

            final Path path = resolveJournalPath(partitionCounter, replaySnapshotId);

            log.debug("Reading journal file: {}", path.toFile());
            final InputStream stream;
            try {
                stream = Files.newInputStream(path);
            } catch (NoSuchFileException ex) {
                log.debug("return lastSeq={}, file not found: {}", lastSeq, ex.getMessage());
                return new ReplayResult(lastSeq.value, partitionCounter - 1, null, -1L);
            } catch (IOException ex) {
                throw new UncheckedIOException("Could not open journal file " + path, ex);
            }

            long incompleteRecordAt = -1L;
            // every layer is a resource, so the file is closed on any exit, including a failing wrapper constructor
            try (stream;
                 final RecordCountingInputStream counter = new RecordCountingInputStream(new BufferedInputStream(stream));
                 final DataInputStream dis = new DataInputStream(counter)) {
                try {
                    if (readCommands(dis, api, lastSeq, counter, initialCfg.getJournalTimestampNs())) {
                        log.debug("Replay stopped at the journal timestamp limit, lastSeq={}", lastSeq);
                        return new ReplayResult(lastSeq.value, partitionCounter, null, -1L);
                    }
                } catch (EOFException ex) {
                    // only a record of the file itself gets here, readCommands reports a cut compressed block as corrupted
                    incompleteRecordAt = counter.recordStart;
                }
            } catch (IOException ex) {
                throw new UncheckedIOException("Could not read journal file " + path + " after seq " + lastSeq.value, ex);
            }

            if (incompleteRecordAt >= 0) {
                // A write cut by a crash leaves an incomplete record at the end of the last file.
                // Anywhere else commands after it would be lost, so the recovery must not go on.
                final Path next = resolveJournalPath(partitionCounter + 1, replaySnapshotId);
                if (Files.exists(next)) {
                    throw new IllegalStateException("Journal file " + path + " has an incomplete record at byte "
                            + incompleteRecordAt + " after seq " + lastSeq.value + ", but the journal continues in " + next);
                }
                log.warn("Journal file {} ends with an incomplete record at byte {}, last complete seq={}; not replayed",
                        path, incompleteRecordAt, lastSeq.value);
                return new ReplayResult(lastSeq.value, partitionCounter, path, incompleteRecordAt);
            }

            partitionCounter++;
            log.debug("Trying next partition {}", partitionCounter);
        }
    }

    /**
     * Counts the bytes taken from the stream to know where the record being read starts.
     */
    private static final class RecordCountingInputStream extends FilterInputStream {

        private long position;
        private long recordStart;

        RecordCountingInputStream(final InputStream in) {
            super(in);
        }

        void markRecordStart() {
            recordStart = position;
        }

        @Override
        public int read() throws IOException {
            final int b = super.read();
            if (b >= 0) {
                position++;
            }
            return b;
        }

        @Override
        public int read(final byte[] b, final int off, final int len) throws IOException {
            final int n = super.read(b, off, len);
            if (n > 0) {
                position += n;
            }
            return n;
        }

        @Override
        public long skip(final long n) throws IOException {
            final long skipped = super.skip(n);
            position += skipped;
            return skipped;
        }

        @Override
        public boolean markSupported() {
            return false;
        }
    }

    /**
     * Reads commands until the end of the stream.
     *
     * @param counter          the stream of a journal file, or null for the content of a compressed block
     * @param timestampLimitNs commands with a later timestamp are not replayed
     * @return true if reading stopped at a command later than timestampLimitNs
     * @throws EOFException only when a record of the journal file is cut off at its end
     */
    private boolean readCommands(final DataInputStream jr,
                                 final ExchangeApi api,
                                 final MutableLong lastSeq,
                                 final RecordCountingInputStream counter,
                                 final long timestampLimitNs) throws IOException {

        final boolean insideCompressedBlock = counter == null;

        while (true) {

            boolean debug = false;
//            boolean debug = insideCompressedBlock;

            if (counter != null) {
                counter.markRecordStart();
            }
            final int firstByte = jr.read();
            if (firstByte < 0) {
                return false;
            }
            final byte cmd = (byte) firstByte;

            if (debug) log.debug("COMPR STEP lastSeq={} ", lastSeq);

            if (cmd == OrderCommandType.RESERVED_COMPRESSED.getCode()) {

                if (insideCompressedBlock) {
                    throw new IllegalStateException("Recursive compression block (data corrupted)");
                }

                int size = jr.readInt();
                int origSize = jr.readInt();

//                log.debug("{}->{}", size, origSize);

                if (size < 0 || size > Math.max(LEGACY_BLOCK_LIMIT, lz4WriteBuffer.capacity())) {
                    throw new IllegalStateException("Bad compressed block size = " + size + "(data corrupted)");
                }

                if (origSize < 0 || origSize > Math.max(LEGACY_BLOCK_LIMIT, journalWriteBuffer.capacity())) {
                    throw new IllegalStateException("Bad original block size = " + origSize + "(data corrupted)");
                }

                // EOFException here means the block itself is cut off at the end of the file
                final byte[] compressedArray = new byte[size];
                jr.readFully(compressedArray);

//                log.debug("Decoding block {}", origSize);
                final byte[] originalArray = lz4SafeDecompressor.decompress(compressedArray, origSize);
                if (originalArray.length != origSize) {
                    throw new IllegalStateException("Compressed block decoded to " + originalArray.length
                            + " bytes instead of " + origSize + " (data corrupted)");
                }

                // read compressed block recursively
                try (final ByteArrayInputStream bis = new ByteArrayInputStream(originalArray);
                     final DataInputStream dis = new DataInputStream(bis)) {

                    if (readCommands(dis, api, lastSeq, null, timestampLimitNs)) {
                        return true;
                    }
                } catch (EOFException ex) {
                    // the whole block was read, so a command cut inside it is not a crash at the end of the file
                    throw new IllegalStateException("Incomplete command inside a compressed block after seq "
                            + lastSeq.value + " (data corrupted)", ex);
                }

            } else {

                final long seq = jr.readLong();

                final long timestampNs = jr.readLong();
                // timestamps never decrease in the journal, so no command after this one is within the limit
                if (timestampNs > timestampLimitNs) {
                    return true;
                }
                final int journalFlags = jr.readInt();
                final long eventsGroup = jr.readLong();
                final boolean hasOrderFees = cmd == PLACE_ORDER_WITH_FEES;
                final OrderCommandType cmdType = switch (cmd) {
                    case PLACE_ORDER_WITH_FEES -> OrderCommandType.PLACE_ORDER;
                    case WITHDRAWAL_WITH_MARGIN_CHECK -> OrderCommandType.BALANCE_ADJUSTMENT;
                    default -> OrderCommandType.fromCode(cmd);
                };

                final int serviceFlags = translateOrderFlags(cmdType, journalFlags);
                if (seq != lastSeq.value + 1) {
                    log.warn("Sequence gap {}->{} ({})", lastSeq, seq, seq - lastSeq.value);
//                    log.debug("timestampNs={} eventsGroup={} serviceFlags={} cmdType={}", timestampNs, eventsGroup, serviceFlags, cmdType);
                }

//                log.debug("command seq={} {}", seq, cmdType);

                if (debug) log.debug("eventsGroup={} serviceFlags={} cmdType={}", eventsGroup, serviceFlags, cmdType);

                if (cmdType == OrderCommandType.MOVE_ORDER) {

                    final long uidHi = jr.readLong(); // 16 bytes user UUID
                    final long uidLo = jr.readLong();
                    final int symbol = jr.readInt();// 4 bytes can be compressed as dictionary
                    final long orderIdHi = jr.readLong(); // 16 bytes order UUID
                    final long orderIdLo = jr.readLong();
                    final long price = jr.readLong(); // 8 bytes - can be compressed as delta

                    if (debug)
                        log.debug("move order seq={} t={} orderId={} symbol={} uid={} price={}", seq, timestampNs, new UUID(orderIdHi, orderIdLo), symbol, new UUID(uidHi, uidLo), price);

                    api.moveOrder(serviceFlags, eventsGroup, timestampNs, price, orderIdHi, orderIdLo, symbol, uidHi, uidLo);

                } else if (cmdType == OrderCommandType.CANCEL_ORDER) {

                    final long uidHi = jr.readLong(); // 16 bytes user UUID
                    final long uidLo = jr.readLong();
                    final int symbol = jr.readInt();// 4 bytes can be compressed as dictionary
                    final long orderIdHi = jr.readLong(); // 16 bytes order UUID
                    final long orderIdLo = jr.readLong();

                    if (debug)
                        log.debug("cancel order seq={} t={} orderId={} symbol={} uid={}", seq, timestampNs, new UUID(orderIdHi, orderIdLo), symbol, new UUID(uidHi, uidLo));

                    api.cancelOrder(serviceFlags, eventsGroup, timestampNs, orderIdHi, orderIdLo, symbol, uidHi, uidLo);

                } else if (cmdType == OrderCommandType.REDUCE_ORDER) {

                    final long uidHi = jr.readLong(); // 16 bytes user UUID
                    final long uidLo = jr.readLong();
                    final int symbol = jr.readInt();// 4 bytes can be compressed as dictionary
                    final long orderIdHi = jr.readLong(); // 16 bytes order UUID
                    final long orderIdLo = jr.readLong();
                    final long reduceSize = jr.readLong(); // 8 bytes - can be compressed as low value

                    if (debug)
                        log.debug("reduce order seq={} t={} orderId={} symbol={} uid={} reduceSize={}", seq, timestampNs, new UUID(orderIdHi, orderIdLo), symbol, new UUID(uidHi, uidLo), reduceSize);

                    api.reduceOrder(serviceFlags, eventsGroup, timestampNs, reduceSize, orderIdHi, orderIdLo, symbol, uidHi, uidLo);

                } else if (cmdType == OrderCommandType.PLACE_ORDER) {

                    final long uidHi = jr.readLong(); // 16 bytes user UUID
                    final long uidLo = jr.readLong();
                    final int symbol = jr.readInt();// 4 bytes can be compressed as dictionary
                    final long orderIdHi = jr.readLong(); // 16 bytes order UUID
                    final long orderIdLo = jr.readLong();
                    final long price = jr.readLong(); // 8 bytes - can be compressed as delta
                    final long reservedBidPrice = jr.readLong(); // 8 bytes - can be compressed (diff to price or 0)
                    final long size = jr.readLong(); // 8 bytes - can be compressed
                    final long orderTakerFee = hasOrderFees ? jr.readLong() : -1;
                    final long orderMakerFee = hasOrderFees ? jr.readLong() : -1;
                    final int userCookie = jr.readInt(); // 4 bytes can be compressed as a optional low value

                    final byte actionAndType = jr.readByte(); // 1 byte
                    final OrderAction orderAction = OrderAction.of((byte) (actionAndType & 0b1));
                    final OrderType orderType = OrderType.of((byte) ((actionAndType >> 1) & 0b1111));
                    final long expireAt = (actionAndType & PLACE_ORDER_EXPIRE_AT_FLAG) != 0 ? jr.readLong() : 0L;

                    if (debug)
                        log.debug("place order seq={} t={} orderId={} symbol={} uid={} price={} reserveBidPrice={} size={} userCookie={} {}/{} actionAndType={}", seq, timestampNs, new UUID(orderIdHi, orderIdLo), symbol, new UUID(uidHi, uidLo), price, reservedBidPrice, size, userCookie, orderAction, orderType, actionAndType);

                    api.placeNewOrder(serviceFlags, eventsGroup, timestampNs, orderIdHi, orderIdLo, userCookie, price,
                            reservedBidPrice, size, orderAction, orderType, symbol, uidHi, uidLo, orderTakerFee, orderMakerFee,
                            expireAt);

                } else if (cmdType == OrderCommandType.BALANCE_ADJUSTMENT) {

                    final long uidHi = jr.readLong(); // 16 bytes user UUID
                    final long uidLo = jr.readLong();
                    final int currency = jr.readInt();// 4 bytes can be compressed as dictionary (currency)
                    final long transactionId = jr.readLong(); // 8 bytes can be compressed as delta (transaction)
                    final long amount = jr.readLong(); // 8 bytes - can be compressed as low value (amount)
                    final BalanceAdjustmentType adjustmentType = BalanceAdjustmentType.of(jr.readByte()); // 1 byte (adjustment or suspend)

                    if (debug)
                        log.debug("balanceAdjustment seq={}  {} uid:{} curre:{}", seq, timestampNs, new UUID(uidHi, uidLo), currency);

                    final int replayFlags = amount < 0 && cmd != WITHDRAWAL_WITH_MARGIN_CHECK
                            ? serviceFlags | OrderCommand.LEGACY_WITHDRAWAL_REPLAY : serviceFlags;
                    api.balanceAdjustment(replayFlags, eventsGroup, timestampNs, uidHi, uidLo, transactionId, currency, amount, adjustmentType);

                } else if (cmdType == OrderCommandType.ADD_USER) {

                    final long uidHi = jr.readLong(); // 16 bytes user UUID
                    final long uidLo = jr.readLong();

                    if (debug) log.debug("add user  seq={}  {} uid:{} ", seq, timestampNs, new UUID(uidHi, uidLo));

                    api.createUser(serviceFlags, eventsGroup, timestampNs, uidHi, uidLo);

                } else if (cmdType == OrderCommandType.SUSPEND_USER) {

                    final long uidHi = jr.readLong(); // 16 bytes user UUID
                    final long uidLo = jr.readLong();

                    if (debug) log.debug("suspend user seq={}  {} uid:{} ", seq, timestampNs, new UUID(uidHi, uidLo));

                    api.suspendUser(serviceFlags, eventsGroup, timestampNs, uidHi, uidLo);

                } else if (cmdType == OrderCommandType.RESUME_USER) {

                    final long uidHi = jr.readLong(); // 16 bytes user UUID
                    final long uidLo = jr.readLong();

                    if (debug) log.debug("resume user seq={}  {} uid:{} ", seq, timestampNs, new UUID(uidHi, uidLo));

                    api.resumeUser(serviceFlags, eventsGroup, timestampNs, uidHi, uidLo);

                } else if (cmdType == OrderCommandType.REMOVE_USER) {

                    final long uidHi = jr.readLong(); // 16 bytes user UUID
                    final long uidLo = jr.readLong();

                    if (debug) log.debug("remove user seq={}  {} uid:{} ", seq, timestampNs, new UUID(uidHi, uidLo));

                    api.removeUser(serviceFlags, eventsGroup, timestampNs, uidHi, uidLo);

                } else if (cmdType == OrderCommandType.BINARY_DATA_COMMAND) {

                    final byte lastFlag = jr.readByte(); // 1 byte (0 or -1)
                    final long word0 = jr.readLong(); // 8 bytes word0
                    final long word1 = jr.readLong(); // 8 bytes word1
                    final long word2 = jr.readLong(); // 8 bytes word2
                    final long word3 = jr.readLong(); // 8 bytes word3
                    final long word4 = jr.readLong(); // 8 bytes word4
                    final long word5 = jr.readLong(); // 8 bytes word5

                    if (debug)
                        log.debug("binary data seq={} t:{} {}", seq, timestampNs, String.format("f=%d word0=%X word1=%X word2=%X word3=%X word4=%X", lastFlag, word0, word1, word2, word3, word4));

                    api.binaryData(serviceFlags, eventsGroup, timestampNs, lastFlag, word0, word1, word2, word3, word4, word5);

                } else if (cmdType == OrderCommandType.PERSIST_STATE_MATCHING
                        || cmdType == OrderCommandType.PERSIST_STATE_RISK) {
                    // Snapshot control records carry no payload and are not replayed.
                } else if (cmdType == OrderCommandType.RESET) {

                    api.reset(timestampNs);

                } else {

                    log.debug("eventsGroup={} serviceFlags={} cmdType={}", eventsGroup, serviceFlags, cmdType);

                    throw new IllegalStateException("unexpected command");
                }

                // A complete header can still be followed by a truncated payload.
                lastSeq.value = seq;
            }
        }

    }


    @Override
    public void replayJournalFullAndThenEnableJouraling(InitialStateConfiguration initialStateConfiguration, ExchangeApi exchangeApi) {
        final long timestampLimitNs = initialStateConfiguration.getJournalTimestampNs();
        final ReplayResult replay = replayJournal(initialStateConfiguration, exchangeApi);
        if (replay.incompleteFile() != null && timestampLimitNs == Long.MAX_VALUE) {
            // Journaling goes on in a new file, which would leave the incomplete record in the middle of the journal.
            truncateIncompleteRecord(replay.incompleteFile(), replay.completeLength());
        }
        if (initialStateConfiguration.getJournalTimestampNs() == 0) {
            enableJournaling(replay.lastSequence(), exchangeApi);
        } else {
            filesCounter = replay.lastPartition();
            // Replay uses new ring slots. Map the end-of-replay slot to the last persisted sequence.
            exchangeApi.groupingControl(0, 1, ringSeq ->
                    journalPosition = new JournalPosition(replay.lastSequence() - ringSeq, ringSeq));
        }
    }

    private static void truncateIncompleteRecord(final Path file, final long completeLength) {
        try (FileChannel ch = FileChannel.open(file, StandardOpenOption.WRITE)) {
            final long size = ch.size();
            ch.truncate(completeLength);
            ch.force(true);
            log.warn("Removed the incomplete record from journal file {}: {} -> {} bytes", file, size, completeLength);
        } catch (IOException ex) {
            throw new UncheckedIOException("Could not remove the incomplete record from journal file " + file, ex);
        }
    }

    @Override
    public long generateSnapshotId() {
        final String scanFailure = snapshotIdScanFailure;
        if (scanFailure != null) {
            throw new IllegalStateException("Cannot generate a snapshot id for exchange '" + exchangeId
                    + "': existing snapshot metadata could not be scanned (" + scanFailure
                    + "). An explicit nonzero dumpId can still be used.");
        }
        while (true) {
            final long current = nextSnapshotId.get();
            if (current == Long.MAX_VALUE) {
                throw new IllegalStateException("Snapshot id space exhausted for exchange '" + exchangeId + "'");
            }
            if (nextSnapshotId.compareAndSet(current, current + 1)) {
                return current;
            }
        }
    }

    @Override
    public void registerSnapshotId(long snapshotId) {
        if (snapshotId <= 0) {
            return;
        }
        final long next = snapshotId == Long.MAX_VALUE ? Long.MAX_VALUE : snapshotId + 1;
        nextSnapshotId.updateAndGet(current -> Math.max(current, next));
    }

    private long findMaxSnapshotId() {
        long max = 0;
        final BasicFileAttributes folderAttrs;
        try {
            folderAttrs = Files.readAttributes(folder, BasicFileAttributes.class);
        } catch (NoSuchFileException ex) {
            return max; // no snapshot metadata on disk yet
        } catch (IOException ex) {
            snapshotIdScanFailure = "could not read storage folder " + folder + ": " + ex.getMessage();
            return max;
        }
        if (!folderAttrs.isDirectory()) {
            snapshotIdScanFailure = "storage folder " + folder + " is not a directory";
            return max;
        }
        final Pattern snapshotPattern = Pattern.compile(
                Pattern.quote(exchangeId) + "_snapshot_(\\d+)_(RE|ME)(\\d+)\\.ecs");
        final Pattern journalPattern = Pattern.compile(
                Pattern.quote(exchangeId) + "_journal_(\\d+)_[0-9A-Fa-f]+\\.ecj");
        try (final Stream<Path> files = Files.list(folder)) {
            final Iterator<Path> iterator = files.iterator();
            while (iterator.hasNext()) {
                final String fileName = iterator.next().getFileName().toString();
                String idGroup = null;
                final Matcher snapshotMatcher = snapshotPattern.matcher(fileName);
                if (snapshotMatcher.matches()) {
                    idGroup = snapshotMatcher.group(1);
                } else {
                    final Matcher journalMatcher = journalPattern.matcher(fileName);
                    if (journalMatcher.matches()) {
                        idGroup = journalMatcher.group(1);
                    }
                }
                if (idGroup == null) {
                    continue;
                }
                try {
                    max = Math.max(max, Long.parseLong(idGroup));
                } catch (NumberFormatException ignored) {
                    // Ignore an unparseable id; generated ids still avoid readable ids.
                }
            }
        } catch (IOException | UncheckedIOException ex) {
            snapshotIdScanFailure = "could not list storage folder " + folder + ": " + ex.getMessage();
            return max;
        }
        final Path mainLog = resolveMainLogPath();
        final BasicFileAttributes mainLogAttrs;
        try {
            mainLogAttrs = Files.readAttributes(mainLog, BasicFileAttributes.class);
        } catch (NoSuchFileException ex) {
            return max; // main log absent: snapshot and journal files are the only metadata
        } catch (IOException ex) {
            snapshotIdScanFailure = "could not read main log " + mainLog + ": " + ex.getMessage();
            return max;
        }
        if (!mainLogAttrs.isRegularFile()) {
            snapshotIdScanFailure = "main log " + mainLog + " is not a regular file";
            return max;
        }
        final Pattern pattern = Pattern.compile("snapshotId=(-?\\d+)");
        try (final Stream<String> lines = Files.lines(mainLog, java.nio.charset.StandardCharsets.UTF_8)) {
            final Iterator<String> iterator = lines.iterator();
            while (iterator.hasNext()) {
                final Matcher matcher = pattern.matcher(iterator.next());
                if (matcher.find()) {
                    try {
                        max = Math.max(max, Long.parseLong(matcher.group(1)));
                    } catch (NumberFormatException ignored) {
                    }
                }
            }
        } catch (IOException | UncheckedIOException ex) {
            snapshotIdScanFailure = "could not read main log " + mainLog + ": " + ex.getMessage();
        }
        return max;
    }

    @Override
    public long resolveSnapshotId(InitialStateConfiguration initStateCfg) {
        return initStateCfg.isDiscoverLatestSnapshot() ? resolvedSnapshotId : initStateCfg.getSnapshotId();
    }

    @Override
    public long resolveSnapshotBaseSeq(InitialStateConfiguration initStateCfg) {
        return initStateCfg.isDiscoverLatestSnapshot() ? baseSeq : initStateCfg.getSnapshotBaseSeq();
    }

    private ResolvedState resolveInitialState(InitialStateConfiguration initStateCfg, PerformanceConfiguration perfCfg) {
        if (!initStateCfg.isDiscoverLatestSnapshot()) {
            return new ResolvedState(initStateCfg.getSnapshotId(), initStateCfg.getSnapshotBaseSeq());
        }

        final int matchingEngines = perfCfg.getMatchingEnginesNum();
        final int riskEngines = perfCfg.getRiskEnginesNum();
        final Set<String> expectedParts = new HashSet<>();
        for (int i = 0; i < matchingEngines; i++) {
            expectedParts.add("ME" + i);
        }
        for (int i = 0; i < riskEngines; i++) {
            expectedParts.add("RE" + i);
        }

        final Map<Long, Set<String>> files = scanSnapshotFiles();
        final List<Long> completeFiles = files.entrySet().stream()
                .filter(entry -> entry.getValue().containsAll(expectedParts))
                .map(Map.Entry::getKey)
                .sorted(Comparator.reverseOrder())
                .toList();
        if (completeFiles.isEmpty()) {
            throw new IllegalStateException("No complete snapshot found for exchange '" + exchangeId
                    + "' in " + folder + " (matchingEngines=" + matchingEngines + ", riskEngines=" + riskEngines + ")");
        }

        final Path mainLog = resolveMainLogPath();
        if (!Files.exists(mainLog)) {
            throw new IllegalStateException("Cannot determine base sequence for snapshot " + completeFiles.get(0)
                    + ": main log " + mainLog + " is missing");
        }
        final Map<Long, Map<String, MainLogRecord>> records = parseMainLog(mainLog);
        final List<Long> skipped = new ArrayList<>();
        // Snapshot ids only need to be unique and nonzero, so rank complete
        // candidates by their validated RE journalSeq instead of by id.
        Long selectedId = null;
        Long tiedId = null;
        long selectedBaseSeq = 0;
        for (final long snapshotId : completeFiles) {
            final Map<String, MainLogRecord> parts = records.get(snapshotId);
            if (parts == null || !parts.keySet().containsAll(expectedParts)) {
                skipped.add(snapshotId);
                continue;
            }
            Long base = null;
            for (int i = 0; i < riskEngines; i++) {
                final MainLogRecord part = parts.get("RE" + i);
                if (part.journalSeq() == null) {
                    throw new IllegalStateException("Cannot determine base sequence for snapshot " + snapshotId
                            + ": RE instance " + i + " entry in " + mainLog + " has no journalSeq");
                }
                if (base == null) {
                    base = part.journalSeq();
                } else if (base.longValue() != part.journalSeq().longValue()) {
                    throw new IllegalStateException("Inconsistent base sequence for snapshot " + snapshotId
                            + " in " + mainLog + ": RE entries report " + base + " and " + part.journalSeq());
                }
            }
            if (base == null) {
                throw new IllegalStateException("Cannot determine base sequence for snapshot " + snapshotId
                        + ": no risk engine entry in " + mainLog);
            }
            if (selectedId == null || base > selectedBaseSeq) {
                selectedId = snapshotId;
                selectedBaseSeq = base;
                tiedId = null;
            } else if (base == selectedBaseSeq) {
                // A tie only matters when it involves the highest sequence seen so far;
                // a later, higher sequence supersedes it.
                tiedId = snapshotId;
            }
        }
        if (selectedId == null) {
            throw new IllegalStateException("No complete snapshot found for exchange '" + exchangeId + "' in " + folder
                    + " (skipped incomplete snapshot ids: " + skipped + ")");
        }
        if (tiedId != null) {
            throw new IllegalStateException("Cannot determine the latest snapshot for exchange '" + exchangeId
                    + "' in " + mainLog + ": snapshots " + selectedId + " and " + tiedId
                    + " report the same journalSeq " + selectedBaseSeq);
        }
        if (!skipped.isEmpty()) {
            log.info("Skipped incomplete snapshots {} while selecting snapshot {}", skipped, selectedId);
        }
        return new ResolvedState(selectedId, selectedBaseSeq);
    }

    private Map<Long, Set<String>> scanSnapshotFiles() {
        final Map<Long, Set<String>> result = new HashMap<>();
        if (!Files.isDirectory(folder)) {
            return result;
        }
        final Pattern pattern = Pattern.compile(
                Pattern.quote(exchangeId) + "_snapshot_(-?\\d+)_(RE|ME)(\\d+)\\.ecs");
        try (final Stream<Path> files = Files.list(folder)) {
            files.forEach(path -> {
                final Matcher matcher = pattern.matcher(path.getFileName().toString());
                if (matcher.matches()) {
                    try {
                        final long snapshotId = Long.parseLong(matcher.group(1));
                        if (snapshotId != 0) {
                            result.computeIfAbsent(snapshotId, ignored -> new HashSet<>())
                                    .add(matcher.group(2) + matcher.group(3));
                        }
                    } catch (NumberFormatException ignored) {
                    }
                }
            });
        } catch (IOException ex) {
            throw new UncheckedIOException("Could not list snapshot directory " + folder, ex);
        }
        return result;
    }

    private Map<Long, Map<String, MainLogRecord>> parseMainLog(Path mainLog) {
        final Pattern pattern = Pattern.compile(
                "snapshotId=(-?\\d+)\\s+type=(RE|ME)\\s+instance=(\\d+)(?:\\s+journalSeq=(-?\\d+))?");
        final Map<Long, Map<String, MainLogRecord>> result = new HashMap<>();
        final boolean trailingIncomplete = !endsWithNewline(mainLog);
        try (final BufferedReader reader = Files.newBufferedReader(mainLog, java.nio.charset.StandardCharsets.UTF_8)) {
            String line;
            String previous = null;
            int lineNumber = 0;
            while ((line = reader.readLine()) != null) {
                lineNumber++;
                if (previous != null) {
                    parseMainLogLine(previous, lineNumber - 1, false, mainLog, pattern, result);
                }
                previous = line;
            }
            if (previous != null) {
                parseMainLogLine(previous, lineNumber, trailingIncomplete, mainLog, pattern, result);
            }
        } catch (IOException ex) {
            throw new UncheckedIOException("Could not read main log " + mainLog, ex);
        }
        return result;
    }

    private void parseMainLogLine(String rawLine, int lineNumber, boolean tolerateMalformed, Path mainLog,
                                  Pattern pattern, Map<Long, Map<String, MainLogRecord>> result) {
        final String line = rawLine.strip();
        if (line.isEmpty()) {
            return;
        }
        final Matcher matcher = pattern.matcher(line);
        if (!matcher.find() || !line.substring(matcher.end()).isBlank()) {
            if (tolerateMalformed) {
                log.warn("Ignoring damaged last line of main log {}: {}", mainLog, line);
                return;
            }
            throw new IllegalStateException("Malformed main log entry in " + mainLog + " at line " + lineNumber);
        }
        try {
            final long snapshotId = Long.parseLong(matcher.group(1));
            final String type = matcher.group(2);
            final int instanceId = Integer.parseInt(matcher.group(3));
            final Long journalSeq = matcher.group(4) == null ? null : Long.parseLong(matcher.group(4));
            result.computeIfAbsent(snapshotId, ignored -> new HashMap<>())
                    .put(type + instanceId, new MainLogRecord(snapshotId, type, instanceId, journalSeq));
        } catch (NumberFormatException ex) {
            if (tolerateMalformed) {
                log.warn("Ignoring damaged last line of main log {}: {}", mainLog, line);
                return;
            }
            throw new IllegalStateException("Malformed main log entry in " + mainLog + " at line " + lineNumber, ex);
        }
    }

    private static boolean endsWithNewline(Path path) {
        try (final RandomAccessFile raf = new RandomAccessFile(path.toFile(), "r")) {
            final long length = raf.length();
            if (length == 0) {
                return true;
            }
            raf.seek(length - 1);
            return raf.read() == '\n';
        } catch (IOException ex) {
            throw new UncheckedIOException("Could not read main log " + path, ex);
        }
    }

    @Override
    public boolean checkSnapshotExists(long snapshotId, SerializedModuleType type, int instanceId) {
        final Path path = resolveSnapshotPath(snapshotId, type, instanceId);
        final boolean exists = Files.exists(path);
        log.info("Checking snapshot file {} exists:{}", path, exists);
        return exists;
    }

    private void flushBufferSync(final boolean forceStartNextFile, final long timestampNs) throws IOException {

//        log.debug("Flushing buffer position={}", buffer.position());

//        batchSizes.add(journalWriteBuffer.position());
//        if (batchSizes.size() == 1000) {
//            log.debug("Journal average batchSize = {} bytes", batchSizes.stream().mapToInt(c -> c).average());
//            batchSizes = new ArrayList<>();
//        }

        final ByteBuffer batch;
        if (journalWriteBuffer.position() < journalBatchCompressThreshold) {
            // uncompressed write for single messages or small batches
            batch = journalWriteBuffer;
        } else {
            // compressed write for bigger batches
            final int originalLength = journalWriteBuffer.position();
            journalWriteBuffer.flip();
            batch = lz4WriteBuffer.clear();
            batch.put(OrderCommandType.RESERVED_COMPRESSED.getCode());
            batch.putInt(0); // reserve space for the compressed length
            batch.putInt(originalLength);
            lz4CompressorJournal.compress(journalWriteBuffer, batch);
            batch.putInt(1, batch.position() - 9); // exclude the opcode and both lengths
        }

        batch.flip();
        try {
            while (batch.hasRemaining()) {
                if (channel.write(batch) == 0) {
                    throw new IOException("Journal write made no progress with " + batch.remaining() + " bytes remaining");
                }
            }
        } catch (IOException ex) {
            journalWriteFailure = ex;
            throw ex;
        }
        writtenBytes += batch.position();
        journalWriteBuffer.clear();

        if (forceStartNextFile || writtenBytes >= journalFileMaxSize) {

//            log.info("RAW {}", LatencyTools.createLatencyReportFast(hdrRecorderRaw.getIntervalHistogram()));
//            log.info("LZ4-compression {}", LatencyTools.createLatencyReportFast(hdrRecorderLz4.getIntervalHistogram()));

            // todo start preparing new file asynchronously, but ONLY ONCE
            startNewFile(timestampNs);
            writtenBytes = 0;
        }
    }

    private void startNewFile(final long timestampNs) throws IOException {
        filesCounter++;
        if (channel != null) {
            channel.close();
            raf.close();
        }
        final Path fileName = resolveJournalPath(filesCounter, baseSnapshotId);
//        log.debug("Starting new journal file: {}", fileName);

        if (Files.exists(fileName)) {
            throw new IllegalStateException("File already exists: " + fileName);
        }

        raf = new RandomAccessFile(fileName.toString(), "rwd");
        channel = raf.getChannel();

        registerNextJournal(baseSnapshotId, timestampNs); // TODO fix time
    }

    /**
     * call only from journal thread
     *
     * @param seq
     * @param timestampNs
     */
    private void registerNextJournal(long seq, long timestampNs) {

        lastJournalDescriptor = new JournalDescriptor(timestampNs, seq, lastSnapshotDescriptor, lastJournalDescriptor);
    }


    /**
     * call only from journal thread
     *
     * @param snapshotId
     * @param seq
     * @param timestampNs
     */
    private void registerNextSnapshot(long snapshotId,
                                      long seq,
                                      long timestampNs) {

        lastSnapshotDescriptor = lastSnapshotDescriptor.createNext(snapshotId, seq, timestampNs);
    }

    private Path resolveSnapshotPath(long snapshotId, SerializedModuleType type, int instanceId) {

        return folder.resolve(String.format("%s_snapshot_%d_%s%d.ecs", exchangeId, snapshotId, type.code, instanceId));
    }

    private Path resolveMainLogPath() {
        return folder.resolve(String.format("%s.eca", exchangeId));
    }

    private Path resolveJournalPath(int partitionId, long snapshotId) {
        return folder.resolve(String.format("%s_journal_%d_%04X.ecj", exchangeId, snapshotId, partitionId));
    }
}
