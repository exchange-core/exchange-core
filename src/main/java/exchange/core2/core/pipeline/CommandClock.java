/*
 * Copyright 2026 Maksim Zheravin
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
package exchange.core2.core.pipeline;

import exchange.core2.core.common.cmd.OrderCommand;

import java.time.Instant;
import java.util.Objects;
import java.util.function.LongSupplier;

abstract class CommandClockFields extends LhsPad {
    final LongSupplier epochNanoClock;
    // the clock is System.nanoTime() plus this offset (an OffsetEpochNanoClock), so a caller's nanoTime() reading serves
    final boolean nanoTimeBased;
    final long nanoTimeOffsetNs;

    // written by the ordering thread on every command
    long lastTimestampNs = 0L;

    CommandClockFields(final LongSupplier epochNanoClock) {
        this.epochNanoClock = Objects.requireNonNull(epochNanoClock, "epochNanoClock");
        if (epochNanoClock instanceof CommandClock.OffsetEpochNanoClock offsetClock) {
            this.nanoTimeBased = true;
            this.nanoTimeOffsetNs = offsetClock.offsetNs;
        } else {
            this.nanoTimeBased = false;
            this.nanoTimeOffsetNs = 0L;
        }
    }
}

/**
 * Exchange time of commands: {@code OrderCommand.timestamp} in nanoseconds since the Unix epoch (UTC).
 * <p>
 * It is assigned where commands are already ordered and not yet journaled: the grouping stage of the Disruptor
 * pipeline or the publisher of the Revelator pipeline. Matching and risk engines read it from the command and never
 * read a clock, so a journal replay sees the same time. In publication order it never decreases, also when the clock
 * steps back. Equal values are allowed.
 * <p>
 * The time a caller puts into a command is ignored, except while grouping is disabled (journal replay): a replayed
 * command keeps its journaled time, and later commands get no earlier time than that.
 * <p>
 * Single-threaded: used only by the thread that orders the commands. Padded like {@link CommandGrouper}, as that
 * thread writes it on every command.
 */
public final class CommandClock extends CommandClockFields {

    long p17, p18, p19, p20, p21, p22, p23, p24, p25, p26, p27, p28, p29, p30, p31, p32;

    /**
     * @param epochNanoClock nanoseconds since the Unix epoch; may step back
     */
    public CommandClock(final LongSupplier epochNanoClock) {
        super(epochNanoClock);
    }

    /**
     * Reads the clock. One reading can serve a batch of commands ordered together.
     *
     * @return clock value, nanoseconds since the Unix epoch
     */
    public long read() {
        return epochNanoClock.getAsLong();
    }

    /**
     * Reads the clock where the caller has just read {@link System#nanoTime()}. For an {@link #offsetEpochNanoClock()}
     * (the default) it adds the offset to that reading and reads nothing: a {@code nanoTime()} call costs about 18 ns,
     * which is a fifth of the publisher's time per command. Other clocks are read as by {@link #read()}.
     *
     * @param nanoTimeNs a value of {@link System#nanoTime()} taken before this command
     * @return clock value, nanoseconds since the Unix epoch
     */
    public long read(final long nanoTimeNs) {
        return nanoTimeBased ? nanoTimeNs + nanoTimeOffsetNs : epochNanoClock.getAsLong();
    }

    /**
     * Assigns the exchange time to {@code cmd}. Call it for every command, in publication order.
     *
     * @param cmd             command to stamp
     * @param clockNs         a value of {@link #read()} taken before this command
     * @param groupingEnabled false while a journal is replayed: the command keeps its own time
     */
    public void stamp(final OrderCommand cmd, final long clockNs, final boolean groupingEnabled) {
        if (groupingEnabled) {
            if (clockNs > lastTimestampNs) {
                lastTimestampNs = clockNs;
            }
            cmd.timestamp = lastTimestampNs;
        } else if (cmd.timestamp > lastTimestampNs) {
            lastTimestampNs = cmd.timestamp;
        }
    }

    /**
     * @return the latest time assigned or replayed
     */
    public long lastTimestampNs() {
        return lastTimestampNs;
    }

    /**
     * A clock of nanoseconds since the Unix epoch: {@link System#nanoTime()} plus an offset to the wall clock taken once.
     * It costs one {@code nanoTime()} call. It follows the frequency corrections of NTP, as the monotonic clock of Linux
     * does, but not steps of the wall clock made after it was created.
     *
     * @return new clock
     */
    public static LongSupplier offsetEpochNanoClock() {
        long bestWindowNs = Long.MAX_VALUE;
        long offsetNs = 0L;
        for (int i = 0; i < 16; i++) {
            final long before = System.nanoTime();
            final Instant now = Instant.now();
            final long after = System.nanoTime();
            final long windowNs = after - before;
            if (windowNs < bestWindowNs) {
                bestWindowNs = windowNs;
                final long epochNs = Math.addExact(Math.multiplyExact(now.getEpochSecond(), 1_000_000_000L), now.getNano());
                offsetNs = epochNs - (before + (windowNs >> 1));
            }
        }
        return new OffsetEpochNanoClock(offsetNs);
    }

    /**
     * {@link System#nanoTime()} plus a fixed offset; {@link #read(long)} recognizes it.
     */
    static final class OffsetEpochNanoClock implements LongSupplier {
        final long offsetNs;

        OffsetEpochNanoClock(final long offsetNs) {
            this.offsetNs = offsetNs;
        }

        @Override
        public long getAsLong() {
            return System.nanoTime() + offsetNs;
        }
    }
}
