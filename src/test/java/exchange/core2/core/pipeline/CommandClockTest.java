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
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class CommandClockTest {

    private static final long T = 1_780_000_000_000_000_000L;

    @Test
    void liveCommandGetsClockTimeAndCallerTimeIsIgnored() {
        final CommandClock clock = new CommandClock(() -> T);

        final OrderCommand cmd = commandWithTime(12345L);
        clock.stamp(cmd, clock.read(), true);

        assertEquals(T, cmd.timestamp);
        assertEquals(T, clock.lastTimestampNs());
    }

    @Test
    void timeNeverDecreasesWhenClockStepsBack() {
        final AtomicLong wallClock = new AtomicLong(T + 500);
        final CommandClock clock = new CommandClock(wallClock::get);

        assertEquals(T + 500, stampLive(clock));
        wallClock.set(T + 100);
        assertEquals(T + 500, stampLive(clock));
        assertEquals(T + 500, stampLive(clock));
        wallClock.set(T + 900);
        assertEquals(T + 900, stampLive(clock));
    }

    @Test
    void oneClockReadingServesABatch() {
        final AtomicLong wallClock = new AtomicLong(T);
        final CommandClock clock = new CommandClock(wallClock::get);

        final long clockNs = clock.read();
        wallClock.set(T + 1_000);
        final OrderCommand first = commandWithTime(0L);
        final OrderCommand second = commandWithTime(0L);
        clock.stamp(first, clockNs, true);
        clock.stamp(second, clockNs, true);

        assertEquals(T, first.timestamp);
        assertEquals(T, second.timestamp);
    }

    @Test
    void replayedCommandKeepsJournaledTimeAndLaterCommandsDoNotGoBelowIt() {
        final CommandClock clock = new CommandClock(() -> T);

        final OrderCommand replayed = commandWithTime(T + 7_000);
        clock.stamp(replayed, clock.read(), false);
        assertEquals(T + 7_000, replayed.timestamp);

        // the clock of the restarted exchange is behind the journal
        assertEquals(T + 7_000, stampLive(clock));
    }

    @Test
    void replayedEarlierTimeIsKeptButDoesNotLowerTheFloor() {
        final CommandClock clock = new CommandClock(() -> T);

        clock.stamp(commandWithTime(T + 7_000), 0L, false);
        final OrderCommand older = commandWithTime(T + 3_000);
        clock.stamp(older, 0L, false);

        assertEquals(T + 3_000, older.timestamp);
        assertEquals(T + 7_000, clock.lastTimestampNs());
    }

    @Test
    void replayedZeroTimeIsKept() {
        final CommandClock clock = new CommandClock(() -> T);

        final OrderCommand control = commandWithTime(0L);
        clock.stamp(control, clock.read(), false);

        assertEquals(0L, control.timestamp);
        assertEquals(0L, clock.lastTimestampNs());
        assertEquals(T, stampLive(clock));
    }

    @Test
    void offsetEpochNanoClockIsCloseToWallClockAndMonotonic() {
        final var clock = CommandClock.offsetEpochNanoClock();

        final Instant wall = Instant.now();
        final long wallNs = wall.getEpochSecond() * 1_000_000_000L + wall.getNano();
        final long first = clock.getAsLong();
        final long second = clock.getAsLong();

        assertTrue(Math.abs(first - wallNs) < 1_000_000_000L, () -> "offset clock " + first + " vs wall clock " + wallNs);
        assertTrue(second >= first);
    }

    @Test
    void offsetClockReadAtNanoTimeAddsTheOffsetWithoutReadingAgain() {
        final var offsetClock = CommandClock.offsetEpochNanoClock();
        final CommandClock clock = new CommandClock(offsetClock);

        final long before = System.nanoTime();
        final long direct = offsetClock.getAsLong();
        final long after = System.nanoTime();
        final long offsetNs = clock.read(before) - before;

        // the same offset for any reading, also one from long ago: read(long) does not look at the clock
        assertEquals(offsetNs, clock.read(12_345L) - 12_345L);
        assertTrue(direct - offsetNs >= before && direct - offsetNs <= after,
                () -> "offset " + offsetNs + " does not match the clock: " + direct + " for nanoTime " + before + ".." + after);
    }

    @Test
    void otherClockIsReadAsBeforeWhenGivenNanoTime() {
        final AtomicLong wallClock = new AtomicLong(T);
        final CommandClock clock = new CommandClock(wallClock::get);

        assertEquals(T, clock.read(42L));
        wallClock.set(T + 900);
        assertEquals(T + 900, clock.read(42L));
    }

    private static long stampLive(final CommandClock clock) {
        final OrderCommand cmd = commandWithTime(0L);
        clock.stamp(cmd, clock.read(), true);
        return cmd.timestamp;
    }

    private static OrderCommand commandWithTime(final long timestamp) {
        final OrderCommand cmd = new OrderCommand();
        cmd.timestamp = timestamp;
        return cmd;
    }
}
