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
package exchange.core2.core.pipeline;

import exchange.core2.core.common.cmd.CommandResultCode;
import exchange.core2.core.common.cmd.OrderCommand;
import exchange.core2.core.common.cmd.OrderCommandType;

import java.util.Objects;
import java.util.function.LongSupplier;

abstract class CommandGrouperFields extends LhsPad {
    final int msgsInGroupLimit;
    final long maxGroupDurationNs;
    final LongSupplier nanoTimeSupplier;
    final LongSupplier matchedCommandsSupplier;

    // written by the publisher on every command
    long groupedCommands = 0L;
    long groupCounter = 0L;
    long msgsInGroup = 0L;
    long groupDeadlineNs = 0L;
    long l2dataLastNs;
    boolean triggerL2DataRequest = false;
    boolean groupingEnabled = true;
    boolean groupAfterBinaryCommand = false;

    CommandGrouperFields(final int msgsInGroupLimit,
                         final long maxGroupDurationNs,
                         final LongSupplier nanoTimeSupplier,
                         final LongSupplier matchedCommandsSupplier) {
        if (msgsInGroupLimit <= 0) {
            throw new IllegalArgumentException("msgsInGroupLimit must be positive: " + msgsInGroupLimit);
        }
        if (maxGroupDurationNs < 0) {
            throw new IllegalArgumentException("maxGroupDurationNs must be non-negative: " + maxGroupDurationNs);
        }
        this.msgsInGroupLimit = msgsInGroupLimit;
        this.maxGroupDurationNs = maxGroupDurationNs;
        this.nanoTimeSupplier = Objects.requireNonNull(nanoTimeSupplier, "nanoTimeSupplier");
        this.matchedCommandsSupplier = Objects.requireNonNull(matchedCommandsSupplier, "matchedCommandsSupplier");
        this.l2dataLastNs = nanoTimeSupplier.getAsLong() + CommandGrouper.L2_PUBLISH_INTERVAL_NS;
    }
}

/**
 * Single-threaded command grouper executed inline on the publisher ingress path for the Revelator pipeline.
 * <p>
 * Keeps the forced group boundaries of {@link exchange.core2.core.processors.GroupingProcessor}, its 10 ms L2 refresh
 * flag and {@code GROUPING_CONTROL} replay bypass without requiring a dedicated grouping thread hop.
 * <p>
 * The time limit works differently. R1 of a group waits until ME and R2 have finished the previous one:
 * <ul>
 *   <li>short groups keep that wait short, R2 of 256 commands in one go holds R1 for about 10 us;</li>
 *   <li>but every boundary is a gap in the pipeline, and at full load short groups cost 10-20% of throughput.</li>
 * </ul>
 * So a group is closed {@code maxGroupDurationNs} after its first command if the matching engines keep up
 * (at most {@link #MAX_LAG_TO_CLOSE_BY_TIME} commands behind), and grows up to {@code msgsInGroupLimit} if they do not.
 * The group id is part of the command, so a replay has the same groups.
 */
public final class CommandGrouper extends CommandGrouperFields {

    long p17, p18, p19, p20, p21, p22, p23, p24, p25, p26, p27, p28, p29, p30, p31, p32;

    public static final long L2_PUBLISH_INTERVAL_NS = 10_000_000L;

    /**
     * Commands published but not yet processed by every matching engine. With more of them an expired group stays open.
     */
    public static final long MAX_LAG_TO_CLOSE_BY_TIME = 16L;

    /**
     * @param msgsInGroupLimit        maximum number of commands in a group
     * @param maxGroupDurationNs      time from the first command of a group after which it is closed
     * @param nanoTimeSupplier        monotonic clock
     * @param matchedCommandsSupplier number of commands processed by every matching engine, may be behind. Called only
     *                                when the time of a group is over.
     */
    public CommandGrouper(final int msgsInGroupLimit,
                          final long maxGroupDurationNs,
                          final LongSupplier nanoTimeSupplier,
                          final LongSupplier matchedCommandsSupplier) {
        super(msgsInGroupLimit, maxGroupDurationNs, nanoTimeSupplier, matchedCommandsSupplier);
    }

    public long nowNs() {
        return nanoTimeSupplier.getAsLong();
    }

    /**
     * Assigns {@code eventsGroup} and {@code serviceFlags} on {@code cmd} using the configured clock.
     *
     * @param cmd command to group
     */
    public void group(final OrderCommand cmd) {
        group(cmd, nanoTimeSupplier.getAsLong());
    }

    /**
     * Assigns {@code eventsGroup} and {@code serviceFlags} on {@code cmd} using an explicit monotonic timestamp.
     * Must be called exactly once for every published command, in the order of publication.
     *
     * @param cmd   command to group
     * @param nowNs monotonic timestamp in nanoseconds
     */
    public void group(final OrderCommand cmd, final long nowNs) {
        final OrderCommandType command = cmd.command;
        final long commandsBefore = groupedCommands++;

        if (command == OrderCommandType.GROUPING_CONTROL) {
            groupingEnabled = cmd.orderIdLo == 1;
            cmd.resultCode = CommandResultCode.SUCCESS;
        }

        if (!groupingEnabled) {
            // Preserve replayed eventsGroup and serviceFlags verbatim, while advancing groupCounter
            // so re-enabling grouping always starts a strictly newer group id.
            if (cmd.eventsGroup > groupCounter) {
                groupCounter = cmd.eventsGroup;
            }
            return;
        }

        if (msgsInGroup > 0
                && command != OrderCommandType.PERSIST_STATE_RISK
                && nowNs - groupDeadlineNs > 0L) {
            if (commandsBefore - matchedCommandsSupplier.getAsLong() <= MAX_LAG_TO_CLOSE_BY_TIME) {
                groupCounter++;
                msgsInGroup = 0;
            } else {
                // look again later, not on every command: the progress is in a cache line the matching engine writes
                groupDeadlineNs = nowNs + (maxGroupDurationNs >> 2);
            }
        }

        if (nowNs - l2dataLastNs >= 0L) {
            l2dataLastNs = nowNs + L2_PUBLISH_INTERVAL_NS;
            triggerL2DataRequest = true;
        }

        // Commands that must trigger R2 before running R1 so accounting/snapshot state is fully settled.
        if (command == OrderCommandType.RESET
                || command == OrderCommandType.PERSIST_STATE_MATCHING
                || command == OrderCommandType.GROUPING_CONTROL
                || (command == OrderCommandType.BALANCE_ADJUSTMENT && cmd.price < 0)) {
            groupCounter++;
            msgsInGroup = 0;
        }

        // The command after a completed binary command starts a new group too: R2 of the binary command
        // (e.g. removing a symbol specification) completes before the next command passes R1.
        if (groupAfterBinaryCommand) {
            groupAfterBinaryCommand = false;
            groupCounter++;
            msgsInGroup = 0;
        }

        // Last frame of a binary command or report query triggers R2.
        if ((command == OrderCommandType.BINARY_DATA_COMMAND || command == OrderCommandType.BINARY_DATA_QUERY)
                && cmd.symbol == -1) {
            groupCounter++;
            msgsInGroup = 0;
            groupAfterBinaryCommand = command == OrderCommandType.BINARY_DATA_COMMAND;
        }

        if (msgsInGroup == 0) {
            groupDeadlineNs = nowNs + maxGroupDurationNs;
        }

        cmd.eventsGroup = groupCounter;

        if (triggerL2DataRequest) {
            triggerL2DataRequest = false;
            cmd.serviceFlags = 1;
        } else {
            cmd.serviceFlags = 0;
        }

        msgsInGroup++;

        // Switch group after each N messages, keeping PERSIST_STATE_MATCHING and PERSIST_STATE_RISK together.
        if (msgsInGroup >= msgsInGroupLimit
                && command != OrderCommandType.PERSIST_STATE_MATCHING
                && command != OrderCommandType.PERSIST_STATE_RISK) {
            groupCounter++;
            msgsInGroup = 0;
        }
    }

    public boolean isGroupingEnabled() {
        return groupingEnabled;
    }

    public long getGroupCounter() {
        return groupCounter;
    }
}
