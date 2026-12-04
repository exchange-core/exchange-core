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
import org.junit.jupiter.api.Test;

import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class CommandGrouperTest {

    @Test
    void switchesGroupByCountLimit() {
        final AtomicLong clock = new AtomicLong(1_000_000L);
        final CommandGrouper grouper = grouper(3, 100_000L, clock);

        final long[] groups = new long[7];
        for (int i = 0; i < groups.length; i++) {
            final OrderCommand cmd = cmd(OrderCommandType.PLACE_ORDER);
            grouper.group(cmd);
            groups[i] = cmd.eventsGroup;
        }

        assertEquals(0L, groups[0]);
        assertEquals(0L, groups[1]);
        assertEquals(0L, groups[2]);
        assertEquals(1L, groups[3]);
        assertEquals(1L, groups[4]);
        assertEquals(1L, groups[5]);
        assertEquals(2L, groups[6]);
    }

    @Test
    void closesGroupByTimeFromItsFirstCommand() {
        final AtomicLong clock = new AtomicLong(1_000L);
        final CommandGrouper grouper = grouper(100, 10_000L, clock);

        assertEquals(0L, nextGroup(grouper));

        // a command in between does not move the deadline
        clock.set(6_000L);
        assertEquals(0L, nextGroup(grouper));

        // at the exact deadline: still the same group
        clock.set(11_000L);
        assertEquals(0L, nextGroup(grouper));

        clock.set(11_001L);
        assertEquals(1L, nextGroup(grouper));

        // the next deadline counts from this command
        clock.set(21_001L);
        assertEquals(1L, nextGroup(grouper));
        clock.set(21_002L);
        assertEquals(2L, nextGroup(grouper));
    }

    @Test
    void keepsExpiredGroupOpenWhileMatchingIsBehind() {
        final AtomicLong clock = new AtomicLong(0L);
        final AtomicLong matched = new AtomicLong(0L);
        final CommandGrouper grouper = new CommandGrouper(100, 10_000L, clock::get, matched::get);

        final int published = 20;
        for (int i = 0; i < published; i++) {
            assertEquals(0L, nextGroup(grouper));
        }

        // expired, but matching is one command more behind than allowed
        matched.set(published - CommandGrouper.MAX_LAG_TO_CLOSE_BY_TIME - 1);
        clock.set(10_001L);
        assertEquals(0L, nextGroup(grouper));

        // it has caught up, the next look is a quarter of the interval later
        matched.set(published + 1);
        clock.set(12_501L);
        assertEquals(0L, nextGroup(grouper));
        clock.set(12_502L);
        assertEquals(1L, nextGroup(grouper));
    }

    @Test
    void closesExpiredGroupAtTheLargestAllowedLag() {
        final AtomicLong clock = new AtomicLong(0L);
        final AtomicLong matched = new AtomicLong(0L);
        final CommandGrouper grouper = new CommandGrouper(100, 10_000L, clock::get, matched::get);

        for (int i = 0; i < CommandGrouper.MAX_LAG_TO_CLOSE_BY_TIME; i++) {
            assertEquals(0L, nextGroup(grouper));
        }
        clock.set(10_001L);
        assertEquals(1L, nextGroup(grouper));
    }

    @Test
    void countLimitAndForcedBoundariesWorkWhileMatchingIsBehind() {
        final AtomicLong clock = new AtomicLong(0L);
        // far behind from the start
        final CommandGrouper grouper = new CommandGrouper(50, 10_000L, clock::get, () -> -100L);

        for (int i = 0; i < 100; i++) {
            assertEquals(i / 50, nextGroup(grouper), "command " + i);
            clock.addAndGet(20_000L);
        }

        final OrderCommand withdraw = cmd(OrderCommandType.BALANCE_ADJUSTMENT);
        withdraw.price = -100L;
        assertEquals(2L, nextGroup(grouper));
        grouper.group(withdraw);
        assertEquals(3L, withdraw.eventsGroup);
    }

    @Test
    void triggersL2RefreshEveryTenMilliseconds() {
        final AtomicLong clock = new AtomicLong(5_000L);
        final CommandGrouper grouper = grouper(100, 1_000_000L, clock);

        final OrderCommand c0 = cmd(OrderCommandType.PLACE_ORDER);
        grouper.group(c0);
        assertEquals(0, c0.serviceFlags);

        clock.addAndGet(CommandGrouper.L2_PUBLISH_INTERVAL_NS - 1);
        final OrderCommand c1 = cmd(OrderCommandType.PLACE_ORDER);
        grouper.group(c1);
        assertEquals(0, c1.serviceFlags);

        clock.addAndGet(1);
        final OrderCommand c2 = cmd(OrderCommandType.PLACE_ORDER);
        grouper.group(c2);
        assertEquals(1, c2.serviceFlags);

        final OrderCommand c3 = cmd(OrderCommandType.PLACE_ORDER);
        grouper.group(c3);
        assertEquals(0, c3.serviceFlags);

        clock.addAndGet(CommandGrouper.L2_PUBLISH_INTERVAL_NS);
        final OrderCommand c4 = cmd(OrderCommandType.PLACE_ORDER);
        grouper.group(c4);
        assertEquals(1, c4.serviceFlags);
    }

    @Test
    void forcesBoundariesForAccountingBinaryAndPersistCommands() {
        final AtomicLong clock = new AtomicLong(0L);
        final CommandGrouper grouper = grouper(100, 1_000_000L, clock);

        // Initial order and positive deposit stay in group 0
        final OrderCommand place = cmd(OrderCommandType.PLACE_ORDER);
        grouper.group(place);
        assertEquals(0L, place.eventsGroup);

        final OrderCommand deposit = cmd(OrderCommandType.BALANCE_ADJUSTMENT);
        deposit.price = 500L;
        grouper.group(deposit);
        assertEquals(0L, deposit.eventsGroup);

        // Withdrawal forces new group
        final OrderCommand withdraw = cmd(OrderCommandType.BALANCE_ADJUSTMENT);
        withdraw.price = -100L;
        grouper.group(withdraw);
        assertEquals(1L, withdraw.eventsGroup);

        // RESET forces new group
        final OrderCommand reset = cmd(OrderCommandType.RESET);
        grouper.group(reset);
        assertEquals(2L, reset.eventsGroup);

        // Binary command: non-last stays in group 2, last frame starts group 3, next command starts group 4
        final OrderCommand bin0 = cmd(OrderCommandType.BINARY_DATA_COMMAND);
        bin0.symbol = 0;
        grouper.group(bin0);
        assertEquals(2L, bin0.eventsGroup);

        final OrderCommand binLast = cmd(OrderCommandType.BINARY_DATA_COMMAND);
        binLast.symbol = -1;
        grouper.group(binLast);
        assertEquals(3L, binLast.eventsGroup);

        final OrderCommand afterBin = cmd(OrderCommandType.PLACE_ORDER);
        grouper.group(afterBin);
        assertEquals(4L, afterBin.eventsGroup);

        // Binary query: last frame starts group 5, next command stays in group 5
        final OrderCommand queryLast = cmd(OrderCommandType.BINARY_DATA_QUERY);
        queryLast.symbol = -1;
        grouper.group(queryLast);
        assertEquals(5L, queryLast.eventsGroup);

        final OrderCommand afterQuery = cmd(OrderCommandType.PLACE_ORDER);
        grouper.group(afterQuery);
        assertEquals(5L, afterQuery.eventsGroup);

        // PERSIST_STATE_MATCHING forces group 6 and stays together with PERSIST_STATE_RISK
        final OrderCommand persistMe = cmd(OrderCommandType.PERSIST_STATE_MATCHING);
        grouper.group(persistMe);
        assertEquals(6L, persistMe.eventsGroup);

        final OrderCommand persistRe = cmd(OrderCommandType.PERSIST_STATE_RISK);
        grouper.group(persistRe);
        assertEquals(6L, persistRe.eventsGroup);
    }

    @Test
    void persistMatchingAndRiskStayTogetherEvenWithLimitOne() {
        final AtomicLong clock = new AtomicLong(0L);
        final CommandGrouper grouper = grouper(1, 0L, clock);

        final OrderCommand persistMe = cmd(OrderCommandType.PERSIST_STATE_MATCHING);
        grouper.group(persistMe, 0L);

        final OrderCommand persistRe = cmd(OrderCommandType.PERSIST_STATE_RISK);
        grouper.group(persistRe, 0L);

        assertEquals(persistMe.eventsGroup, persistRe.eventsGroup);
    }

    @Test
    void groupingControlBypassesDuringReplayAndAdvancesGroupOnReenable() {
        final AtomicLong clock = new AtomicLong(0L);
        final CommandGrouper grouper = grouper(16, 10_000L, clock);

        // Disable grouping for replay
        final OrderCommand disable = cmd(OrderCommandType.GROUPING_CONTROL);
        disable.orderIdLo = 0L;
        grouper.group(disable);
        assertFalse(grouper.isGroupingEnabled());
        assertEquals(CommandResultCode.SUCCESS, disable.resultCode);

        // Replayed commands preserve their recorded eventsGroup and serviceFlags
        final OrderCommand replayed1 = cmd(OrderCommandType.PLACE_ORDER);
        replayed1.eventsGroup = 7L;
        replayed1.serviceFlags = OrderCommand.LEGACY_WITHDRAWAL_REPLAY | 1;
        grouper.group(replayed1);
        assertEquals(7L, replayed1.eventsGroup);
        assertEquals(OrderCommand.LEGACY_WITHDRAWAL_REPLAY | 1, replayed1.serviceFlags);

        final OrderCommand replayed2 = cmd(OrderCommandType.BALANCE_ADJUSTMENT);
        replayed2.eventsGroup = 42L;
        replayed2.price = -100L;
        replayed2.serviceFlags = OrderCommand.LEGACY_WITHDRAWAL_REPLAY;
        grouper.group(replayed2);
        assertEquals(42L, replayed2.eventsGroup);
        assertEquals(OrderCommand.LEGACY_WITHDRAWAL_REPLAY, replayed2.serviceFlags);

        // Re-enable grouping: must start a strictly newer group > 42
        final OrderCommand enable = cmd(OrderCommandType.GROUPING_CONTROL);
        enable.orderIdLo = 1L;
        grouper.group(enable);
        assertTrue(grouper.isGroupingEnabled());
        assertEquals(CommandResultCode.SUCCESS, enable.resultCode);
        assertTrue(enable.eventsGroup > 42L, "Expected group > 42, got " + enable.eventsGroup);
    }

    // matching always keeps up
    private static CommandGrouper grouper(final int msgsInGroupLimit, final long maxGroupDurationNs, final AtomicLong clock) {
        return new CommandGrouper(msgsInGroupLimit, maxGroupDurationNs, clock::get, () -> Long.MAX_VALUE / 2);
    }

    private static long nextGroup(final CommandGrouper grouper) {
        final OrderCommand cmd = cmd(OrderCommandType.PLACE_ORDER);
        grouper.group(cmd);
        return cmd.eventsGroup;
    }

    private static OrderCommand cmd(final OrderCommandType type) {
        final OrderCommand cmd = new OrderCommand();
        cmd.command = type;
        cmd.resultCode = CommandResultCode.NEW;
        return cmd;
    }
}
