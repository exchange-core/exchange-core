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
package exchange.core2.core.common.api.reports;

import exchange.core2.core.common.PositionDirection;
import exchange.core2.core.common.UserStatus;
import org.eclipse.collections.impl.map.mutable.primitive.IntLongHashMap;
import org.eclipse.collections.impl.map.mutable.primitive.IntObjectHashMap;
import org.junit.jupiter.api.Test;

import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotSame;

class SingleUserReportResultTest {

    private static final UUID UID = new UUID(1L, 2L);

    private static SingleUserReportResult.Position position(long pendingBuySize) {
        return new SingleUserReportResult.Position(
                840, PositionDirection.LONG, 10L, 1_600L, 25L, 0L, pendingBuySize);
    }

    private static SingleUserReportResult report(SingleUserReportResult.Position position) {
        final IntLongHashMap accounts = new IntLongHashMap();
        accounts.put(840, 100_000L);
        final IntObjectHashMap<SingleUserReportResult.Position> positions = new IntObjectHashMap<>();
        positions.put(1, position);
        return SingleUserReportResult.createFromRiskEngineFound(UID, UserStatus.ACTIVE, accounts, positions);
    }

    @Test
    void equalPositionValuesMakeEqualReports() {
        final SingleUserReportResult first = report(position(1L));
        final SingleUserReportResult second = report(position(1L));

        assertNotSame(first.getPositions().get(1), second.getPositions().get(1));
        assertEquals(first, second);
        assertEquals(first.hashCode(), second.hashCode());
    }

    @Test
    void aChangedPositionFieldBreaksReportEquality() {
        assertNotEquals(report(position(1L)), report(position(2L)));
    }
}
