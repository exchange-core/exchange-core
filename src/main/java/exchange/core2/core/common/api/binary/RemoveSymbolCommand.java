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
package exchange.core2.core.common.api.binary;

import net.openhft.chronicle.bytes.BytesIn;
import net.openhft.chronicle.bytes.BytesOut;

/**
 * Removes a symbol: its order book and its specification.
 * <p>
 * Only a drained symbol can be removed. The command is rejected with
 * {@link exchange.core2.core.common.cmd.CommandResultCode#SYMBOL_MGMT_SYMBOL_NOT_REMOVABLE_HAS_ORDERS} while the
 * order book holds orders, and with
 * {@link exchange.core2.core.common.cmd.CommandResultCode#SYMBOL_MGMT_SYMBOL_NOT_REMOVABLE_HAS_POSITIONS} while a
 * user holds a margin position in the symbol. An unknown symbol gives
 * {@link exchange.core2.core.common.cmd.CommandResultCode#SYMBOL_MGMT_SYMBOL_NOT_FOUND}.
 * <p>
 * After the removal, commands for the symbol are rejected as for a symbol that never existed
 * ({@link exchange.core2.core.common.cmd.CommandResultCode#MATCHING_INVALID_ORDER_BOOK_ID}), and the symbol id can be
 * added again with {@link BatchAddSymbolsCommand}.
 */
public final class RemoveSymbolCommand implements BinaryDataCommand {

    private final int symbolId;

    public RemoveSymbolCommand(final int symbolId) {
        this.symbolId = symbolId;
    }

    public RemoveSymbolCommand(final BytesIn bytes) {
        this.symbolId = bytes.readInt();
    }

    @Override
    public void writeMarshallable(BytesOut bytes) {
        bytes.writeInt(symbolId);
    }

    @Override
    public int getBinaryCommandTypeCode() {
        return BinaryCommandType.REMOVE_SYMBOL.getCode();
    }

    public int getSymbolId() {
        return symbolId;
    }

    @Override
    public boolean equals(Object o) {
        return this == o || (o instanceof RemoveSymbolCommand other && symbolId == other.symbolId);
    }

    @Override
    public int hashCode() {
        return Integer.hashCode(symbolId);
    }

    @Override
    public String toString() {
        return "RemoveSymbolCommand{symbolId=" + symbolId + '}';
    }
}
