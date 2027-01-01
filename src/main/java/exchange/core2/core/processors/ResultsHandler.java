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
package exchange.core2.core.processors;

import com.lmax.disruptor.EventHandler;
import exchange.core2.core.common.cmd.OrderCommand;
import exchange.core2.core.common.cmd.OrderCommandType;

import java.util.function.ObjLongConsumer;

public final class ResultsHandler implements EventHandler<OrderCommand> {

    private final ObjLongConsumer<OrderCommand> resultsConsumer;

    private final OrderCommand response = new OrderCommand();
    private boolean processingEnabled = true;

    // R2 still reads the command. Only the results thread uses this shallow copy during callbacks.
    public OrderCommand publicResponse(final OrderCommand cmd) {
        if (!cmd.hasRiskPrices()) {
            return cmd;
        }
        response.clearEvents();
        cmd.writeTo(response);
        response.resultCode = cmd.resultCode;
        response.matcherEvent = cmd.matcherEvent;
        response.marketData = cmd.marketData;
        response.marketDataDelta = cmd.marketDataDelta;
        return response;
    }

    @Override
    public void onEvent(OrderCommand cmd, long sequence, boolean endOfBatch) {

        if (cmd.command == OrderCommandType.GROUPING_CONTROL) {
            processingEnabled = cmd.orderIdLo == 1;
        }

        if (processingEnabled) {
            resultsConsumer.accept(cmd, sequence);
        }

    }

    public ResultsHandler(ObjLongConsumer<OrderCommand> resultsConsumer) {
        this.resultsConsumer = resultsConsumer;
    }
}
