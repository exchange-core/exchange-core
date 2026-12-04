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

import exchange.core2.core.ExchangeApi;
import exchange.core2.core.ExchangeCore;
import exchange.core2.core.common.MatcherEventType;
import exchange.core2.core.common.cmd.OrderCommand;
import exchange.core2.core.common.cmd.OrderCommandType;

import java.util.concurrent.TimeUnit;

/**
 * Lifecycle and command-ingress contract for an {@link ExchangeCore} pipeline backend.
 */
public interface IExchangePipeline extends ICommandPublisher {

    /**
     * Attaches the {@link ExchangeApi} instance used to deliver results and fail pending promises on runtime failure.
     * Must be invoked before {@link #start()}.
     *
     * @param api exchange API instance
     */
    void attachApi(ExchangeApi api);

    /**
     * Starts all pipeline worker threads.
     */
    void start();

    /**
     * Gracefully stops accepting new commands, drains all published commands, and shuts down all pipeline workers.
     *
     * @param timeout  maximum time to wait, or {@code -1} for an effectively unbounded wait
     * @param timeUnit unit of {@code timeout}
     * @throws IllegalStateException if the pipeline fails to stop gracefully within the timeout
     */
    void shutdown(long timeout, TimeUnit timeUnit);

    /**
     * Drops report events and order book snapshots once results consumers and promises have seen them.
     * R2 runs in parallel but does not depend on either: it skips binary events and takes the best order book
     * prices from the price fields the matching engine fills.
     *
     * @param cmd command whose large response references can be released
     */
    static void releaseLargeResponse(final OrderCommand cmd) {
        if (cmd.command == OrderCommandType.ORDER_BOOK_REQUEST) {
            cmd.marketData = null;
        } else if (!ExchangeCore.EVENTS_POOLING
                && cmd.matcherEvent != null
                && cmd.matcherEvent.eventType == MatcherEventType.BINARY_EVENT) {
            cmd.matcherEvent = null;
        }
    }
}
