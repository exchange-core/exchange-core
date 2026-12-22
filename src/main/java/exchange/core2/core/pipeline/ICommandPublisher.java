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

import exchange.core2.core.common.cmd.OrderCommand;
import org.agrona.collections.LongLongConsumer;

import java.util.function.BiConsumer;
import java.util.function.ObjLongConsumer;

/**
 * Command ingress abstraction decoupling {@link exchange.core2.core.ExchangeApi} from the underlying ring transport.
 * <p>
 * Implementations assign contiguous 0-based logical command sequences ({@code 0, 1, 2, ...}).
 */
public interface ICommandPublisher {

    /**
     * Logical ring capacity in number of commands (power of two).
     *
     * @return ring capacity in commands
     */
    int getBufferSize();

    /**
     * Publishes a single command translated by {@code translator} and returns its assigned logical sequence.
     * Any promise or synchronization callback invoked inside {@code translator} runs strictly before the command
     * becomes visible to downstream stages.
     *
     * @param translator populates the command for the assigned logical sequence
     * @return assigned 0-based logical sequence
     */
    long publish(ObjLongConsumer<OrderCommand> translator);

    /**
     * Publishes a single command translated by a stateless {@code translator} and {@code arg}, avoiding capturing
     * lambda allocations on the hot path. Translation is synchronous. The caller may reuse {@code arg}
     * immediately after this method returns.
     *
     * @param translator populates the command from {@code arg}
     * @param arg        command payload passed to {@code translator}
     * @param <T>        type of {@code arg}
     * @return assigned 0-based logical sequence
     */
    default <T> long publish(final BiConsumer<OrderCommand, T> translator, final T arg) {
        return publish((cmd, seq) -> translator.accept(cmd, arg));
    }

    /**
     * Publishes {@code count} contiguous commands as a batch.
     * When {@code beforePublish} is non-null, it is invoked synchronously with {@code (lowSeq, highSeq)} strictly
     * before any command in the batch becomes visible to downstream stages.
     *
     * @param count         number of contiguous commands to publish (must be positive)
     * @param translator    populates each command {@code (cmd, seq, indexInBatch)}
     * @param beforePublish optional callback receiving {@code (lowSeq, highSeq)} before publication
     */
    void publishBatch(int count, BatchTranslator translator, LongLongConsumer beforePublish);

    /**
     * Publishes {@code count} encoded orders (place, move, cancel or reduce) as a batch with contiguous sequences.
     * Each order takes {@link OrderCommandFrame#PAYLOAD_LONGS} longs in the format of {@link OrderCommandFrame}; the
     * pipeline assigns time, events group and service flags, the service flags bits of a frame are ignored.
     * Nothing is published if an argument is invalid. The caller may reuse {@code frames} after this method returns.
     * <p>
     * The default implementation decodes the frames into commands of {@link #publishBatch}.
     *
     * @param frames encoded orders
     * @param offset index of the first long of the first order
     * @param count  number of orders, from 1 to {@link #getBufferSize()}
     * @throws IllegalArgumentException  if {@code count} is outside {@code 1..getBufferSize()} or a frame is not an
     *                                   order
     * @throws IndexOutOfBoundsException if the orders do not fit into {@code frames}
     */
    default void publishEncodedOrders(final long[] frames, final int offset, final int count) {
        OrderCommandFrame.checkEncodedOrders(frames, offset, count, getBufferSize());
        publishBatch(count, (cmd, seq, i) -> OrderCommandFrame.decode(frames, offset + i * OrderCommandFrame.PAYLOAD_LONGS, cmd), null);
    }

    @FunctionalInterface
    interface BatchTranslator {
        void translate(OrderCommand cmd, long seq, int index);
    }
}
