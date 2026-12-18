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

import com.lmax.disruptor.RingBuffer;
import exchange.core2.core.common.cmd.OrderCommand;
import exchange.core2.core.common.cmd.OrderCommandType;
import exchange.core2.core.common.config.PublisherThreads;
import org.agrona.collections.LongLongConsumer;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.function.BiConsumer;
import java.util.function.ObjLongConsumer;

/**
 * {@link ICommandPublisher} backed by a Disruptor {@link RingBuffer}.
 * <p>
 * When {@code singleProducer} is {@code true}, all publication calls are serialized through a single-producer
 * admission lock so multiple gateway threads can safely publish into a {@code ProducerType.SINGLE} ring;
 * with {@link PublisherThreads#ONE} the caller guarantees one thread at a time and there is no lock.
 */
public final class DisruptorCommandPublisher implements ICommandPublisher {

    private final RingBuffer<OrderCommand> ringBuffer;
    private final PublishLock publishLock;
    private volatile boolean acceptingCommands = true;
    // Set only under the single-producer lock. Multi-producer rings never defer commands.
    private long outerHighSeq;
    private List<OrderCommand> deferred;

    public DisruptorCommandPublisher(final RingBuffer<OrderCommand> ringBuffer, final boolean singleProducer) {
        this(ringBuffer, singleProducer, PublisherThreads.MANY);
    }

    /**
     * @param publisherThreads {@link PublisherThreads#ONE}: no admission lock for a single-producer ring
     */
    public DisruptorCommandPublisher(final RingBuffer<OrderCommand> ringBuffer,
                                     final boolean singleProducer,
                                     final PublisherThreads publisherThreads) {
        this.ringBuffer = Objects.requireNonNull(ringBuffer, "ringBuffer");
        this.publishLock = singleProducer ? new PublishLock(publisherThreads == PublisherThreads.ONE) : null;
    }

    @Override
    public int getBufferSize() {
        return ringBuffer.getBufferSize();
    }

    @Override
    public long publish(final ObjLongConsumer<OrderCommand> translator) {
        return publishSingle(translator, null, null);
    }

    @Override
    public <T> long publish(final BiConsumer<OrderCommand, T> translator, final T arg) {
        return publishSingle(null, translator, arg);
    }

    private <T> long publishSingle(final ObjLongConsumer<OrderCommand> sequenced,
                                   final BiConsumer<OrderCommand, T> translator, final T arg) {
        if (publishLock != null) {
            publishLock.lock();
        }
        try {
            ensureAccepting();
            return publishUnlocked(sequenced, translator, arg);
        } finally {
            if (publishLock != null) {
                publishLock.unlock();
            }
        }
    }

    private void ensureAccepting() {
        if (!acceptingCommands) {
            throw new IllegalStateException("Exchange pipeline is not accepting commands");
        }
    }

    private <T> long publishUnlocked(final ObjLongConsumer<OrderCommand> sequenced,
                                     final BiConsumer<OrderCommand, T> translator, final T arg) {
        final long seq = claim(1);
        final OrderCommand cmd = commandAt(seq);
        try {
            if (sequenced != null) {
                sequenced.accept(cmd, seq);
            } else {
                translator.accept(cmd, arg);
            }
        } catch (final Throwable failure) {
            // A claimed slot cannot be rolled back. Never execute a partial command or a stale one on wraparound.
            cmd.resetForReuse();
            cmd.command = OrderCommandType.NOP;
            throw failure;
        } finally {
            publishRange(seq, seq);
        }
        return seq;
    }

    @Override
    public void publishBatch(final int count,
                             final BatchTranslator translator,
                             final LongLongConsumer beforePublish) {
        if (count <= 0 || count > getBufferSize()) {
            throw new IllegalArgumentException("Invalid batch size: " + count);
        }
        if (publishLock != null) {
            publishLock.lock();
        }
        try {
            ensureAccepting();
            publishBatchUnlocked(count, translator, beforePublish);
        } finally {
            if (publishLock != null) {
                publishLock.unlock();
            }
        }
    }

    private void publishBatchUnlocked(final int count,
                                      final BatchTranslator translator,
                                      final LongLongConsumer beforePublish) {
        final long highSeq = claim(count);
        final long lowSeq = highSeq - count + 1;
        try {
            for (int i = 0; i < count; i++) {
                final long seq = lowSeq + i;
                translator.translate(commandAt(seq), seq, i);
            }
            if (beforePublish != null) {
                beforePublish.accept(lowSeq, highSeq);
            }
        } catch (final Throwable failure) {
            // Keep the batch atomic and close every claimed sequence even if the callback failed.
            for (long seq = lowSeq; seq <= highSeq; seq++) {
                final OrderCommand cmd = commandAt(seq);
                cmd.resetForReuse();
                cmd.command = OrderCommandType.NOP;
            }
            throw failure;
        } finally {
            publishRange(lowSeq, highSeq);
        }
    }

    // A single-producer ring makes every earlier slot visible when its cursor moves. A recursive
    // publication must therefore wait for the outer translator, even when the ring has free space.
    private long claim(final int count) {
        if (publishLock == null) {
            return ringBuffer.next(count);
        }
        if (publishLock.holdCount() == 1) {
            outerHighSeq = ringBuffer.next(count);
            return outerHighSeq;
        }
        if (deferred == null) {
            deferred = new ArrayList<>();
        }
        for (int i = 0; i < count; i++) {
            final OrderCommand cmd = new OrderCommand();
            cmd.resetForReuse();
            deferred.add(cmd);
        }
        return outerHighSeq + deferred.size();
    }

    private OrderCommand commandAt(final long seq) {
        return deferred != null && seq > outerHighSeq
                ? deferred.get((int) (seq - outerHighSeq - 1))
                : ringBuffer.get(seq);
    }

    private void publishRange(final long low, final long high) {
        if (deferred != null && high > outerHighSeq) {
            return;
        }
        if (low == high) {
            ringBuffer.publish(low);
        } else {
            ringBuffer.publish(low, high);
        }
        if (deferred != null) {
            for (OrderCommand src : deferred) {
                final long seq = ringBuffer.next();
                final OrderCommand cmd = ringBuffer.get(seq);
                src.writeTo(cmd);
                cmd.resultCode = src.resultCode;
                ringBuffer.publish(seq);
            }
            deferred = null;
        }
    }

    /**
     * Closes external admission and publishes one final internal command
     * (such as {@code SHUTDOWN_SIGNAL}).
     */
    void stopAdmissionAndPublishFinal(final ObjLongConsumer<OrderCommand> finalCommand) {
        if (publishLock != null) {
            publishLock.lock();
        }
        try {
            acceptingCommands = false;
            publishUnlocked(finalCommand, null, null);
        } finally {
            if (publishLock != null) {
                publishLock.unlock();
            }
        }
    }
}
