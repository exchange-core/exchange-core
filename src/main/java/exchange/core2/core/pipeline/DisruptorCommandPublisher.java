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
import org.agrona.collections.LongLongConsumer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Objects;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.BiConsumer;
import java.util.function.ObjLongConsumer;

/**
 * {@link ICommandPublisher} backed by a Disruptor {@link RingBuffer}.
 * <p>
 * When {@code singleProducer} is {@code true}, all publication calls are serialized through a single-producer
 * admission lock so multiple gateway threads can safely publish into a {@code ProducerType.SINGLE} ring.
 */
public final class DisruptorCommandPublisher implements ICommandPublisher {

    private static final Logger log = LoggerFactory.getLogger(DisruptorCommandPublisher.class);

    private final RingBuffer<OrderCommand> ringBuffer;
    private final ReentrantLock publishLock;
    private volatile boolean acceptingCommands = true;

    public DisruptorCommandPublisher(final RingBuffer<OrderCommand> ringBuffer, final boolean singleProducer) {
        this.ringBuffer = Objects.requireNonNull(ringBuffer, "ringBuffer");
        this.publishLock = singleProducer ? new ReentrantLock() : null;
    }

    @Override
    public int getBufferSize() {
        return ringBuffer.getBufferSize();
    }

    @Override
    public long publish(final ObjLongConsumer<OrderCommand> translator) {
        if (publishLock != null) {
            publishLock.lock();
            try {
                if (!acceptingCommands) {
                    throw new IllegalStateException("Exchange pipeline is not accepting commands");
                }
                return publishUnlocked(translator);
            } finally {
                publishLock.unlock();
            }
        }
        return publishUnlocked(translator);
    }

    private long publishUnlocked(final ObjLongConsumer<OrderCommand> translator) {
        final long seq = ringBuffer.next();
        try {
            translator.accept(ringBuffer.get(seq), seq);
        } finally {
            ringBuffer.publish(seq);
        }
        return seq;
    }

    @Override
    public <T> long publish(final BiConsumer<OrderCommand, T> translator, final T arg) {
        if (publishLock != null) {
            publishLock.lock();
            try {
                if (!acceptingCommands) {
                    throw new IllegalStateException("Exchange pipeline is not accepting commands");
                }
                return publishUnlocked(translator, arg);
            } finally {
                publishLock.unlock();
            }
        }
        return publishUnlocked(translator, arg);
    }

    private <T> long publishUnlocked(final BiConsumer<OrderCommand, T> translator, final T arg) {
        final long seq = ringBuffer.next();
        try {
            translator.accept(ringBuffer.get(seq), arg);
        } finally {
            ringBuffer.publish(seq);
        }
        return seq;
    }

    @Override
    public void publishBatch(final int count,
                             final BatchTranslator translator,
                             final LongLongConsumer beforePublish) {
        if (count <= 0) {
            throw new IllegalArgumentException("count must be positive: " + count);
        }
        if (publishLock != null) {
            publishLock.lock();
            try {
                if (!acceptingCommands) {
                    throw new IllegalStateException("Exchange pipeline is not accepting commands");
                }
                publishBatchUnlocked(count, translator, beforePublish);
            } finally {
                publishLock.unlock();
            }
        } else {
            publishBatchUnlocked(count, translator, beforePublish);
        }
    }

    private void publishBatchUnlocked(final int count,
                                      final BatchTranslator translator,
                                      final LongLongConsumer beforePublish) {
        final long highSeq = ringBuffer.next(count);
        final long lowSeq = highSeq - count + 1;
        try {
            for (int i = 0; i < count; i++) {
                final long seq = lowSeq + i;
                translator.translate(ringBuffer.get(seq), seq, i);
            }
        } catch (final Exception ex) {
            log.error("Batch command translation exception: ", ex);
        } finally {
            if (beforePublish != null) {
                beforePublish.accept(lowSeq, highSeq);
            }
            ringBuffer.publish(lowSeq, highSeq);
        }
    }

    /**
     * Closes external admission (when using the single-producer lock) and publishes one final internal command
     * (such as {@code SHUTDOWN_SIGNAL}).
     */
    void stopAdmissionAndPublishFinal(final ObjLongConsumer<OrderCommand> finalCommand) {
        if (publishLock != null) {
            publishLock.lock();
            try {
                acceptingCommands = false;
                publishUnlocked(finalCommand);
            } finally {
                publishLock.unlock();
            }
        } else {
            acceptingCommands = false;
            publishUnlocked(finalCommand);
        }
    }
}
