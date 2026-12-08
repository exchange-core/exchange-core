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
package exchange.core2.core.processors;

import com.lmax.disruptor.BusySpinWaitStrategy;
import com.lmax.disruptor.ExceptionHandler;
import com.lmax.disruptor.RingBuffer;
import com.lmax.disruptor.Sequence;
import com.lmax.disruptor.Sequencer;
import exchange.core2.core.common.cmd.OrderCommand;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;

class TwoStepSlaveProcessorTest {

    /**
     * The master runs handlingCycle() on its own thread as soon as the slave reports running, so a cycle can come
     * before the slave's thread gets through run(), or interleave with it. The cycle must not depend on run().
     */
    @Test
    @Timeout(10)
    void cycleBeforeSlaveThreadRuns() {
        final RingBuffer<OrderCommand> ringBuffer = RingBuffer.createMultiProducer(OrderCommand::new, 8, new BusySpinWaitStrategy());
        // stands for the matching engines the slave waits for
        final Sequence upstream = new Sequence(Sequencer.INITIAL_CURSOR_VALUE);
        final List<Long> processed = new ArrayList<>();

        final TwoStepSlaveProcessor slave = new TwoStepSlaveProcessor(
                ringBuffer,
                ringBuffer.newBarrier(upstream),
                (seq, cmd) -> {
                    processed.add(seq);
                    return false;
                },
                new FailingExceptionHandler(),
                "R2_test");

        final long hi = ringBuffer.next(2);
        ringBuffer.publish(hi - 1, hi);
        upstream.set(1);

        // group switch at sequence 1, the slave thread has not run yet
        slave.handlingCycle(1);
        assertEquals(List.of(0L), processed);
        assertEquals(0L, slave.getSequence().get());

        // the slave thread gets to run() late: the cycle position stays
        slave.run();
        slave.handlingCycle(2);
        assertEquals(List.of(0L, 1L), processed);
        assertEquals(1L, slave.getSequence().get());
    }

    private static final class FailingExceptionHandler implements ExceptionHandler<Object> {

        @Override
        public void handleEventException(Throwable ex, long sequence, Object event) {
            throw new AssertionError("unexpected exception at sequence " + sequence, ex);
        }

        @Override
        public void handleOnStartException(Throwable ex) {
            throw new AssertionError(ex);
        }

        @Override
        public void handleOnShutdownException(Throwable ex) {
            throw new AssertionError(ex);
        }
    }
}
