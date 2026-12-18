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
package exchange.core2.core.pipeline;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Timeout(30)
class PublishLockTest {

    @Test
    void reentrantHoldCountAndRelease() throws InterruptedException {
        final PublishLock lock = new PublishLock(false);
        assertEquals(0, lock.holdCount());

        lock.lock();
        lock.lock();
        assertEquals(2, lock.holdCount());
        assertTrue(lock.tryLock(0L));
        assertEquals(3, lock.holdCount());

        lock.unlock();
        lock.unlock();
        assertEquals(1, lock.holdCount());
        assertFalse(tryLockFromOtherThread(lock, 0L));

        lock.unlock();
        assertEquals(0, lock.holdCount());
        assertTrue(tryLockFromOtherThread(lock, 0L));
    }

    @Test
    void unlockWithoutHoldingThrows() throws InterruptedException {
        final PublishLock lock = new PublishLock(false);
        assertThrows(IllegalMonitorStateException.class, lock::unlock);

        lock.lock();
        final AtomicReference<Throwable> failure = new AtomicReference<>();
        final Thread other = new Thread(() -> {
            try {
                lock.unlock();
            } catch (final Throwable ex) {
                failure.set(ex);
            }
        });
        other.start();
        other.join();
        assertTrue(failure.get() instanceof IllegalMonitorStateException, () -> "got " + failure.get());
        assertEquals(1, lock.holdCount());
        lock.unlock();
    }

    @Test
    void tryLockTimesOutWhileHeldAndIsInterruptible() throws InterruptedException {
        final PublishLock lock = new PublishLock(false);
        lock.lock();

        final long started = System.nanoTime();
        assertFalse(tryLockFromOtherThread(lock, TimeUnit.MILLISECONDS.toNanos(50)));
        assertTrue(System.nanoTime() - started >= TimeUnit.MILLISECONDS.toNanos(50));

        final AtomicReference<Throwable> failure = new AtomicReference<>();
        final CountDownLatch waiting = new CountDownLatch(1);
        final Thread other = new Thread(() -> {
            waiting.countDown();
            try {
                lock.tryLock(TimeUnit.SECONDS.toNanos(20));
            } catch (final Throwable ex) {
                failure.set(ex);
            }
        });
        other.start();
        waiting.await();
        other.interrupt();
        other.join();
        assertTrue(failure.get() instanceof InterruptedException, () -> "got " + failure.get());
        lock.unlock();
    }

    @Test
    void waitingThreadGetsTheLockWhenReleased() throws InterruptedException {
        final PublishLock lock = new PublishLock(false);
        lock.lock();
        final AtomicBoolean acquired = new AtomicBoolean();
        final Thread other = new Thread(() -> {
            lock.lock();
            acquired.set(true);
            lock.unlock();
        });
        other.start();
        Thread.sleep(20);
        assertFalse(acquired.get());
        lock.unlock();
        other.join();
        assertTrue(acquired.get());
    }

    @Test
    void mutualExclusionAndVisibilityUnderContention() throws InterruptedException {
        final PublishLock lock = new PublishLock(false);
        final int threads = 4;
        final int perThread = 200_000;
        // plain fields guarded by the lock, as the publisher state is
        final long[] counter = new long[1];
        final long[] shadow = new long[1];
        final AtomicBoolean broken = new AtomicBoolean();
        final CountDownLatch start = new CountDownLatch(1);
        final Thread[] workers = new Thread[threads];
        for (int t = 0; t < threads; t++) {
            workers[t] = new Thread(() -> {
                try {
                    start.await();
                } catch (final InterruptedException ex) {
                    throw new IllegalStateException(ex);
                }
                for (int i = 0; i < perThread; i++) {
                    lock.lock();
                    try {
                        if (counter[0] != shadow[0]) {
                            broken.set(true);
                        }
                        counter[0]++;
                        shadow[0]++;
                    } finally {
                        lock.unlock();
                    }
                }
            });
            workers[t].start();
        }
        start.countDown();
        for (final Thread worker : workers) {
            worker.join();
        }
        assertFalse(broken.get());
        lock.lock();
        assertEquals((long) threads * perThread, counter[0]);
        lock.unlock();
    }

    @Test
    void oneThreadModeCountsNestingWithoutLocking() throws InterruptedException {
        final PublishLock lock = new PublishLock(true);
        assertEquals(0, lock.holdCount());
        assertThrows(IllegalMonitorStateException.class, lock::unlock);

        lock.lock();
        lock.lock();
        assertEquals(2, lock.holdCount());
        lock.unlock();
        lock.unlock();
        assertEquals(0, lock.holdCount());

        // after a hand-over (join is the happens-before edge) another thread publishes, and shutdown may take it
        final Thread other = new Thread(() -> {
            lock.lock();
            lock.unlock();
        });
        other.start();
        other.join();
        assertTrue(lock.tryLock(0L));
        assertEquals(1, lock.holdCount());
        lock.unlock();
    }

    @Test
    void oneThreadModeRejectsSecondThreadInsidePublication() throws InterruptedException {
        final PublishLock lock = new PublishLock(true);
        lock.lock();
        final AtomicReference<Throwable> failure = new AtomicReference<>();
        final Thread other = new Thread(() -> {
            try {
                lock.lock();
            } catch (final Throwable ex) {
                failure.set(ex);
            }
        });
        other.start();
        other.join();
        assertTrue(failure.get() instanceof IllegalStateException, () -> "got " + failure.get());
        assertEquals(1, lock.holdCount());
        lock.unlock();
    }

    private static boolean tryLockFromOtherThread(final PublishLock lock, final long timeoutNs) throws InterruptedException {
        final AtomicBoolean result = new AtomicBoolean();
        final AtomicReference<Throwable> failure = new AtomicReference<>();
        final Thread other = new Thread(() -> {
            try {
                if (lock.tryLock(timeoutNs)) {
                    result.set(true);
                    lock.unlock();
                }
            } catch (final Throwable ex) {
                failure.set(ex);
            }
        });
        other.start();
        other.join();
        if (failure.get() != null) {
            throw new AssertionError(failure.get());
        }
        return result.get();
    }
}
