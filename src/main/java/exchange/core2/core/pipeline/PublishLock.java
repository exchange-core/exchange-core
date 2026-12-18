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

import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.util.concurrent.locks.LockSupport;

abstract class PublishLockFields extends LhsPad {
    // PublisherThreads.ONE: no lock, only the nesting depth (and the owner, to catch a second thread sometimes)
    final boolean oneThread;
    // the owning thread, null when free: taken by a CAS, given back by a release store
    Thread owner;
    // nesting depth; only the owner reads and writes it
    int holds;

    PublishLockFields(final boolean oneThread) {
        this.oneThread = oneThread;
    }
}

/**
 * Reentrant lock of the command publisher: one CAS to take it, one release store to give it back.
 * <p>
 * A {@link java.util.concurrent.locks.ReentrantLock} cost the Revelator publisher about 27 ns per command on an
 * EPYC 9R05 (AWS m8azn), a quarter of its time, though a lock and unlock pair alone takes 9 ns: its unlock is a volatile
 * store, a full fence on x86, which waits right after the 16 stores of a frame until they have left the store buffer.
 * Here the unlock is a plain store on x86.
 * <p>
 * A publication takes tens of nanoseconds, so a waiting publisher spins, and yields the CPU after
 * {@value #SPINS_BEFORE_YIELD} attempts. Not fair.
 * <p>
 * With {@link exchange.core2.core.common.config.PublisherThreads#ONE} there is no lock: it only counts the nesting of
 * publications from callbacks. The owner is remembered with a plain store, so a second thread entering while the first
 * is inside a publication fails sometimes; {@link #tryLock(long)} does not wait for the publisher.
 */
final class PublishLock extends PublishLockFields {

    long p17, p18, p19, p20, p21, p22, p23, p24, p25, p26, p27, p28, p29, p30, p31, p32;

    static final int SPINS_BEFORE_YIELD = 256;

    // a waiting tryLock(timeout) parks this long once it is done spinning
    private static final long PARK_NS = 10_000L;

    private static final VarHandle OWNER;

    /**
     * @param oneThread true for {@link exchange.core2.core.common.config.PublisherThreads#ONE}: no lock
     */
    PublishLock(final boolean oneThread) {
        super(oneThread);
    }

    static {
        try {
            OWNER = MethodHandles.lookup().findVarHandle(PublishLockFields.class, "owner", Thread.class);
        } catch (final ReflectiveOperationException ex) {
            throw new ExceptionInInitializerError(ex);
        }
    }

    void lock() {
        final Thread current = Thread.currentThread();
        if (oneThread) {
            enterOneThread(current);
            return;
        }
        // a plain read is enough: only this thread ever writes itself into owner
        if (owner == current) {
            holds++;
            return;
        }
        if (!OWNER.compareAndSet(this, null, current)) {
            lockContended(current);
        }
        holds = 1;
    }

    private void enterOneThread(final Thread current) {
        if (holds == 0) {
            owner = current;
        } else if (owner != current) {
            throw new IllegalStateException("PublisherThreads.ONE: " + current.getName()
                    + " publishes while " + owner.getName() + " is inside a publication");
        }
        holds++;
    }

    private void lockContended(final Thread current) {
        int spins = 0;
        do {
            if (spins < SPINS_BEFORE_YIELD) {
                spins++;
                Thread.onSpinWait();
            } else {
                Thread.yield();
            }
        } while (OWNER.getOpaque(this) != null || !OWNER.compareAndSet(this, null, current));
    }

    /**
     * Takes the lock if it is free or held by this thread, waiting up to {@code timeoutNs}.
     *
     * @param timeoutNs how long to wait, nanoseconds
     * @return true if the lock is taken
     * @throws InterruptedException if the thread is interrupted while waiting
     */
    boolean tryLock(final long timeoutNs) throws InterruptedException {
        final Thread current = Thread.currentThread();
        if (oneThread) {
            // the caller guarantees that no publication of another thread is running (PublisherThreads.ONE)
            enterOneThread(current);
            return true;
        }
        if (owner == current) {
            holds++;
            return true;
        }
        final long deadline = System.nanoTime() + timeoutNs;
        int spins = 0;
        while (OWNER.getOpaque(this) != null || !OWNER.compareAndSet(this, null, current)) {
            if (Thread.interrupted()) {
                throw new InterruptedException();
            }
            if (System.nanoTime() - deadline >= 0) {
                return false;
            }
            if (spins < SPINS_BEFORE_YIELD) {
                spins++;
                Thread.onSpinWait();
            } else {
                LockSupport.parkNanos(PARK_NS);
            }
        }
        holds = 1;
        return true;
    }

    void unlock() {
        if (oneThread) {
            if (holds <= 0) {
                throw new IllegalMonitorStateException("publish lock is not held");
            }
            holds--;
            return;
        }
        if (owner != Thread.currentThread()) {
            throw new IllegalMonitorStateException("publish lock is not held by " + Thread.currentThread().getName());
        }
        if (--holds == 0) {
            OWNER.setRelease(this, null);
        }
    }

    /**
     * @return how many times the current thread holds the lock, 0 if it does not
     */
    int holdCount() {
        return oneThread || owner == Thread.currentThread() ? holds : 0;
    }
}
