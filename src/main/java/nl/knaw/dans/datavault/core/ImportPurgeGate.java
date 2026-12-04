/*
 * Copyright (C) 2024 DANS - Data Archiving and Networked Services (info@dans.knaw.nl)
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package nl.knaw.dans.datavault.core;

import lombok.extern.slf4j.Slf4j;

import java.util.concurrent.Callable;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.ReentrantReadWriteLock;

/**
 * Makes sure that no import runs and no new top layer is created while an object is purged. Imports and the creation of a new top layer share the
 * read lock of a fair {@link ReentrantReadWriteLock}; a purge holds the write lock. While a purge holds or waits for the write lock,
 * {@link #isImportPaused()} returns true, so that the import task source can hand out no new import jobs (see {@link PausableTaskSource}).
 * <p>
 * The lock is in memory, so it only works within one instance of the service.
 */
@Slf4j
public class ImportPurgeGate {
    private final ReentrantReadWriteLock lock = new ReentrantReadWriteLock(true);
    private final AtomicInteger purges = new AtomicInteger();

    @FunctionalInterface
    public interface Action<T, E extends Exception> {
        T run() throws E;
    }

    /**
     * Returns whether imports are paused, because a purge holds or waits for the write lock.
     *
     * @return true if imports are paused
     */
    public boolean isImportPaused() {
        return purges.get() > 0;
    }

    /**
     * Runs an import, or another action that must not overlap with a purge, under the read lock. Waits while a purge holds or waits for the write
     * lock.
     *
     * @param action the action
     * @param <T>    the type of the result
     * @param <E>    the type of the exception the action may throw
     * @return the result of the action
     * @throws E if the action throws it
     */
    public <T, E extends Exception> T runWhileNotPurging(Action<T, E> action) throws E {
        if (isImportPaused()) {
            log.info("Waiting for a purge to finish");
        }
        lock.readLock().lock();
        try {
            return action.run();
        }
        finally {
            lock.readLock().unlock();
        }
    }

    /**
     * Returns a runnable that runs the given import task under the read lock.
     *
     * @param task the import task
     * @return the guarded task
     */
    public Runnable guardImport(Runnable task) {
        return () -> runWhileNotPurging(() -> {
            task.run();
            return null;
        });
    }

    /**
     * Runs a purge under the write lock. Pauses the imports first, then waits until running imports are done. Resumes the imports afterwards, also if
     * the purge fails.
     *
     * @param purge the purge
     * @param <T>   the type of the result
     * @return the result of the purge
     * @throws Exception if the purge throws it
     */
    public <T> T runPurge(Callable<T> purge) throws Exception {
        purges.incrementAndGet();
        log.info("Imports paused for purge");
        try {
            if (!lock.writeLock().tryLock()) {
                log.info("Purge is waiting for running imports to finish");
                lock.writeLock().lock();
            }
            try {
                return purge.call();
            }
            finally {
                lock.writeLock().unlock();
            }
        }
        finally {
            purges.decrementAndGet();
            log.info("Imports resumed after purge");
        }
    }
}
