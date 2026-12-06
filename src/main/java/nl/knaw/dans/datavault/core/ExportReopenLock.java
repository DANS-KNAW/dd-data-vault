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

import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Supplier;

/**
 * Serializes the creation of export jobs and the registration of reopen jobs. An export is refused while a reopen job is pending or running, and a
 * reopen is refused while an export is unfinished; holding this lock while checking and creating keeps the other from slipping in between.
 */
public class ExportReopenLock {
    private final ReentrantLock lock = new ReentrantLock();

    /**
     * Runs the action while holding the lock.
     *
     * @param action the action
     * @param <T>    the type of the result
     * @return the result of the action
     */
    public <T> T call(Supplier<T> action) {
        lock.lock();
        try {
            return action.get();
        }
        finally {
            lock.unlock();
        }
    }
}
