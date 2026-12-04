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

import org.junit.jupiter.api.Test;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BooleanSupplier;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class ImportPurgeGateTest {
    private final ImportPurgeGate gate = new ImportPurgeGate();

    @Test
    public void imports_should_not_be_paused_initially() {
        assertThat(gate.isImportPaused()).isFalse();
    }

    @Test
    public void purge_should_wait_for_a_running_import_and_pause_imports_while_waiting() throws Exception {
        var executor = Executors.newFixedThreadPool(2);
        try {
            var importStarted = new CountDownLatch(1);
            var finishImport = new CountDownLatch(1);
            var importDone = new AtomicBoolean();
            executor.submit(gate.guardImport(() -> {
                importStarted.countDown();
                await(finishImport);
                importDone.set(true);
            }));
            assertThat(importStarted.await(5, TimeUnit.SECONDS)).isTrue();

            var purgeSawImportDone = executor.submit(() -> gate.runPurge(importDone::get));
            waitUntil(gate::isImportPaused);
            Thread.sleep(100);
            assertThat(purgeSawImportDone.isDone()).isFalse();

            finishImport.countDown();
            assertThat(purgeSawImportDone.get(5, TimeUnit.SECONDS)).isTrue();
            assertThat(gate.isImportPaused()).isFalse();
        }
        finally {
            executor.shutdownNow();
        }
    }

    @Test
    public void import_should_wait_while_a_purge_runs() throws Exception {
        var executor = Executors.newFixedThreadPool(2);
        try {
            var purgeStarted = new CountDownLatch(1);
            var finishPurge = new CountDownLatch(1);
            var purgeDone = new AtomicBoolean();
            var purge = executor.submit(() -> gate.runPurge(() -> {
                purgeStarted.countDown();
                await(finishPurge);
                purgeDone.set(true);
                return null;
            }));
            assertThat(purgeStarted.await(5, TimeUnit.SECONDS)).isTrue();
            assertThat(gate.isImportPaused()).isTrue();

            var importSawPurgeDone = executor.submit(() -> gate.runWhileNotPurging(purgeDone::get));
            Thread.sleep(100);
            assertThat(importSawPurgeDone.isDone()).isFalse();

            finishPurge.countDown();
            purge.get(5, TimeUnit.SECONDS);
            assertThat(importSawPurgeDone.get(5, TimeUnit.SECONDS)).isTrue();
        }
        finally {
            executor.shutdownNow();
        }
    }

    @Test
    public void imports_should_resume_after_a_failed_purge() {
        assertThatThrownBy(() -> gate.runPurge(() -> {
            throw new IllegalStateException("boom");
        })).isInstanceOf(IllegalStateException.class);

        assertThat(gate.isImportPaused()).isFalse();
        assertThat(gate.runWhileNotPurging(() -> "imported")).isEqualTo("imported");
    }

    private static void await(CountDownLatch latch) {
        try {
            if (!latch.await(5, TimeUnit.SECONDS)) {
                throw new IllegalStateException("Timed out");
            }
        }
        catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }

    private static void waitUntil(BooleanSupplier condition) throws InterruptedException {
        var deadline = System.currentTimeMillis() + 5000;
        while (!condition.getAsBoolean()) {
            if (System.currentTimeMillis() > deadline) {
                throw new IllegalStateException("Timed out");
            }
            Thread.sleep(10);
        }
    }
}
