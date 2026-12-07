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

import org.apache.commons.exec.CommandLine;
import org.apache.commons.exec.DefaultExecuteResultHandler;
import org.apache.commons.exec.DefaultExecutor;
import org.apache.commons.io.FileUtils;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class ProcessTreeDestroyerTest {
    private final Path testDir = Path.of("target/test/ProcessTreeDestroyerTest").toAbsolutePath();

    @BeforeEach
    public void setUp() throws Exception {
        FileUtils.deleteDirectory(testDir.toFile());
        Files.createDirectories(testDir);
    }

    @Test
    public void destroying_at_shutdown_stops_the_process_tree_and_does_not_report_the_outcome() throws Exception {
        // Like dmftar, the shell does not stop its child when it is terminated
        var script = "sleep 64 & echo $! > %1$s/child; touch %1$s/started; wait".formatted(testDir);
        var destroyer = new ProcessTreeDestroyer(Duration.ofSeconds(10));
        var executor = DefaultExecutor.builder().get();
        executor.setStreamHandler(InterruptibleExecution.streamHandler(new ByteArrayOutputStream()));
        executor.setProcessDestroyer(destroyer);
        executor.setExitValues(null);
        var result = new DefaultExecuteResultHandler();
        executor.execute(new CommandLine("/bin/sh").addArgument("-c").addArgument(script, false), result);

        // The thread that waits, as a job would; a daemon, as it never ends (in the service the JVM halts after the shutdown hooks)
        var outcome = new CompletableFuture<Object>();
        var waiter = new Thread(() -> {
            try {
                outcome.complete(destroyer.waitFor(result));
            }
            catch (Exception e) {
                outcome.complete(e);
            }
        });
        waiter.setDaemon(true);
        waiter.start();
        while (!Files.exists(testDir.resolve("started"))) {
            Thread.sleep(10);
        }

        destroyer.destroyAtShutdown();

        ExternalCommandRunnerTest.assertNotAlive(testDir.resolve("child"));
        assertThat(result.hasResult()).as("command ended").isTrue();
        // Neither the exit code of the killed command nor an exception is reported, also not after an interruption
        waiter.interrupt();
        assertThatThrownBy(() -> outcome.get(2, TimeUnit.SECONDS)).isInstanceOf(TimeoutException.class);
        assertThat(waiter.isAlive()).isTrue();
    }

    @Test
    public void an_interruption_after_destroying_at_shutdown_does_not_report_the_outcome_either() throws Exception {
        var process = new ProcessBuilder("sleep", "66").start();
        var destroyer = new ProcessTreeDestroyer(Duration.ofSeconds(10));
        destroyer.add(process);
        // The result arrives only after the interruption, so that the waiting thread is always interrupted while it waits for the result
        var result = new DefaultExecuteResultHandler();
        var outcome = new CompletableFuture<Object>();
        var waiter = new Thread(() -> {
            try {
                outcome.complete(destroyer.waitFor(result));
            }
            catch (Exception e) {
                outcome.complete(e);
            }
        });
        waiter.setDaemon(true);
        waiter.start();

        try {
            destroyer.destroyAtShutdown();
            waiter.interrupt();
            result.onProcessComplete(143);

            assertThat(process.isAlive()).isFalse();
            assertThatThrownBy(() -> outcome.get(2, TimeUnit.SECONDS)).isInstanceOf(TimeoutException.class);
            assertThat(waiter.isAlive()).isTrue();
        }
        finally {
            destroyer.remove(process);
        }
    }
}
