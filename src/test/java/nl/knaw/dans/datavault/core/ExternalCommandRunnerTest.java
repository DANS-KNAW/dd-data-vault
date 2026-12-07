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

import io.dropwizard.util.Duration;
import nl.knaw.dans.datavault.config.ExternalCommandConfig;
import nl.knaw.dans.datavault.config.MoratoriumConfig;
import nl.knaw.dans.datavault.config.RetryConfig;
import org.junit.jupiter.api.Test;
import org.apache.commons.io.FileUtils;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class ExternalCommandRunnerTest {
    private final MoratoriumConfig moratoriumConfig = new MoratoriumConfig();
    private final MoratoriumManager moratoriumManager = new MoratoriumManager(moratoriumConfig);
    private final RetryConfig retryConfig = new RetryConfig();
    private final ExternalCommandRunner runner = new ExternalCommandRunner(moratoriumManager, retryConfig);

    public ExternalCommandRunnerTest() {
        retryConfig.setMaxAttempts(3);
        retryConfig.setBackoff(Duration.milliseconds(1));
    }

    @Test
    public void run_substitutes_placeholders_and_captures_stdout_and_stderr() {
        var command = new ExternalCommandConfig("/bin/sh", List.of("-c", "echo out-$0; echo err-$1 >&2", "${a}", "${b}"));

        var result = runner.run(command, Map.of("a", "A", "b", "B"));

        assertThat(result.succeeded()).isTrue();
        assertThat(result.output()).contains("out-A").contains("err-B");
    }

    @Test
    public void run_returns_non_zero_exit_code_without_throwing() {
        var result = runner.run(new ExternalCommandConfig("/bin/sh", List.of("-c", "exit 3")), Map.of());

        assertThat(result.exitCode()).isEqualTo(3);
        assertThat(result.succeeded()).isFalse();
    }

    @Test
    public void run_starts_moratorium_when_failing_command_outputs_trigger_text() {
        runner.run(new ExternalCommandConfig("/bin/sh", List.of("-c", "echo 'Connection refused'; exit 255")), Map.of());

        assertThat(moratoriumManager.isUnderMoratorium()).isTrue();
        assertThatThrownBy(() -> runner.run(new ExternalCommandConfig("/bin/true", List.of()), Map.of())).isInstanceOf(MoratoriumException.class);
    }

    @Test
    public void configured_timeout_regex_triggers_only_on_failed_output() {
        moratoriumConfig.setTriggerOn(List.of("Connection refused", "Connection timed? out"));
        var manager = new MoratoriumManager(moratoriumConfig);
        var configuredRunner = new ExternalCommandRunner(manager, retryConfig);
        var success = configuredRunner.run(new ExternalCommandConfig("/bin/sh", List.of("-c", "echo 'Connection timed out'")), Map.of());
        assertThat(success.succeeded()).isTrue();
        assertThat(manager.isUnderMoratorium()).isFalse();
        var failure = configuredRunner.run(new ExternalCommandConfig("/bin/sh", List.of("-c", "echo 'Connection reset'; exit 255")), Map.of());
        assertThat(failure.exitCode()).isEqualTo(255);
        assertThat(manager.isUnderMoratorium()).isFalse();
        configuredRunner.run(new ExternalCommandConfig("/bin/sh", List.of("-c", "echo 'ssh: Connection timed out'; exit 255")), Map.of());
        assertThat(manager.isUnderMoratorium()).isTrue();
        assertThatThrownBy(() -> configuredRunner.run(new ExternalCommandConfig("/bin/true", List.of()), Map.of())).isInstanceOf(
            MoratoriumException.class);
    }

    @Test
    public void runWithRetry_throws_when_all_attempts_fail() {
        assertThatThrownBy(
            () -> runner.runWithRetry(new ExternalCommandConfig("/bin/sh", List.of("-c", "echo nope; exit 1")), Map.of(), "Doing it", null))
            .isInstanceOf(CommandFailedException.class)
            .hasMessageContaining("Doing it")
            .hasMessageContaining("nope");
    }

    @Test
    public void runWithRetry_returns_failed_result_without_retrying_when_output_matches_stopOnOutput() {
        var result = runner.runWithRetry(new ExternalCommandConfig("/bin/sh", List.of("-c", "echo 'checksum failure'; exit 1")), Map.of(),
            "Verifying", "checksum failure");

        assertThat(result.succeeded()).isFalse();
    }

    @Test
    public void runWithRetry_throws_MoratoriumException_instead_of_retrying_when_moratorium_starts() {
        assertThatThrownBy(
            () -> runner.runWithRetry(new ExternalCommandConfig("/bin/sh", List.of("-c", "echo 'Connection refused'; exit 255")), Map.of(),
                "Uploading", null))
            .isInstanceOf(MoratoriumException.class);
    }

    @Test
    public void run_stops_the_command_when_the_thread_is_interrupted() throws Exception {
        var dir = testDir("stops");
        // exec, so that the shell itself is replaced by sleep
        var result = runAndInterrupt(new ExternalCommandConfig("/bin/sh", List.of("-c", "touch " + dir.resolve("started") + "; exec sleep 60")), dir);

        assertThat(result.exception()).isInstanceOf(CommandInterruptedException.class);
        assertThat(result.interruptedStatus()).isTrue();
        assertThat(result.seconds()).isLessThan(5);
    }

    @Test
    public void run_stops_the_children_and_grandchildren_of_the_command_when_the_thread_is_interrupted() throws Exception {
        var dir = testDir("children");
        // Like dmftar, the shell does not stop its children when it is terminated
        var script = "(sleep 61 & echo $! > %1$s/grandchild; wait) & sleep 62 & echo $! > %1$s/child; touch %1$s/started; wait".formatted(dir);
        var result = runAndInterrupt(new ExternalCommandConfig("/bin/sh", List.of("-c", script)), dir);

        assertThat(result.exception()).isInstanceOf(CommandInterruptedException.class);
        // Without stopping the children, the run would also have waited STOP_TIMEOUT for their output
        assertThat(result.seconds()).isLessThan(5);
        assertNotAlive(dir.resolve("child"));
        assertNotAlive(dir.resolve("grandchild"));
    }

    @Test
    public void run_kills_processes_that_ignore_sigterm() throws Exception {
        var dir = testDir("ignore-sigterm");
        // An ignored signal stays ignored in children
        var script = "trap '' TERM; sleep 63 & echo $! > %1$s/child; touch %1$s/started; wait".formatted(dir);
        var result = runAndInterrupt(new ExternalCommandConfig("/bin/sh", List.of("-c", script)), dir);

        assertThat(result.exception()).isInstanceOf(CommandInterruptedException.class);
        assertThat(result.seconds()).isGreaterThanOrEqualTo(InterruptibleExecution.STOP_TIMEOUT.toSeconds()).isLessThan(30);
        assertNotAlive(dir.resolve("child"));
    }

    private Path testDir(String name) throws IOException {
        var dir = Path.of("target/test/ExternalCommandRunnerTest").resolve(name).toAbsolutePath();
        FileUtils.deleteDirectory(dir.toFile());
        return Files.createDirectories(dir);
    }

    private record InterruptedRun(Throwable exception, boolean interruptedStatus, long seconds) {
    }

    /*
     * Runs the command in a thread of its own and interrupts that thread once the command has created the file 'started' in the directory.
     */
    private InterruptedRun runAndInterrupt(ExternalCommandConfig command, Path dir) throws Exception {
        var interruptedStatus = new AtomicBoolean();
        var exception = new CompletableFuture<Throwable>();
        var thread = new Thread(() -> {
            try {
                runner.run(command, Map.of());
                exception.complete(null);
            }
            catch (Exception e) {
                interruptedStatus.set(Thread.currentThread().isInterrupted());
                exception.complete(e);
            }
        });
        thread.start();
        while (!Files.exists(dir.resolve("started"))) {
            Thread.sleep(10);
        }
        var start = System.nanoTime();
        thread.interrupt();
        var result = exception.get(60, TimeUnit.SECONDS);
        return new InterruptedRun(result, interruptedStatus.get(), TimeUnit.NANOSECONDS.toSeconds(System.nanoTime() - start));
    }

    static void assertNotAlive(Path pidFile) throws IOException {
        var pid = Long.parseLong(Files.readString(pidFile).trim());
        assertThat(ProcessHandle.of(pid).map(ProcessHandle::isAlive)).as("process %d is alive", pid).isNotEqualTo(Optional.of(true));
    }
}
