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
import org.apache.commons.exec.DefaultExecuteResultHandler;
import org.apache.commons.exec.ProcessDestroyer;

import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * A {@link ProcessDestroyer} that destroys the whole process tree of a command when the thread that waits for the command is interrupted, or when the
 * JVM shuts down while the command runs.
 * <p>
 * A {@link ProcessDestroyer} is a registry: the executor adds a process right after starting it and removes it when it has ended; when the registered
 * processes are destroyed is up to the implementation. There are two triggers here:
 * <ul>
 *     <li>The thread that waits for the command is interrupted; that is why this class also does the waiting ({@link #waitFor}).</li>
 *     <li>The JVM shuts down, e.g. when the service is stopped: a shutdown hook is registered while the command runs, as commons-exec's
 *     {@code ShutdownHookProcessDestroyer} does. {@link #waitFor} then does not return: the command was killed, but its outcome must not be recorded as a
 *     failure (other shutdown hooks may still be running, so the database may still be reachable), so that the job can be resumed after a restart.
 *     The thread ends when the JVM halts after the shutdown hooks. The shutdown hook takes up to twice the stop timeout.</li>
 * </ul>
 * Usage:
 * <pre>
 * var destroyer = new ProcessTreeDestroyer(stopTimeout);
 * executor.setProcessDestroyer(destroyer);
 * var result = new DefaultExecuteResultHandler();
 * executor.execute(commandLine, result);
 * var exitCode = destroyer.waitFor(result);
 * </pre>
 * Destroying means: the process and all its descendants get SIGTERM, and those that have not exited within the stop timeout get SIGKILL. The whole
 * tree matters for commands that start other programs and do not stop them when they are terminated, such as dmftar, which starts tar. The
 * descendants are collected before anything is stopped, because once a process has exited, its children are no longer its descendants (they are
 * adopted by init).
 * <p>
 * An instance is for one command.
 */
@Slf4j
final class ProcessTreeDestroyer implements ProcessDestroyer {
    private final Duration stopTimeout;
    private Process process;
    private Thread shutdownHook;
    private volatile boolean destroyedAtShutdown;

    ProcessTreeDestroyer(Duration stopTimeout) {
        this.stopTimeout = stopTimeout;
    }

    @Override
    public synchronized boolean add(Process process) {
        this.process = process;
        notifyAll();
        shutdownHook = new Thread(this::destroyAtShutdown, "process-tree-destroyer-" + process.pid());
        try {
            Runtime.getRuntime().addShutdownHook(shutdownHook);
        }
        catch (IllegalStateException e) {
            // The JVM is already shutting down
            shutdownHook = null;
            destroyAtShutdown();
        }
        return true;
    }

    @Override
    public synchronized boolean remove(Process process) {
        if (shutdownHook != null) {
            try {
                Runtime.getRuntime().removeShutdownHook(shutdownHook);
            }
            catch (IllegalStateException e) {
                // The JVM is shutting down; the hook runs or has run
            }
            shutdownHook = null;
        }
        return true;
    }

    /*
     * Runs in the shutdown hook. Package-private for testing.
     */
    void destroyAtShutdown() {
        destroyedAtShutdown = true;
        Process started;
        synchronized (this) {
            started = process;
        }
        log.info("JVM shutting down; stopping the process tree of a running command");
        try {
            stopTree(started.toHandle());
        }
        catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    @Override
    public synchronized int size() {
        return process == null ? 0 : 1;
    }

    /**
     * Waits for the command to end. If the thread is interrupted meanwhile, destroys the process tree of the command first and then throws the
     * {@link InterruptedException}.
     *
     * @param result the result handler that the command was started with
     * @return the exit code of the command, also if it is not zero
     * @throws IOException          if the command could not be started, or its output could not be read
     * @throws InterruptedException if the thread was interrupted; the process tree has then been destroyed
     */
    int waitFor(DefaultExecuteResultHandler result) throws IOException, InterruptedException {
        try {
            result.waitFor();
        }
        catch (InterruptedException e) {
            // The interrupted status was cleared by the exception, so waiting below is possible
            destroy(result);
            // The thread may also be interrupted because the JVM is shutting down, after or while the shutdown hook killed the command
            if (destroyedAtShutdown) {
                blockUntilHalt();
            }
            throw e;
        }
        if (destroyedAtShutdown) {
            blockUntilHalt();
        }
        if (result.getException() != null) {
            throw result.getException();
        }
        return result.getExitValue();
    }

    /*
     * The command was killed because the JVM is shutting down. Its outcome is not reported, so that it is not recorded as a failure; the JVM halts
     * after the shutdown hooks, which ends this thread.
     */
    @SuppressWarnings("InfiniteLoopStatement")
    private static void blockUntilHalt() {
        while (true) {
            try {
                Thread.sleep(Long.MAX_VALUE);
            }
            catch (InterruptedException e) {
                // Keep blocking: returning or throwing would report the outcome of the killed command
            }
        }
    }

    private void destroy(DefaultExecuteResultHandler result) throws InterruptedException {
        var started = awaitStarted(result);
        if (started != null) {
            stopTree(started.toHandle());
        }
        // Let the executor finish (e.g. close the streams of the process)
        result.waitFor(stopTimeout.multipliedBy(2));
    }

    /*
     * The executor starts the command in a thread of its own, so the thread that waits may be interrupted before the process has been started. Returns
     * null if it failed to start, or did not start in time.
     */
    private synchronized Process awaitStarted(DefaultExecuteResultHandler result) throws InterruptedException {
        var deadline = System.nanoTime() + stopTimeout.toNanos();
        while (process == null && !result.hasResult() && System.nanoTime() < deadline) {
            wait(10);
        }
        return process;
    }

    private void stopTree(ProcessHandle root) throws InterruptedException {
        var tree = new LinkedHashSet<ProcessHandle>();
        tree.add(root);
        root.descendants().forEach(tree::add);
        log.info("Stopping process tree {}", pids(tree));
        tree.forEach(ProcessHandle::destroy);
        var survivors = awaitExit(tree);
        if (survivors.isEmpty()) {
            return;
        }
        // Children that the survivors started in the meantime are killed as well
        var remaining = new LinkedHashSet<>(survivors);
        survivors.forEach(handle -> handle.descendants().forEach(remaining::add));
        log.warn("Killing processes that did not stop within {}: {}", stopTimeout, pids(remaining));
        remaining.forEach(ProcessHandle::destroyForcibly);
        var unkillable = awaitExit(remaining);
        if (!unkillable.isEmpty()) {
            log.error("Processes still running after SIGKILL: {}", pids(unkillable));
        }
    }

    private List<ProcessHandle> awaitExit(Iterable<ProcessHandle> handles) throws InterruptedException {
        var exits = new ArrayList<CompletableFuture<ProcessHandle>>();
        handles.forEach(handle -> exits.add(handle.onExit()));
        try {
            CompletableFuture.allOf(exits.toArray(CompletableFuture[]::new)).get(stopTimeout.toMillis(), TimeUnit.MILLISECONDS);
        }
        catch (TimeoutException | ExecutionException e) {
            // The survivors are returned below
        }
        var survivors = new ArrayList<ProcessHandle>();
        handles.forEach(handle -> {
            if (handle.isAlive()) {
                survivors.add(handle);
            }
        });
        return survivors;
    }

    private static List<Long> pids(Iterable<ProcessHandle> handles) {
        var pids = new ArrayList<Long>();
        handles.forEach(handle -> pids.add(handle.pid()));
        return pids;
    }
}
