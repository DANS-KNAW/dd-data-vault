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
import org.apache.commons.exec.PumpStreamHandler;

import java.io.IOException;
import java.io.OutputStream;
import java.time.Duration;

/**
 * Runs an external command that can be stopped by interrupting the thread that waits for it. commons-exec's synchronous
 * {@link DefaultExecutor#execute(CommandLine)} destroys the process when the waiting thread is interrupted, but it then clears the interrupted status
 * and returns as if the command had failed, so that the caller cannot tell; and it only stops the process itself, not the processes it started. Here
 * the command is started asynchronously and a {@link ProcessTreeDestroyer} waits for it and destroys its whole process tree on interruption.
 */
final class InterruptibleExecution {
    /**
     * How long to wait for stopped processes to exit before killing them, and for the output of a command after it has ended.
     */
    static final Duration STOP_TIMEOUT = Duration.ofSeconds(10);

    private InterruptibleExecution() {
    }

    /**
     * Creates a stream handler that collects the standard output and standard error of a command and does not wait longer than {@link #STOP_TIMEOUT}
     * for them after the command has ended.
     *
     * @param output where to write the output
     * @return the stream handler
     */
    static PumpStreamHandler streamHandler(OutputStream output) {
        var streamHandler = new PumpStreamHandler(output);
        streamHandler.setStopTimeout(STOP_TIMEOUT);
        return streamHandler;
    }

    /**
     * Runs the command and waits for it to end. Any exit code is returned, also a non-zero one.
     *
     * @param executor    the executor, with the working directory and stream handler set; its exit values and process destroyer are replaced
     * @param commandLine the command
     * @return the exit code of the command
     * @throws IOException          if the command cannot be started, or its output cannot be read
     * @throws InterruptedException if the thread is interrupted; the process and its descendants are then stopped
     */
    static int execute(DefaultExecutor executor, CommandLine commandLine) throws IOException, InterruptedException {
        var destroyer = new ProcessTreeDestroyer(STOP_TIMEOUT);
        executor.setProcessDestroyer(destroyer);
        executor.setExitValues(null);
        var result = new DefaultExecuteResultHandler();
        executor.execute(commandLine, result);
        return destroyer.waitFor(result);
    }
}
