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
import org.apache.commons.exec.CommandLine;
import org.apache.commons.exec.DefaultExecutor;
import org.apache.commons.exec.ExecuteException;
import org.apache.commons.io.FileUtils;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.Arrays;

/**
 * Runs dmftar on the local file system only; no network actions are involved.
 */
@Slf4j
public class LocalDmfTarRunner {
    private static final String CACHE_DIR_PREFIX = "dmftar-cache.";

    private final Path dmfTarExecutable;

    public LocalDmfTarRunner(Path dmfTarExecutable) {
        this.dmfTarExecutable = dmfTarExecutable;
    }

    /**
     * Creates a dmftar directory at the target path from the contents of the directory (not including the directory itself). dmftar creates temporary
     * cache directories in the working directory; these are removed, also if the command fails.
     */
    public void tarDirectory(Path directory, Path target) throws IOException {
        removeCacheDirectories(directory);
        var commandLine = new CommandLine(dmfTarExecutable.toAbsolutePath().toString())
            .addArgument("-cf")
            .addArgument(target.toAbsolutePath().toString(), false)
            .addArgument(".");
        var executor = DefaultExecutor.builder().setWorkingDirectory(directory.toAbsolutePath().toFile()).get();
        try {
            executor.execute(commandLine);
        }
        finally {
            removeCacheDirectories(directory);
        }
    }

    /**
     * Unpacks a local dmftar directory into the given directory. dmftar creates temporary cache directories in the target directory; these are
     * removed, also if the command fails.
     */
    public void untarArchive(Path archive, Path directory) throws IOException {
        var commandLine = new CommandLine(dmfTarExecutable.toAbsolutePath().toString())
            .addArgument("-xf")
            .addArgument(archive.toAbsolutePath().toString(), false)
            .addArgument("--options=--directory=" + directory.toAbsolutePath(), false);
        var executor = DefaultExecutor.builder().setWorkingDirectory(directory.toAbsolutePath().toFile()).get();
        try {
            executor.execute(commandLine);
        }
        finally {
            removeCacheDirectories(directory);
        }
    }

    /**
     * Extracts the members listed in a file from a local dmftar directory into the given directory. The list must have the format of dmftar's (and
     * tar's) <code>--files-from0</code>: member names separated by NUL characters, each starting with <code>./</code>, as the archives are created
     * with <code>.</code> as root. dmftar reads all volumes, also for a single member. dmftar creates temporary cache directories in the target
     * directory; these are removed, also if the command fails.
     *
     * @param archive   the dmftar directory
     * @param fileList  the list of members to extract
     * @param directory the directory to extract into, used as the working directory of dmftar (it ignores <code>--directory</code> together with
     *                  <code>--files-from0</code>)
     * @throws IOException          if dmftar fails, for example because a listed member is not in the archive (exit code 255; the other members are
     *                              extracted nevertheless)
     * @throws InterruptedException if the thread is interrupted; dmftar is then stopped (a tar process it started may finish its work)
     */
    public void extractFiles(Path archive, Path fileList, Path directory) throws IOException, InterruptedException {
        var commandLine = new CommandLine(dmfTarExecutable.toAbsolutePath().toString())
            .addArgument("-x")
            .addArgument("-f")
            .addArgument(archive.toAbsolutePath().toString(), false)
            .addArgument("--files-from0=" + fileList.toAbsolutePath(), false);
        var output = new ByteArrayOutputStream();
        var executor = DefaultExecutor.builder().setWorkingDirectory(directory.toAbsolutePath().toFile()).get();
        executor.setStreamHandler(InterruptibleExecution.streamHandler(output));
        int exitCode;
        try {
            exitCode = InterruptibleExecution.execute(executor, commandLine);
        }
        finally {
            removeCacheDirectories(directory);
        }
        if (exitCode != 0) {
            throw new IOException("dmftar exited with code %d while extracting files from %s: %s".formatted(exitCode, archive,
                tail(output.toString(StandardCharsets.UTF_8))));
        }
    }

    private static String tail(String output) {
        var maxLength = 4000;
        return output.length() <= maxLength ? output : "..." + output.substring(output.length() - maxLength);
    }

    /**
     * Verifies the checksums of a local dmftar directory.
     *
     * @return whether the dmftar is valid
     */
    public boolean verify(Path archive) throws IOException {
        var commandLine = new CommandLine(dmfTarExecutable.toAbsolutePath().toString())
            .addArgument("--verify")
            .addArgument("-f")
            .addArgument(archive.toAbsolutePath().toString(), false);
        try {
            DefaultExecutor.builder().get().execute(commandLine);
            return true;
        }
        catch (ExecuteException e) {
            log.warn("Verification of {} failed: {}", archive, e.getMessage());
            return false;
        }
    }

    private void removeCacheDirectories(Path directory) throws IOException {
        var cacheDirs = directory.toFile().listFiles(file -> file.isDirectory() && file.getName().startsWith(CACHE_DIR_PREFIX));
        if (cacheDirs != null) {
            for (var cacheDir : Arrays.asList(cacheDirs)) {
                log.warn("Removing dmftar cache directory {}", cacheDir);
                FileUtils.deleteDirectory(cacheDir);
            }
        }
    }
}
