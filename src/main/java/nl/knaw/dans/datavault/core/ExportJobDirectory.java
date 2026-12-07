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
import org.apache.commons.io.FileUtils;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermission;
import java.util.UUID;

/**
 * Deletes the directory of an {@link ExportJob}.
 */
@Slf4j
public final class ExportJobDirectory {
    private ExportJobDirectory() {
    }

    /**
     * Deletes the directory of the job with everything in it, if it exists. Directories are made writable first, because dmftar makes its archive
     * directories read-only. As a safeguard, only a directory named after the job is deleted.
     *
     * @param job the job
     * @throws IOException           if the directory cannot be deleted
     * @throws IllegalStateException if the directory of the job is not named after the job
     */
    public static void delete(ExportJob job) throws IOException {
        var directory = job.getDirectoryPath();
        checkNamedAfterJob(directory, job.getId());
        if (!Files.exists(directory)) {
            return;
        }
        try (var paths = Files.walk(directory)) {
            paths.filter(Files::isDirectory).forEach(ExportJobDirectory::makeWritable);
        }
        FileUtils.deleteDirectory(directory.toFile());
        log.info("Deleted directory {} of export job {}", directory, job.getId());
    }

    private static void checkNamedAfterJob(Path directory, UUID jobId) {
        if (directory.getFileName() == null || !directory.getFileName().toString().equals(jobId.toString())) {
            throw new IllegalStateException("Refusing to delete " + directory + ": it is not named after export job " + jobId);
        }
    }

    private static void makeWritable(Path directory) {
        try {
            var permissions = Files.getPosixFilePermissions(directory);
            if (!permissions.contains(PosixFilePermission.OWNER_WRITE) || !permissions.contains(PosixFilePermission.OWNER_EXECUTE)) {
                permissions.add(PosixFilePermission.OWNER_WRITE);
                permissions.add(PosixFilePermission.OWNER_EXECUTE);
                Files.setPosixFilePermissions(directory, permissions);
            }
        }
        catch (IOException | UnsupportedOperationException e) {
            log.warn("Could not make {} writable: {}", directory, e.getMessage());
        }
    }
}
