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

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import nl.knaw.dans.datavault.core.PurgeJob.Result;
import nl.knaw.dans.datavault.db.PurgeJobDao;

import java.util.List;
import java.util.UUID;

/**
 * Runs a purge job. Unlike most tasks, it is not one unit of work as a whole: the status updates of the job each have a unit of work of their own
 * (see {@link PurgeJobDao}), and so has the purge itself ({@link RepositoryProvider#purgeObject(String, String, UUID)}, through
 * {@link UnitOfWorkDeclaringRepositoryProviderAdapter}). This way, a failed purge is rolled back, while the job is still marked as FAILED.
 * <p>
 * The imports are paused during the purge (see {@link ImportPurgeGate}).
 */
@Slf4j
@RequiredArgsConstructor
public class PurgeJobTask implements Runnable {
    private final UUID jobId;
    private final PurgeJobDao purgeJobDao;
    private final RepositoryProvider repositoryProvider;
    private final ImportPurgeGate importPurgeGate;

    @Override
    public void run() {
        try {
            importPurgeGate.runPurge(() -> {
                purge();
                return null;
            });
        }
        catch (Exception e) {
            log.error("Purge job {} failed", jobId, e);
            purgeJobDao.finish(jobId, Result.FAILED, e.getClass().getName() + ": " + e.getMessage(), List.of(), List.of());
        }
    }

    private void purge() throws Exception {
        var job = purgeJobDao.start(jobId);
        var objectId = job.getObjectId();
        log.info("Purge job {} started for object {}", jobId, objectId);
        var outcome = repositoryProvider.purgeObject(objectId, job.getReason(), jobId);
        switch (outcome.problem()) {
            case NONE -> {
                var emptyLayers = purgeJobDao.findEmptyLayers(outcome.layers());
                var layersToRearchive = outcome.layers().stream().filter(layerId -> !emptyLayers.contains(layerId)).toList();
                purgeJobDao.finish(jobId, Result.SUCCESS, "Object purged. Close and rearchive the layers to rearchive and delete the empty layers.",
                    layersToRearchive, emptyLayers);
                log.info("PURGED object {} (job {}). Layers to close and rearchive: {}. Empty layers that can be deleted: {}", objectId, jobId,
                    layersToRearchive,
                    emptyLayers);
            }
            case NOT_FOUND -> {
                purgeJobDao.finish(jobId, Result.SUCCESS, "Object not found; it has already been purged", List.of(), List.of());
                log.info("Purge job {}: object {} not found; it has already been purged", jobId, objectId);
            }
            default -> {
                var message = outcome.describe(objectId);
                purgeJobDao.finish(jobId, Result.FAILED, message, List.of(), List.of());
                log.warn("Purge job {} failed without changes: {}", jobId, message);
            }
        }
    }
}
