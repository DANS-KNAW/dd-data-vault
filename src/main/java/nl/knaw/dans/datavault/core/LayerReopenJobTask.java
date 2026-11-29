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
import nl.knaw.dans.datavault.config.LayerReopenerConfig;
import nl.knaw.dans.datavault.core.LayerArchiveJob.Phase;
import nl.knaw.dans.datavault.core.LayerArchiveJob.Status;
import nl.knaw.dans.datavault.db.LayerArchiveJobDao;
import nl.knaw.dans.layerstore.LayerState;
import nl.knaw.dans.layerstore.LayeredItemStore;

import java.time.Clock;
import java.time.OffsetDateTime;
import java.util.UUID;

/**
 * Executes one step of a REOPEN {@link LayerArchiveJob}:
 * <ul>
 *     <li>An OPEN layer needs nothing to be done.</li>
 *     <li>A CLOSED layer is reopened directly.</li>
 *     <li>For an ARCHIVED layer whose archive must first be recalled (e.g., from tape), the recall is requested and the job is put back in the queue, to be checked again after the configured
 *     interval. Waiting for the recall therefore does not occupy a worker. Once the archive is recalled, the layer is unarchived and reopened in the worker's thread.</li>
 * </ul>
 * The recall is requested only once per job. If it has not completed within the configured maximum time, the job fails; a new reopen request then requests the recall again. This also applies if
 * the archive was recalled, but has been migrated back to tape before it could be unarchived, e.g., because the service was stopped for a long time: the job does not request a second recall, but
 * waits until the maximum time since the first request has passed, or fails at once if it already has.
 */
@Slf4j
@RequiredArgsConstructor
public class LayerReopenJobTask implements Runnable {
    private final UUID jobId;
    private final long layerId;
    private final OffsetDateTime recallRequested;
    private final LayerArchiveJobDao dao;
    private final LayeredItemStore layeredItemStore;
    private final LayerReopenerConfig config;
    private final Clock clock;

    @Override
    public void run() {
        try {
            // Checked before the state, because determining that a layer is ARCHIVED takes an extra remote command. A layer that is not ARCHIVED always counts as recalled.
            if (!isRecalled()) {
                return;
            }
            var state = layeredItemStore.getLayerState(layerId);
            if (state == LayerState.OPEN) {
                // Reopening was probably completed just before a restart
                log.info("Layer {} was already open", layerId);
                dao.finish(jobId, Status.SUCCESS, "Layer was already open");
                return;
            }
            if (state == LayerState.ARCHIVED) {
                dao.setPhase(jobId, Phase.UNARCHIVING);
            }
            layeredItemStore.reopenLayer(layerId);
            dao.finish(jobId, Status.SUCCESS, null);
        }
        catch (MoratoriumException e) {
            log.warn("Reopening of layer {} postponed: {}", layerId, e.getMessage());
            dao.requeue(jobId, e.getMessage());
        }
        catch (Exception e) {
            log.error("Reopening of layer {} failed", layerId, e);
            dao.finish(jobId, Status.FAILED, e.getClass().getName() + ": " + e.getMessage());
        }
    }

    /**
     * Returns whether the archive of the layer is recalled. If it is not, requests the recall (if not done before) and puts the job back in the
     * queue, or fails the job if the recall takes too long.
     */
    private boolean isRecalled() {
        if (layeredItemStore.isLayerRecalled(layerId)) {
            return true;
        }
        var now = OffsetDateTime.now(clock);
        if (recallRequested == null) {
            log.info("Requesting recall of the archive of layer {}", layerId);
            layeredItemStore.requestLayerRecall(layerId);
            dao.recallRequested(jobId, now);
        }
        else if (now.isAfter(recallRequested.plus(config.getMaxRecallWait().toJavaDuration()))) {
            var message = "Recall of the archive of layer %d, requested at %s, did not complete within %s".formatted(layerId, recallRequested,
                config.getMaxRecallWait());
            log.error(message);
            dao.finish(jobId, Status.FAILED, message);
            return false;
        }
        log.debug("Archive of layer {} not recalled yet; checking again in {}", layerId, config.getRecallCheckInterval());
        dao.requeue(jobId, "Waiting for the recall of the archive of the layer", now.plus(config.getRecallCheckInterval().toJavaDuration()));
        return false;
    }
}
