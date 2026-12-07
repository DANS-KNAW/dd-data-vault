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
package nl.knaw.dans.datavault.resources;

import io.dropwizard.hibernate.UnitOfWork;
import lombok.AllArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import nl.knaw.dans.datavault.Conversions;
import nl.knaw.dans.datavault.api.LayerStatusDto;
import nl.knaw.dans.datavault.core.ExportReopenLock;
import nl.knaw.dans.datavault.core.ImportPurgeGate;
import nl.knaw.dans.datavault.core.LayerArchiveJob;
import nl.knaw.dans.datavault.db.ExportJobDao;
import nl.knaw.dans.datavault.db.LayerArchiveJobDao;
import nl.knaw.dans.layerstore.LayerState;
import nl.knaw.dans.layerstore.LayeredItemStore;
import org.mapstruct.factory.Mappers;

import javax.ws.rs.core.MediaType;
import javax.ws.rs.core.Response;
import java.io.IOException;
import java.util.Arrays;
import java.util.EnumSet;
import java.util.List;

import static javax.ws.rs.core.Response.Status.ACCEPTED;
import static javax.ws.rs.core.Response.Status.BAD_REQUEST;
import static javax.ws.rs.core.Response.Status.CONFLICT;
import static javax.ws.rs.core.Response.Status.CREATED;
import static javax.ws.rs.core.Response.Status.INTERNAL_SERVER_ERROR;
import static javax.ws.rs.core.Response.Status.NOT_FOUND;
import static javax.ws.rs.core.Response.Status.OK;

@Slf4j
@AllArgsConstructor
public class LayersApiResource implements LayersApi {
    private final Conversions conversions = Mappers.getMapper(Conversions.class);
    private final LayeredItemStore layeredItemStore;
    private final LayerArchiveJobDao archiveJobDao;
    private final LayerArchiveJobDao reopenJobDao;
    private final ImportPurgeGate importPurgeGate;
    private final ExportJobDao exportJobDao;
    private final ExportReopenLock exportReopenLock;

    /*
     * The @UnitOfWork annotation will do no good here, as the archiving process is off-loaded to a separate thread. The part that interacts with the database is the LayerConsistencyChecker which
     * is wrapped in a UnitOfWorkAwareProxy on app initialization.
     */
    @Override
    public Response layersIdArchivePost(Long layerId) {
        try {
            if (layerId.equals(layeredItemStore.getTopLayerId())) {
                return topLayerCannotBeArchived(layerId);
            }
            layeredItemStore.archiveLayer(layerId, false);
            return Response.status(ACCEPTED).build();
        }
        catch (IllegalArgumentException e) {
            return Response.status(NOT_FOUND).build();
        }
        catch (IllegalStateException e) {
            return textResponse(CONFLICT, e.getMessage());
        }
    }

    @Override
    public Response layersIdClosePost(Long layerId) {
        try {
            layeredItemStore.closeLayer(layerId);
            return Response.status(OK).build();
        }
        catch (IllegalArgumentException e) {
            return textResponse(NOT_FOUND, e.getMessage());
        }
        catch (IllegalStateException e) {
            return textResponse(BAD_REQUEST, e.getMessage());
        }
        catch (IOException e) {
            throw new RuntimeException(e);
        }
    }

    /*
     * The storage is changed at once, the records are deleted when the unit of work is committed. If the service stops in between, the records are deleted at
     * startup (see OcflRepositoryProvider.performInitChecks).
     */
    @Override
    @UnitOfWork
    public Response layersIdDeleteEmpty(Long layerId) {
        try {
            if (layerId.equals(layeredItemStore.getTopLayerId())) {
                return textResponse(BAD_REQUEST, "Layer " + layerId + " is the top layer, which cannot be deleted");
            }
            var unfinishedJob = archiveJobDao.findUnfinished(layerId);
            if (unfinishedJob.isPresent()) {
                var job = unfinishedJob.get();
                return textResponse(CONFLICT, "Layer %d has an unfinished %s job (%s)".formatted(layerId, job.getType(), job.getId()));
            }
            layeredItemStore.deleteLayer(layerId);
            log.info("Layer {} deleted", layerId);
            return Response.noContent().build();
        }
        catch (IllegalArgumentException e) {
            return textResponse(NOT_FOUND, e.getMessage());
        }
        catch (IllegalStateException e) {
            return textResponse(BAD_REQUEST, e.getMessage());
        }
        catch (IOException e) {
            log.error("Deleting layer {} failed", layerId, e);
            return textResponse(INTERNAL_SERVER_ERROR,
                "Deleting layer " + layerId + " failed: " + e.getMessage() + "; request the deletion again to complete it");
        }
    }

    @Override
    @UnitOfWork
    public Response layersIdGet(Long layerId) {
        try {
            return Response.ok(layerStatus(layerId)).build();
        }
        catch (IllegalArgumentException e) {
            return Response.status(NOT_FOUND).build();
        }
        catch (IOException e) {
            return Response.status(INTERNAL_SERVER_ERROR).build();
        }
    }

    @Override
    public Response layersIdRearchivePost(Long layerId) {
        try {
            if (layerId.equals(layeredItemStore.getTopLayerId())) {
                return topLayerCannotBeArchived(layerId);
            }
            layeredItemStore.archiveLayer(layerId, true);
            return Response.status(ACCEPTED).build();
        }
        catch (IllegalArgumentException e) {
            return Response.status(Response.Status.NOT_FOUND).build();
        }
        catch (IllegalStateException e) {
            return textResponse(CONFLICT, e.getMessage());
        }
    }

    /*
     * Only registers a reopen job; the reopening itself, which may involve waiting for a recall from tape, is done by the reopen job executor. Refused
     * while an export job is unfinished, because an export needs its layers to stay ARCHIVED.
     */
    @Override
    public Response layersIdReopenPost(Long layerId) {
        try {
            if (layerId.equals(layeredItemStore.getTopLayerId())) {
                return textResponse(BAD_REQUEST, "Layer " + layerId + " is the top layer, which cannot be reopened");
            }
            var state = layeredItemStore.getLayerState(layerId);
            if (state == LayerState.OPEN) {
                return textResponse(BAD_REQUEST, "Layer " + layerId + " is already OPEN");
            }
            var job = exportReopenLock.call(() -> {
                exportJobDao.findUnfinished().ifPresent(exportJob -> {
                    throw new IllegalStateException(
                        "Export job %s is unfinished; layers cannot be reopened until it has finished".formatted(exportJob.getId()));
                });
                return reopenJobDao.registerReopen(layerId);
            });
            log.info("Layer {} (state {}) scheduled for reopening in job {}", layerId, state, job.getId());
            return Response.status(ACCEPTED).entity(conversions.convert(job)).build();
        }
        catch (IllegalArgumentException e) {
            return textResponse(NOT_FOUND, e.getMessage());
        }
        catch (IllegalStateException e) {
            return textResponse(CONFLICT, e.getMessage());
        }
    }

    /*
     * The top layer is archived only when a new top layer is created (layersPost); see LayeredItemStore.closeLayer.
     */
    private static Response topLayerCannotBeArchived(Long layerId) {
        return textResponse(BAD_REQUEST,
            "Layer " + layerId + " is the top layer, which cannot be archived; it is archived when a new top layer is created");
    }

    private static Response textResponse(Response.Status status, String message) {
        return Response.status(status).entity(message).type(MediaType.TEXT_PLAIN_TYPE).build();
    }

    /*
     * With a path, the layer ids come from the database only. The state of a layer is taken from its staging directory, so that filtering on state does not contact the remote archive: a layer that
     * is not staged is ARCHIVED.
     */
    @Override
    @UnitOfWork
    public Response layersIdsGet(List<String> state, String path) {
        EnumSet<LayerState> states;
        try {
            states = parseStates(state);
        }
        catch (IllegalArgumentException e) {
            return textResponse(BAD_REQUEST, e.getMessage());
        }
        if (path != null && path.isEmpty()) {
            return textResponse(BAD_REQUEST, "path must not be empty");
        }
        try {
            var ids = path == null ? layeredItemStore.listLayerIds() : layeredItemStore.findLayersWithRecordsUnder(path);
            if (!states.isEmpty()) {
                ids = ids.stream()
                    .filter(id -> states.contains(layeredItemStore.getStagedLayerState(id).orElse(LayerState.ARCHIVED)))
                    .toList();
            }
            return Response.ok(ids).build();
        }
        catch (IOException e) {
            return Response.status(INTERNAL_SERVER_ERROR).build();
        }
    }

    private static EnumSet<LayerState> parseStates(List<String> states) {
        var result = EnumSet.noneOf(LayerState.class);
        if (states != null) {
            for (var state : states) {
                try {
                    result.add(LayerState.valueOf(state));
                }
                catch (IllegalArgumentException e) {
                    throw new IllegalArgumentException("Unknown state: " + state + "; must be one of " + Arrays.toString(LayerState.values()));
                }
            }
        }
        return result;
    }

    /*
     * Waits while an object is purged, so that no new top layer is created during the purge. Refuses an empty top layer here, because once the new top layer
     * has been created, the old one can no longer be kept from being archived.
     */
    @Override
    @UnitOfWork
    public Response layersPost() {
        try {
            var layerId = importPurgeGate.runWhileNotPurging(() -> {
                if (archiveJobDao.isLayerEmpty(layeredItemStore.getTopLayerId())) {
                    return null;
                }
                return layeredItemStore.newTopLayer();
            });
            if (layerId == null) {
                return textResponse(CONFLICT, "The top layer contains no items, so its archive would have no content; write something to it first");
            }
            return Response.status(CREATED).entity(layerStatus(layerId)).build();
        }
        catch (IOException e) {
            return Response.status(INTERNAL_SERVER_ERROR).build();
        }
    }

    @Override
    @UnitOfWork
    public Response layersTopGet() {
        try {
            return Response.ok(layerStatus(layeredItemStore.getTopLayerId())).build();
        }
        catch (IOException e) {
            return Response.status(INTERNAL_SERVER_ERROR).build();
        }
    }

    private LayerStatusDto layerStatus(long layerId) throws IOException {
        var state = layeredItemStore.getLayerState(layerId);
        Long size = null;
        if (state != LayerState.ARCHIVED) {
            try {
                size = layeredItemStore.getLayerSizeInBytes(layerId);
            }
            catch (IOException | RuntimeException e) {
                if (layeredItemStore.getLayerState(layerId) != LayerState.ARCHIVED) {
                    throw e;
                }
            }
            state = layeredItemStore.getLayerState(layerId);
            if (state == LayerState.ARCHIVED) {
                size = null;
            }
        }
        var result = new LayerStatusDto().layerId(layerId)
            .state(LayerStatusDto.StateEnum.valueOf(state.name())).sizeInBytes(size);
        var latestJob = archiveJobDao.findLatestByLayer(layerId);
        latestJob.ifPresent(job -> result.latestJob(conversions.convert(job)));
        if (state != LayerState.ARCHIVED) {
            latestJob
                .filter(job -> job.getStatus() == LayerArchiveJob.Status.FAILED)
                .ifPresent(job -> result.message(job.getMessage()));
        }
        return result;
    }
}
