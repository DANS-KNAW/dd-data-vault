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

import lombok.extern.slf4j.Slf4j;
import nl.knaw.dans.datavault.Conversions;
import nl.knaw.dans.datavault.api.ExportBadRequestDto;
import nl.knaw.dans.datavault.api.ExportConflictDto;
import nl.knaw.dans.datavault.api.ExportJobDto;
import nl.knaw.dans.datavault.api.ExportJobLayerDto;
import nl.knaw.dans.datavault.api.ExportRequestDto;
import nl.knaw.dans.datavault.config.ExportConfig;
import nl.knaw.dans.datavault.core.ExportJob;
import nl.knaw.dans.datavault.core.ExportJobDirectory;
import nl.knaw.dans.datavault.core.ExportJobLayer;
import nl.knaw.dans.datavault.core.ExportReopenLock;
import nl.knaw.dans.datavault.core.ExportSelector;
import nl.knaw.dans.datavault.core.ExportSelector.ObjectRoot;
import nl.knaw.dans.datavault.core.ExportSelector.ObjectStatus;
import nl.knaw.dans.datavault.core.RepositoryProvider;
import nl.knaw.dans.datavault.db.ExportJobDao;
import nl.knaw.dans.datavault.db.ExportJobDao.RequestedObject;
import nl.knaw.dans.layerstore.LayeredItemStore;
import org.mapstruct.factory.Mappers;

import javax.ws.rs.core.MediaType;
import javax.ws.rs.core.Response;
import java.io.IOException;
import java.nio.file.Files;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.UUID;

/**
 * Implements the export endpoints of {@link OcflApiResource}. Not a unit of work as a whole: the DAO and the selector declare their own.
 */
@Slf4j
public class ExportJobsHandler {
    private final Conversions conversions = Mappers.getMapper(Conversions.class);
    private final ExportConfig config;
    private final ExportJobDao dao;
    private final ExportSelector selector;
    private final LayeredItemStore layeredItemStore;
    private final RepositoryProvider repositoryProvider;
    private final ExportReopenLock exportReopenLock;

    public ExportJobsHandler(ExportConfig config, ExportJobDao dao, ExportSelector selector, LayeredItemStore layeredItemStore,
        RepositoryProvider repositoryProvider, ExportReopenLock exportReopenLock) {
        this.config = config;
        this.dao = dao;
        this.selector = selector;
        this.layeredItemStore = layeredItemStore;
        this.repositoryProvider = repositoryProvider;
        this.exportReopenLock = exportReopenLock;
    }

    /**
     * Checks the request in the order 403, 400, 409 and creates the job if all checks pass.
     */
    public Response create(ExportRequestDto request) throws IOException {
        if (!config.isEnabled()) {
            return textResponse(Response.Status.FORBIDDEN, "Exporting is disabled in the configuration of the service (dataVault.export.enabled)");
        }
        if (!config.isAvailable()) {
            return textResponse(Response.Status.FORBIDDEN, "No export directory is configured for the service (dataVault.export.root)");
        }
        if (request == null) {
            return badRequest("A request body is required, with either objectIds or all");
        }
        var all = Boolean.TRUE.equals(request.getAll());
        var objectIds = new LinkedHashSet<>(request.getObjectIds() == null ? List.of() : request.getObjectIds());
        if (all && !objectIds.isEmpty()) {
            return badRequest("Give either objectIds or all, not both");
        }
        if (!all && objectIds.isEmpty()) {
            return badRequest("Give either objectIds or all");
        }
        if (objectIds.stream().anyMatch(id -> id == null || id.isBlank())) {
            return badRequest("Object ids must not be empty");
        }
        var topLayerId = layeredItemStore.getTopLayerId();
        var layerIds = layeredItemStore.listLayerIds().stream().sorted().toList();
        Long upToLayerId = request.getUpToLayerId();
        if (upToLayerId == null) {
            upToLayerId = layerIds.stream().filter(id -> id < topLayerId).reduce((first, second) -> second).orElse(null);
            if (upToLayerId == null) {
                return badRequest("There is no layer below the top layer " + topLayerId + " yet; create a new top layer first");
            }
        }
        else if (!layerIds.contains(upToLayerId)) {
            return badRequest("Layer " + upToLayerId + " does not exist");
        }
        else if (upToLayerId.equals(topLayerId)) {
            return badRequest("Layer " + upToLayerId + " is the top layer, which cannot be exported; create a new top layer first");
        }
        var exportRoot = config.getRoot();
        if (!Files.isDirectory(exportRoot) || !Files.isWritable(exportRoot)) {
            return badRequest("The export directory " + exportRoot + " does not exist or is not writable");
        }
        var requestedObjects = new ArrayList<RequestedObject>();
        if (!all) {
            var objectRoots = objectIds.stream().map(id -> new ObjectRoot(id, repositoryProvider.getObjectRootPath(id))).toList();
            var checks = selector.checkObjects(upToLayerId, objectRoots);
            var unknown = checks.stream().filter(check -> check.status() == ObjectStatus.UNKNOWN).map(ExportSelector.ObjectCheck::objectId).toList();
            var withoutFiles = checks.stream().filter(check -> check.status() == ObjectStatus.NO_FILES_UP_TO_LAYER)
                .map(ExportSelector.ObjectCheck::objectId).toList();
            if (!unknown.isEmpty() || !withoutFiles.isEmpty()) {
                return Response.status(Response.Status.BAD_REQUEST).type(MediaType.APPLICATION_JSON_TYPE).entity(new ExportBadRequestDto()
                    .message("Some objects do not exist, or have no files up to and including layer " + upToLayerId)
                    .unknownObjects(unknown)
                    .objectsWithoutFiles(withoutFiles)).build();
            }
            checks.forEach(check -> requestedObjects.add(new RequestedObject(check.objectId(), check.objectRootPath(), check.changedLater())));
        }
        var boundary = upToLayerId;
        var stateAt = layerIds.stream().filter(id -> id > boundary).findFirst()
            .map(id -> OffsetDateTime.ofInstant(Instant.ofEpochMilli(id), ZoneOffset.UTC))
            .orElseThrow(() -> new IllegalStateException("No layer after layer " + boundary));
        var result = exportReopenLock.call(() -> {
            // A layer can only leave the ARCHIVED state by a reopen, which cannot be registered while the lock is held
            var layersNotArchived = layerIds.stream()
                .filter(id -> id <= boundary)
                .filter(id -> layeredItemStore.getStagedLayerState(id).isPresent())
                .toList();
            return dao.createUnlessConflict(all, requestedObjects, boundary, stateAt, exportRoot, layersNotArchived);
        });
        if (result.unfinishedExport() != null) {
            return conflict(new ExportConflictDto()
                .message("Export job " + result.unfinishedExport().getId() + " is unfinished; wait for it to finish, or cancel it")
                .unfinishedExport(toDto(result.unfinishedExport(), false)));
        }
        if (!result.reopenJobs().isEmpty()) {
            return conflict(new ExportConflictDto()
                .message("Reopen jobs are pending or running; wait for them to finish")
                .reopenJobs(result.reopenJobs().stream().map(conversions::convert).toList()));
        }
        if (!result.layersNotArchived().isEmpty()) {
            return conflict(new ExportConflictDto()
                .message(
                    "Layers up to and including layer " + boundary + " are not ARCHIVED; close and rearchive them, or wait until their archiving "
                        + "has finished")
                .layersNotArchived(result.layersNotArchived()));
        }
        var job = result.job();
        log.info("Export job {} created: {}, up to layer {} (state at {}), directory {}", job.getId(),
            all ? "all objects" : requestedObjects.size() + " objects", boundary, stateAt, job.getDirectory());
        return Response.status(Response.Status.ACCEPTED).type(MediaType.APPLICATION_JSON_TYPE).entity(toDto(job, false)).build();
    }

    public Response list() {
        return Response.ok(dao.list().stream().map(job -> toDto(job, false)).toList()).build();
    }

    public Response get(UUID jobId) {
        return dao.find(jobId)
            .map(job -> Response.ok(toDto(job, true)))
            .orElseGet(() -> Response.status(Response.Status.NOT_FOUND))
            .build();
    }

    public Response cancel(UUID jobId) {
        var job = dao.cancel(jobId);
        if (job.isEmpty()) {
            return Response.status(Response.Status.NOT_FOUND).build();
        }
        if (job.get().getState() != ExportJob.State.CANCELLING) {
            return textResponse(Response.Status.CONFLICT, "Export job " + jobId + " has already finished (" + job.get().getState() + ")");
        }
        log.info("Cancellation of export job {} requested", jobId);
        return Response.status(Response.Status.ACCEPTED).type(MediaType.APPLICATION_JSON_TYPE).entity(toDto(job.get(), false)).build();
    }

    /*
     * A finished job does not change anymore, so its directory can be deleted before the job itself.
     */
    public Response delete(UUID jobId) throws IOException {
        var job = dao.find(jobId);
        if (job.isEmpty()) {
            return Response.status(Response.Status.NOT_FOUND).build();
        }
        if (job.get().isUnfinished()) {
            return textResponse(Response.Status.CONFLICT,
                "Export job " + jobId + " is " + job.get().getState() + "; only a job that is DONE, FAILED or CANCELLED can be deleted");
        }
        ExportJobDirectory.delete(job.get());
        if (!dao.deleteIfFinished(jobId)) {
            return textResponse(Response.Status.CONFLICT, "Export job " + jobId + " is unfinished");
        }
        log.info("Export job {} deleted", jobId);
        return Response.noContent().build();
    }

    private ExportJobDto toDto(ExportJob job, boolean withLayers) {
        var layers = dao.findLayers(job.getId());
        var dto = new ExportJobDto()
            .id(job.getId())
            .state(ExportJobDto.StateEnum.fromValue(job.getState().name()))
            .phase(job.getPhase() == null ? null : ExportJobDto.PhaseEnum.fromValue(job.getPhase().name()))
            .allObjects(job.isAllObjects())
            .objectCount(job.getObjectCount())
            .upToLayerId(job.getUpToLayerId())
            .stateAt(job.getStateAt())
            .storageRoot(job.getStorageRootPath().toString())
            .directoryExists(Files.isDirectory(job.getDirectoryPath()))
            .fileCount(job.getFileCount())
            .layerCount(job.getFileCount() == null ? null : layers.size())
            .layersDone(
                job.getFileCount() == null ? null : (int) layers.stream().filter(layer -> layer.getState() == ExportJobLayer.State.DONE).count())
            .warnings(job.getWarningList())
            .created(job.getCreated())
            .started(job.getStarted())
            .finished(job.getFinished())
            .message(job.getMessage());
        dto.setObjectsChangedLater(job.isAllObjects() ? null : dao.findObjectsChangedLater(job.getId()));
        dto.setLayers(withLayers ? layers.stream().map(ExportJobsHandler::toDto).toList() : null);
        return dto;
    }

    private static ExportJobLayerDto toDto(ExportJobLayer layer) {
        return new ExportJobLayerDto()
            .layerId(layer.getLayerId())
            .fileCount(layer.getFileCount())
            .state(ExportJobLayerDto.StateEnum.fromValue(layer.getState().name()))
            .message(layer.getMessage());
    }

    private static Response badRequest(String message) {
        return Response.status(Response.Status.BAD_REQUEST).type(MediaType.APPLICATION_JSON_TYPE).entity(new ExportBadRequestDto().message(message))
            .build();
    }

    private static Response conflict(ExportConflictDto conflict) {
        return Response.status(Response.Status.CONFLICT).type(MediaType.APPLICATION_JSON_TYPE).entity(conflict).build();
    }

    private static Response textResponse(Response.Status status, String message) {
        return Response.status(status).entity(message).type(MediaType.TEXT_PLAIN_TYPE).build();
    }
}
