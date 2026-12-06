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
import nl.knaw.dans.datavault.api.ExportRequestDto;
import nl.knaw.dans.datavault.api.PurgeConflictDto;
import nl.knaw.dans.datavault.api.PurgeRequestDto;
import nl.knaw.dans.datavault.core.PurgeCheck.Problem;
import nl.knaw.dans.datavault.core.PurgeJob;
import nl.knaw.dans.datavault.core.RepositoryProvider;
import nl.knaw.dans.datavault.db.PurgeJobDao;
import org.mapstruct.factory.Mappers;

import javax.validation.constraints.NotNull;
import javax.ws.rs.NotFoundException;
import javax.ws.rs.core.MediaType;
import javax.ws.rs.core.Response;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.NoSuchElementException;
import java.util.Optional;
import java.util.UUID;

@AllArgsConstructor
@Slf4j
public class OcflApiResource implements OcflApi {
    private final Conversions conversions = Mappers.getMapper(Conversions.class);
    private final RepositoryProvider ocflRepositoryProvider;
    private final PurgeJobDao purgeJobDao;
    private final boolean purgeEnabled;
    private final ExportJobsHandler exportJobsHandler;

    @Override
    public Response ocflExportJobsPost(ExportRequestDto exportRequestDto) {
        try {
            return exportJobsHandler.create(exportRequestDto);
        }
        catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    @Override
    public Response ocflExportJobsGet() {
        return exportJobsHandler.list();
    }

    @Override
    public Response ocflExportJobsJobIdGet(UUID jobId) {
        return exportJobsHandler.get(jobId);
    }

    @Override
    public Response ocflExportJobsJobIdCancelPost(UUID jobId) {
        return exportJobsHandler.cancel(jobId);
    }

    @Override
    public Response ocflExportJobsJobIdDelete(UUID jobId) {
        try {
            return exportJobsHandler.delete(jobId);
        }
        catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /*
     * Not a unit of work as a whole: the repository provider and the DAO declare their own. The checks are repeated by the purge job.
     */
    @Override
    public Response ocflObjectsIdPurgePost(String id, PurgeRequestDto purgeRequestDto) {
        if (!purgeEnabled) {
            return textResponse(Response.Status.FORBIDDEN, "Purging objects is disabled in the configuration of the service");
        }
        if (purgeRequestDto == null || purgeRequestDto.getReason() == null || purgeRequestDto.getReason().isBlank()) {
            return textResponse(Response.Status.BAD_REQUEST, "A reason is required");
        }
        var check = ocflRepositoryProvider.checkPurge(id);
        if (check.problem() == Problem.NOT_FOUND) {
            return textResponse(Response.Status.NOT_FOUND, check.describe(id));
        }
        if (check.problem() == Problem.NOT_BLOCKED) {
            return conflict(new PurgeConflictDto().message(check.describe(id)));
        }
        var unfinished = purgeJobDao.findUnfinishedByObjectId(id);
        if (unfinished.isPresent()) {
            return conflict(unfinishedJobConflict(unfinished.get()));
        }
        if (check.problem() == Problem.LAYERS_NOT_OPEN) {
            return conflict(new PurgeConflictDto().message(check.describe(id)).layersNotOpen(check.layers()));
        }
        var result = purgeJobDao.createUnlessUnfinished(id, ocflRepositoryProvider.getObjectRootPath(id), purgeRequestDto.getReason());
        if (!result.created()) {
            return conflict(unfinishedJobConflict(result.job()));
        }
        log.info("Purge job {} created for object {} (layers {}); reason: {}", result.job().getId(), id, check.layers(), purgeRequestDto.getReason());
        return Response.status(Response.Status.ACCEPTED).entity(conversions.convert(result.job())).build();
    }

    @Override
    public Response ocflObjectsIdPurgeJobsGet(String id) {
        return Response.ok(purgeJobDao.findByObjectId(id).stream().map(conversions::convert).toList()).build();
    }

    @Override
    public Response ocflPurgeJobsJobIdGet(UUID jobId) {
        return purgeJobDao.find(jobId)
            .map(job -> Response.ok(conversions.convert(job)))
            .orElseGet(() -> Response.status(Response.Status.NOT_FOUND))
            .build();
    }

    private PurgeConflictDto unfinishedJobConflict(PurgeJob job) {
        return new PurgeConflictDto()
            .message("There is already an unfinished purge job for object " + job.getObjectId() + ": " + job.getId())
            .unfinishedJob(conversions.convert(job));
    }

    private static Response conflict(PurgeConflictDto conflict) {
        return Response.status(Response.Status.CONFLICT).entity(conflict).type(MediaType.APPLICATION_JSON_TYPE).build();
    }

    private static Response textResponse(Response.Status status, String message) {
        return Response.status(status).entity(message).type(MediaType.TEXT_PLAIN_TYPE).build();
    }

    @UnitOfWork
    @Override
    public Response ocflObjectsGet(Integer limit, Integer offset, Boolean blocked, Boolean ingested) {
        var result = ocflRepositoryProvider.listObjectIds(limit, offset, blocked, ingested);

        return Response.ok(result).build();
    }

    @UnitOfWork
    @Override
    public Response ocflObjectsIdBlockedGet(String id) {
        return ocflRepositoryProvider.isObjectBlocked(id)
            .map(Response::ok)
            .orElseGet(() -> Response.status(Response.Status.NOT_FOUND))
            .build();
    }

    @UnitOfWork
    @Override
    public Response ocflObjectsIdBlockedPut(String id) {
        return ocflRepositoryProvider.blockObject(id)
            .map(ignored -> Response.noContent())
            .orElseGet(() -> Response.status(Response.Status.NOT_FOUND))
            .build();
    }

    @UnitOfWork
    @Override
    public Response ocflObjectsIdBlockedDelete(String id) {
        return ocflRepositoryProvider.clearObjectBlock(id)
            .map(ignored -> Response.noContent())
            .orElseGet(() -> Response.status(Response.Status.NOT_FOUND))
            .build();
    }

    @UnitOfWork
    @Override
    public Response ocflObjectsIdDetailsGet(String id) {
        return ocflRepositoryProvider.describeObject(id)
            .map(Response::ok)
            .orElseGet(() -> Response.status(Response.Status.NOT_FOUND))
            .build();
    }

    @UnitOfWork
    @Override
    public Response ocflObjectsIdVersionsNrDetailsGet(String id, String nr) {
        var versionNumber = validateAndFormatVersionNumber(nr);

        if (versionNumber.isEmpty() && !VersionNumbers.isLatest(nr)) {
            return Response.status(Response.Status.BAD_REQUEST).entity("Invalid version number").build();
        }

        return ocflRepositoryProvider.getVersionDetails(id, versionNumber.orElse(null))
            .map(Response::ok)
            .orElseGet(() -> Response.status(Response.Status.NOT_FOUND))
            .build();
    }

    @UnitOfWork
    @Override
    public Response ocflObjectsIdVersionsNrFilesGet(String id, String nr) {
        var versionNumber = validateAndFormatVersionNumber(nr);

        if (versionNumber.isEmpty() && !VersionNumbers.isLatest(nr)) {
            return Response.status(Response.Status.BAD_REQUEST).entity("Invalid version number").build();
        }

        return ocflRepositoryProvider.listFiles(id, versionNumber.orElse(null))
            .map(Response::ok)
            .orElseGet(() -> Response.status(Response.Status.NOT_FOUND))
            .build();
    }

    @UnitOfWork
    @Override
    public Response ocflObjectsIdExtensionFilesGet(@NotNull String id) {
        try {
            var files = ocflRepositoryProvider.listExtensionFiles(id);
            return Response.ok(files).build();
        }
        catch (NoSuchElementException e) {
            throw new NotFoundException(e.getMessage());
        }
    }

    @UnitOfWork
    @Override
    public Response ocflObjectsIdExtensionFileGet(@NotNull String id, @NotNull String path) {
        try {
            var is = ocflRepositoryProvider.getExtensionFile(id, path);
            return Response.ok(is, MediaType.APPLICATION_OCTET_STREAM).build();
        }
        catch (NoSuchElementException e) {
            throw new NotFoundException(e.getMessage());
        }
    }

    private Optional<String> validateAndFormatVersionNumber(String nr) {
        return VersionNumbers.isLatest(nr) ? Optional.empty() : VersionNumbers.toOcflFormat(nr);
    }
}
