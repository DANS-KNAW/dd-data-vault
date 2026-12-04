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
package nl.knaw.dans.datavault.db;

import io.dropwizard.hibernate.AbstractDAO;
import io.dropwizard.hibernate.UnitOfWork;
import nl.knaw.dans.datavault.core.PurgeJob;
import nl.knaw.dans.datavault.core.PurgeJob.Result;
import nl.knaw.dans.lib.util.pollingtaskexec.TaskSource;
import org.hibernate.SessionFactory;

import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.Collection;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

/**
 * Persists {@link PurgeJob}s. As a {@link TaskSource}, it hands out the oldest unfinished job, including a job that was started but interrupted by a
 * restart, so that it is resumed.
 * <p>
 * The public methods declare their own {@link UnitOfWork}, so the DAO must be created with a {@code UnitOfWorkAwareProxyFactory}. This makes it
 * usable from inside and outside other units of work, for example from the API resources and from the purge job, which must record its status in
 * units of work of its own.
 */
public class PurgeJobDao extends AbstractDAO<PurgeJob> implements TaskSource<PurgeJob> {

    public PurgeJobDao(SessionFactory sessionFactory) {
        super(sessionFactory);
    }

    /**
     * The result of {@link #createUnlessUnfinished(String, String, String)}.
     *
     * @param job     the new job, or the unfinished job that already existed
     * @param created whether the job was created
     */
    public record CreateResult(PurgeJob job, boolean created) {
    }

    /**
     * Creates a purge job for the object, unless there is already an unfinished one.
     *
     * @param objectId       the id of the object to purge
     * @param objectRootPath the root path of the object, relative to the storage root
     * @param reason         why the object is purged
     * @return the new job, or the existing unfinished job
     */
    @UnitOfWork
    public synchronized CreateResult createUnlessUnfinished(String objectId, String objectRootPath, String reason) {
        var unfinished = queryUnfinishedByObjectId(objectId);
        if (unfinished.isPresent()) {
            return new CreateResult(unfinished.get(), false);
        }
        var job = new PurgeJob();
        job.setObjectId(objectId);
        job.setObjectRootPath(objectRootPath);
        job.setReason(reason);
        job.setCreated(OffsetDateTime.now(ZoneOffset.UTC));
        return new CreateResult(persist(job), true);
    }

    @UnitOfWork
    public Optional<PurgeJob> find(UUID id) {
        return Optional.ofNullable(get(id));
    }

    @UnitOfWork
    public Optional<PurgeJob> findUnfinishedByObjectId(String objectId) {
        return queryUnfinishedByObjectId(objectId);
    }

    /*
     * Public methods do not call each other, so that they can be wrapped in units of work without nesting them.
     */
    private Optional<PurgeJob> queryUnfinishedByObjectId(String objectId) {
        return currentSession()
            .createQuery("from PurgeJob where objectId = :objectId and finished is null order by created", PurgeJob.class)
            .setParameter("objectId", objectId)
            .setMaxResults(1)
            .uniqueResultOptional();
    }

    /**
     * Returns the jobs for the object, newest first.
     *
     * @param objectId the id of the object
     * @return the jobs; empty if there are none
     */
    @UnitOfWork
    public List<PurgeJob> findByObjectId(String objectId) {
        return currentSession()
            .createQuery("from PurgeJob where objectId = :objectId order by created desc", PurgeJob.class)
            .setParameter("objectId", objectId)
            .getResultList();
    }

    @Override
    @UnitOfWork
    public synchronized Optional<PurgeJob> nextInput() {
        return currentSession()
            .createQuery("from PurgeJob where finished is null order by created", PurgeJob.class)
            .setMaxResults(1)
            .uniqueResultOptional();
    }

    /**
     * Marks the job as started.
     *
     * @param id the id of the job
     * @return the job
     * @throws IllegalArgumentException if there is no such job
     */
    @UnitOfWork
    public PurgeJob start(UUID id) {
        var job = getExisting(id);
        job.setStarted(OffsetDateTime.now(ZoneOffset.UTC));
        return persist(job);
    }

    @UnitOfWork
    public PurgeJob finish(UUID id, Result result, String message, Collection<Long> layersToRearchive, Collection<Long> emptyLayers) {
        var job = getExisting(id);
        job.setFinished(OffsetDateTime.now(ZoneOffset.UTC));
        job.setResult(result);
        job.setMessage(message);
        job.setLayersToRearchive(PurgeJob.formatLayerIds(layersToRearchive));
        job.setEmptyLayers(PurgeJob.formatLayerIds(emptyLayers));
        return persist(job);
    }

    /**
     * Returns the root paths of the objects whose latest purge job is unfinished or has failed. Such a purge may have deleted some of the object's
     * files from storage while its changes to the database were rolled back; the job, or a new purge of the object, removes the rest.
     *
     * @return the root paths
     */
    @UnitOfWork
    public List<String> findRootPathsOfIncompletePurges() {
        return currentSession()
            .createQuery("""
                select distinct j.objectRootPath from PurgeJob j
                where j.objectRootPath is not null
                and (j.result is null or j.result = :failed)
                and j.created = (select max(j2.created) from PurgeJob j2 where j2.objectId = j.objectId)""", String.class)
            .setParameter("failed", Result.FAILED)
            .getResultList();
    }

    /**
     * Returns which of the given layers are empty, that is: contain no items other than the root directory.
     *
     * @param layerIds the ids of the layers
     * @return the ids of the empty layers, in the order given
     */
    @UnitOfWork
    public List<Long> findEmptyLayers(Collection<Long> layerIds) {
        if (layerIds.isEmpty()) {
            return List.of();
        }
        var nonEmpty = currentSession()
            .createQuery("select distinct r.layerId from listing_record r where r.layerId in (:layerIds) and r.path <> ''", Long.class)
            .setParameterList("layerIds", layerIds)
            .getResultList();
        return layerIds.stream().filter(id -> !nonEmpty.contains(id)).toList();
    }

    private PurgeJob getExisting(UUID id) {
        var job = get(id);
        if (job == null) {
            throw new IllegalArgumentException("No purge job with id " + id);
        }
        return job;
    }
}
