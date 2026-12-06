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
import nl.knaw.dans.datavault.core.ExportJob;
import nl.knaw.dans.datavault.core.ExportJob.Phase;
import nl.knaw.dans.datavault.core.ExportJob.State;
import nl.knaw.dans.datavault.core.ExportJobLayer;
import nl.knaw.dans.datavault.core.ExportJobObject;
import nl.knaw.dans.datavault.core.ExportReopenLock;
import nl.knaw.dans.datavault.core.LayerArchiveJob;
import nl.knaw.dans.lib.util.pollingtaskexec.TaskSource;
import org.hibernate.SessionFactory;

import java.nio.file.Path;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

/**
 * Persists {@link ExportJob}s, with their {@link ExportJobLayer}s and {@link ExportJobObject}s. As a {@link TaskSource}, it hands out the oldest
 * unfinished job, including one that was started or being cancelled when the service stopped, so that it is resumed.
 * <p>
 * The public methods declare their own {@link UnitOfWork}, so the DAO must be created with a {@code UnitOfWorkAwareProxyFactory}. Public methods do
 * not call each other, so that they are not nested.
 */
public class ExportJobDao extends AbstractDAO<ExportJob> implements TaskSource<ExportJob> {

    public ExportJobDao(SessionFactory sessionFactory) {
        super(sessionFactory);
    }

    /**
     * An object to export.
     *
     * @param objectId       the id of the object
     * @param objectRootPath the root path of the object, relative to the storage root
     * @param changedLater   whether the object has changes in layers newer than the last layer of the export
     */
    public record RequestedObject(String objectId, String objectRootPath, boolean changedLater) {
    }

    /**
     * The result of {@link #createUnlessConflict}: either the new job, or what prevented its creation.
     *
     * @param job               the new job; null if it was not created
     * @param unfinishedExport  the unfinished export job that prevented the creation; null if there is none
     * @param reopenJobs        the pending or running reopen jobs that prevented the creation; empty if there are none
     * @param layersNotArchived the layers that are not ARCHIVED and prevented the creation; empty if there are none
     */
    public record CreateResult(ExportJob job, ExportJob unfinishedExport, List<LayerArchiveJob> reopenJobs, List<Long> layersNotArchived) {
        public boolean created() {
            return job != null;
        }
    }

    /**
     * Creates an export job, unless another export job is unfinished, a reopen job is pending or running, or a layer up to and including upToLayerId
     * is not ARCHIVED, which is checked in that order. The checks and the creation are done in one unit of work. To keep a reopen job from being
     * registered in between, the caller must also hold the lock that the registration of reopen jobs takes (see {@link ExportReopenLock}).
     *
     * @param allObjects        whether all objects are exported
     * @param objects           the objects to export; empty if all objects are exported
     * @param upToLayerId       the newest layer to take into account
     * @param stateAt           the creation time of the layer after upToLayerId
     * @param exportRoot        the directory under which the job's directory is created
     * @param layersNotArchived the layers up to and including upToLayerId that are not ARCHIVED, as determined by the caller while holding the lock
     * @return the result
     */
    @UnitOfWork
    public synchronized CreateResult createUnlessConflict(boolean allObjects, List<RequestedObject> objects, long upToLayerId, OffsetDateTime stateAt,
        Path exportRoot, List<Long> layersNotArchived) {
        var unfinished = queryUnfinished();
        if (unfinished.isPresent()) {
            return new CreateResult(null, unfinished.get(), List.of(), List.of());
        }
        var reopenJobs = currentSession()
            .createQuery("from layer_archive_job where type = :type and status in (:statuses) order by created", LayerArchiveJob.class)
            .setParameter("type", LayerArchiveJob.Type.REOPEN)
            .setParameterList("statuses", List.of(LayerArchiveJob.Status.PENDING, LayerArchiveJob.Status.RUNNING))
            .getResultList();
        if (!reopenJobs.isEmpty()) {
            return new CreateResult(null, null, reopenJobs, List.of());
        }
        if (!layersNotArchived.isEmpty()) {
            return new CreateResult(null, null, List.of(), layersNotArchived);
        }
        var job = new ExportJob();
        job.setState(State.PENDING);
        job.setAllObjects(allObjects);
        job.setObjectCount(allObjects ? null : (long) objects.size());
        job.setUpToLayerId(upToLayerId);
        job.setStateAt(stateAt);
        job.setCreated(OffsetDateTime.now(ZoneOffset.UTC));
        // The id is generated when the job is persisted; the directory is derived from it
        job.setDirectory("");
        persist(job);
        job.setDirectory(exportRoot.resolve(job.getId().toString()).toString());
        for (var object : objects) {
            currentSession().persist(new ExportJobObject(job.getId(), object.objectId(), object.objectRootPath(), object.changedLater()));
        }
        return new CreateResult(job, null, List.of(), List.of());
    }

    @UnitOfWork
    public Optional<ExportJob> find(UUID id) {
        return Optional.ofNullable(get(id));
    }

    /**
     * Returns all jobs, newest first.
     *
     * @return the jobs
     */
    @UnitOfWork
    public List<ExportJob> list() {
        return currentSession()
            .createQuery("from ExportJob order by created desc", ExportJob.class)
            .getResultList();
    }

    /**
     * Returns the unfinished (PENDING, RUNNING or CANCELLING) job, if there is one.
     *
     * @return the unfinished job
     */
    @UnitOfWork
    public Optional<ExportJob> findUnfinished() {
        return queryUnfinished();
    }

    private Optional<ExportJob> queryUnfinished() {
        return currentSession()
            .createQuery("from ExportJob where state in (:states) order by created", ExportJob.class)
            .setParameterList("states", ExportJob.UNFINISHED)
            .setMaxResults(1)
            .uniqueResultOptional();
    }

    @Override
    @UnitOfWork
    public Optional<ExportJob> nextInput() {
        return queryUnfinished();
    }

    /**
     * Returns the layers of the job, ordered by layer id.
     *
     * @param jobId the id of the job
     * @return the layers; empty if the selection has not been done yet
     */
    @UnitOfWork
    public List<ExportJobLayer> findLayers(UUID jobId) {
        return currentSession()
            .createQuery("from ExportJobLayer where jobId = :jobId order by layerId", ExportJobLayer.class)
            .setParameter("jobId", jobId)
            .getResultList();
    }

    /**
     * Returns the requested objects of the job, in the order of their ids.
     *
     * @param jobId the id of the job
     * @return the objects; empty if the job exports all objects
     */
    @UnitOfWork
    public List<ExportJobObject> findObjects(UUID jobId) {
        return currentSession()
            .createQuery("from ExportJobObject where jobId = :jobId order by objectId", ExportJobObject.class)
            .setParameter("jobId", jobId)
            .getResultList();
    }

    /**
     * Returns the ids of the requested objects that have changes in layers newer than the last layer of the job.
     *
     * @param jobId the id of the job
     * @return the object ids, in alphabetical order
     */
    @UnitOfWork
    public List<String> findObjectsChangedLater(UUID jobId) {
        return currentSession()
            .createQuery("select objectId from ExportJobObject where jobId = :jobId and changedLater = true order by objectId", String.class)
            .setParameter("jobId", jobId)
            .getResultList();
    }

    /**
     * Returns the state of the job.
     *
     * @param id the id of the job
     * @return the state
     * @throws IllegalArgumentException if there is no such job
     */
    @UnitOfWork
    public State getState(UUID id) {
        return getExisting(id).getState();
    }

    /**
     * Marks a PENDING job as RUNNING. A job in another state is returned unchanged.
     *
     * @param id the id of the job
     * @return the job
     */
    @UnitOfWork
    public synchronized ExportJob start(UUID id) {
        var job = getExisting(id);
        if (job.getState() == State.PENDING) {
            job.setState(State.RUNNING);
            job.setStarted(OffsetDateTime.now(ZoneOffset.UTC));
        }
        return job;
    }

    @UnitOfWork
    public void setPhase(UUID id, Phase phase) {
        getExisting(id).setPhase(phase);
    }

    /**
     * Records the result of the selection: the number of files per layer, replacing an earlier result for the job.
     *
     * @param id                the id of the job
     * @param fileCountsByLayer the number of files to extract per layer
     */
    @UnitOfWork
    public void saveSelection(UUID id, Map<Long, Long> fileCountsByLayer) {
        var job = getExisting(id);
        currentSession().createQuery("delete from ExportJobLayer where jobId = :jobId")
            .setParameter("jobId", id)
            .executeUpdate();
        fileCountsByLayer.forEach((layerId, fileCount) -> currentSession().persist(new ExportJobLayer(id, layerId, fileCount)));
        job.setFileCount(fileCountsByLayer.values().stream().mapToLong(Long::longValue).sum());
    }

    /**
     * Records the state of a layer of the job.
     *
     * @param id      the id of the job
     * @param layerId the id of the layer
     * @param state   the new state
     * @param message a message; may be null
     */
    @UnitOfWork
    public void setLayerState(UUID id, long layerId, ExportJobLayer.State state, String message) {
        var layer = getExistingLayer(id, layerId);
        layer.setState(state);
        layer.setMessage(message);
    }

    /**
     * Records that the recall of the archive of a layer of the job was requested.
     */
    @UnitOfWork
    public void layerRecallRequested(UUID id, long layerId, OffsetDateTime when) {
        var layer = getExistingLayer(id, layerId);
        layer.setState(ExportJobLayer.State.RECALLING);
        layer.setRecallRequested(when);
        layer.setMessage(null);
    }

    @UnitOfWork
    public void addWarnings(UUID id, List<String> warnings) {
        if (warnings.isEmpty()) {
            return;
        }
        var job = getExisting(id);
        var all = new ArrayList<>(job.getWarningList());
        all.addAll(warnings);
        job.setWarningList(all);
    }

    /**
     * Finishes the job, unless it is being cancelled and the new state is not CANCELLED: a job that is being cancelled can only become CANCELLED.
     *
     * @param id      the id of the job
     * @param state   the final state: DONE, FAILED or CANCELLED
     * @param message a message; may be null
     * @return the state of the job afterward
     */
    @UnitOfWork
    public synchronized State finish(UUID id, State state, String message) {
        if (ExportJob.UNFINISHED.contains(state)) {
            throw new IllegalArgumentException("Not a final state: " + state);
        }
        var job = getExisting(id);
        if (job.getState() == State.CANCELLING && state != State.CANCELLED) {
            return job.getState();
        }
        job.setState(state);
        job.setPhase(null);
        job.setFinished(OffsetDateTime.now(ZoneOffset.UTC));
        job.setMessage(message);
        return state;
    }

    /**
     * Requests the cancellation of a PENDING or RUNNING job, by making it CANCELLING. A job in another state is returned unchanged.
     *
     * @param id the id of the job
     * @return the job; empty if there is no such job
     */
    @UnitOfWork
    public synchronized Optional<ExportJob> cancel(UUID id) {
        var job = get(id);
        if (job == null) {
            return Optional.empty();
        }
        if (job.getState() == State.PENDING || job.getState() == State.RUNNING) {
            job.setState(State.CANCELLING);
            job.setMessage("Cancellation requested");
        }
        return Optional.of(job);
    }

    /**
     * Deletes a finished job with its layers and objects. The caller deletes the directory of the job first.
     *
     * @param id the id of the job
     * @return whether the job was deleted; false if it is unfinished
     * @throws IllegalArgumentException if there is no such job
     */
    @UnitOfWork
    public synchronized boolean deleteIfFinished(UUID id) {
        var job = getExisting(id);
        if (job.isUnfinished()) {
            return false;
        }
        currentSession().createQuery("delete from ExportJobLayer where jobId = :jobId").setParameter("jobId", id).executeUpdate();
        currentSession().createQuery("delete from ExportJobObject where jobId = :jobId").setParameter("jobId", id).executeUpdate();
        currentSession().remove(job);
        return true;
    }

    private ExportJob getExisting(UUID id) {
        var job = get(id);
        if (job == null) {
            throw new IllegalArgumentException("No export job with id " + id);
        }
        return job;
    }

    private ExportJobLayer getExistingLayer(UUID id, long layerId) {
        return currentSession()
            .createQuery("from ExportJobLayer where jobId = :jobId and layerId = :layerId", ExportJobLayer.class)
            .setParameter("jobId", id)
            .setParameter("layerId", layerId)
            .uniqueResultOptional()
            .orElseThrow(() -> new IllegalArgumentException("Export job " + id + " has no layer " + layerId));
    }
}
