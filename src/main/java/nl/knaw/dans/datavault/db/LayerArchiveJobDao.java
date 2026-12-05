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
import nl.knaw.dans.datavault.core.LayerArchiveJob;
import nl.knaw.dans.datavault.core.LayerArchiveJob.Phase;
import nl.knaw.dans.datavault.core.LayerArchiveJob.Status;
import nl.knaw.dans.datavault.core.LayerArchiveJob.Type;
import nl.knaw.dans.lib.util.pollingtaskexec.TaskSource;
import org.hibernate.SessionFactory;
import org.hibernate.exception.ConstraintViolationException;
import org.hibernate.query.Query;

import javax.persistence.PersistenceException;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

/**
 * Persists {@link LayerArchiveJob}s of all types. As a {@link TaskSource}, an instance only hands out jobs of its source type, so that each type of
 * job can have its own polling task executor and its own limit on the number of jobs running in parallel.
 * <p>
 * The public methods declare their own {@link UnitOfWork}, so the DAO must be created with a {@code UnitOfWorkAwareProxyFactory}. This makes it
 * usable from inside and outside other units of work, for example from the API resources and from long-running worker threads that must not hold a
 * database connection.
 */
public class LayerArchiveJobDao extends AbstractDAO<LayerArchiveJob> implements TaskSource<LayerArchiveJob> {
    private final Type sourceType;
    private final int maxParallelJobs;

    public LayerArchiveJobDao(SessionFactory sessionFactory, int maxParallelJobs) {
        this(sessionFactory, Type.ARCHIVE, maxParallelJobs);
    }

    public LayerArchiveJobDao(SessionFactory sessionFactory, Type sourceType, int maxParallelJobs) {
        super(sessionFactory);
        this.sourceType = sourceType;
        this.maxParallelJobs = maxParallelJobs;
    }

    /**
     * Registers an archive job for the layer, unless there is already an unfinished one. If there is one, it will overwrite an existing archive when
     * either request asked for that.
     *
     * @param layerId   the layer to archive
     * @param overwrite whether an existing archive must be overwritten
     * @return the new or already existing unfinished job
     * @throws IllegalStateException if the layer has an unfinished job of another type, if another job for the layer is registered at the same time,
     *                               or if the layer contains no items (see {@link #isLayerEmpty(long)})
     */
    @UnitOfWork
    public synchronized LayerArchiveJob register(long layerId, boolean overwrite) {
        if (layerIsEmpty(layerId)) {
            throw new IllegalStateException(emptyLayerMessage(layerId));
        }
        var active = findActive(layerId);
        if (active.isPresent()) {
            var job = checkType(active.get(), Type.ARCHIVE);
            job.setOverwrite(job.isOverwrite() || overwrite);
            return job;
        }
        return persistActive(LayerArchiveJob.builder()
            .layerId(layerId)
            .activeLayerId(layerId)
            .type(Type.ARCHIVE)
            .overwrite(overwrite)
            .created(OffsetDateTime.now())
            .status(Status.PENDING)
            .build());
    }

    /**
     * Registers a reopen job for the layer, unless there is already an unfinished one.
     *
     * @param layerId the layer to reopen
     * @return the new or already existing unfinished job
     * @throws IllegalStateException if the layer has an unfinished job of another type, or if another job for the layer is registered at the same
     *                               time
     */
    @UnitOfWork
    public synchronized LayerArchiveJob registerReopen(long layerId) {
        var active = findActive(layerId);
        if (active.isPresent()) {
            return checkType(active.get(), Type.REOPEN);
        }
        return persistActive(LayerArchiveJob.builder()
            .layerId(layerId)
            .activeLayerId(layerId)
            .type(Type.REOPEN)
            .created(OffsetDateTime.now())
            .status(Status.PENDING)
            .build());
    }

    /**
     * Persists a new unfinished job. Locking cannot prevent that another job for the same layer is registered at the same time: there is an instance
     * per type of job, and the unit of work is committed after the method has returned. The unique activeLayerId makes one of the registrations fail;
     * flushing makes that happen here, rather than when the unit of work is committed.
     */
    private LayerArchiveJob persistActive(LayerArchiveJob job) {
        try {
            persist(job);
            currentSession().flush();
            return job;
        }
        catch (PersistenceException e) {
            if (e instanceof ConstraintViolationException || e.getCause() instanceof ConstraintViolationException) {
                throw new IllegalStateException("Another job for layer %d was registered at the same time".formatted(job.getLayerId()), e);
            }
            throw e;
        }
    }

    private static LayerArchiveJob checkType(LayerArchiveJob activeJob, Type expectedType) {
        if (activeJob.getType() != expectedType) {
            throw new IllegalStateException(
                "Layer %d already has an unfinished %s job (%s)".formatted(activeJob.getLayerId(), activeJob.getType(), activeJob.getId()));
        }
        return activeJob;
    }

    /**
     * Whether the layer contains no items: it has no records other than the one of the root directory, as after a purge that removed everything else
     * from it. Such a layer must not be archived, as its archive would have no content; it can be deleted instead.
     *
     * @param layerId the layer
     * @return true if the layer has no records other than the root directory (or no records at all)
     */
    @UnitOfWork
    public boolean isLayerEmpty(long layerId) {
        return layerIsEmpty(layerId);
    }

    /**
     * The reason why an empty layer is not archived, for messages to the user.
     *
     * @param layerId the layer
     * @return the message
     */
    public static String emptyLayerMessage(long layerId) {
        return "Layer %d contains no items, so its archive would have no content; delete it instead (DELETE /layers/%d, or 'layer delete-empty %d')"
            .formatted(layerId, layerId, layerId);
    }

    /**
     * Finds the unfinished (PENDING or RUNNING) job of any type for the layer.
     *
     * @param layerId the layer
     * @return the unfinished job, if there is one
     */
    @UnitOfWork
    public Optional<LayerArchiveJob> findUnfinished(long layerId) {
        return findActive(layerId);
    }

    private boolean layerIsEmpty(long layerId) {
        return currentSession()
            .createQuery("select count(r) from listing_record r where r.layerId = :layerId and r.path <> ''", Long.class)
            .setParameter("layerId", layerId)
            .getSingleResult() == 0;
    }

    @UnitOfWork
    public Optional<LayerArchiveJob> find(UUID id) {
        return Optional.ofNullable(get(id));
    }

    /**
     * Finds the most recently created job for a layer, using the job ID to break timestamp ties.
     */
    @UnitOfWork
    public Optional<LayerArchiveJob> findLatestByLayer(long layerId) {
        var criteria = currentSession().getCriteriaBuilder();
        var query = criteria.createQuery(LayerArchiveJob.class);
        var root = query.from(LayerArchiveJob.class);
        query.where(criteria.equal(root.get("layerId"), layerId));
        query.orderBy(criteria.desc(root.get("created")), criteria.desc(root.get("id")));
        return currentSession().createQuery(query).setMaxResults(1).uniqueResultOptional();
    }

    @UnitOfWork
    public List<LayerArchiveJob> findByStatus(Status status) {
        return jobsByStatus(status).getResultList();
    }

    @UnitOfWork
    public List<LayerArchiveJob> list() {
        return jobsByStatus(null).getResultList();
    }

    @Override
    @UnitOfWork
    public synchronized Optional<LayerArchiveJob> nextInput() {
        return claim(1).stream().findFirst();
    }

    @Override
    @UnitOfWork
    public synchronized List<LayerArchiveJob> nextInputs() {
        return claim(Integer.MAX_VALUE);
    }

    /**
     * Marks the oldest pending jobs of the source type that are due as RUNNING, so that at most maxParallelJobs jobs of that type are running (or
     * waiting for a worker thread) at any time.
     */
    private List<LayerArchiveJob> claim(int limit) {
        var criteria = currentSession().getCriteriaBuilder();
        var countQuery = criteria.createQuery(Long.class);
        var countRoot = countQuery.from(LayerArchiveJob.class);
        countQuery.select(criteria.count(countRoot)).where(
            criteria.equal(countRoot.get("status"), Status.RUNNING),
            criteria.equal(countRoot.get("type"), sourceType));
        var running = currentSession().createQuery(countQuery).getSingleResult();
        var free = (int) Math.min(limit, Math.max(0, maxParallelJobs - running));
        if (free == 0) {
            return List.of();
        }
        var query = criteria.createQuery(LayerArchiveJob.class);
        var root = query.from(LayerArchiveJob.class);
        query.where(
            criteria.equal(root.get("status"), Status.PENDING),
            criteria.equal(root.get("type"), sourceType),
            criteria.or(criteria.isNull(root.get("notBefore")), criteria.lessThanOrEqualTo(root.get("notBefore"), OffsetDateTime.now())));
        query.orderBy(criteria.asc(root.get("created")));
        var jobs = currentSession().createQuery(query).setMaxResults(free).getResultList();
        for (var job : jobs) {
            job.setStatus(Status.RUNNING);
            job.setStarted(OffsetDateTime.now());
            job.setNotBefore(null);
            job.setAttempts(job.getAttempts() + 1);
        }
        return jobs;
    }

    @UnitOfWork
    public void finish(UUID id, Status status, String message) {
        var job = get(id);
        job.setStatus(status);
        job.setActiveLayerId(null);
        job.setFinished(OffsetDateTime.now());
        job.setMessage(message);
    }

    /**
     * Puts a running job back to PENDING without counting the attempt.
     */
    @UnitOfWork
    public void requeue(UUID id, String message) {
        requeue(id, message, null);
    }

    /**
     * Puts a running job back to PENDING without counting the attempt, so that it is not started again before the given time.
     *
     * @param notBefore the earliest time at which the job may be started again; null for as soon as possible
     */
    @UnitOfWork
    public void requeue(UUID id, String message, OffsetDateTime notBefore) {
        var job = get(id);
        job.setStatus(Status.PENDING);
        job.setStarted(null);
        job.setAttempts(Math.max(0, job.getAttempts() - 1));
        job.setMessage(message);
        job.setNotBefore(notBefore);
    }

    /**
     * Records the phase a job has entered.
     */
    @UnitOfWork
    public void setPhase(UUID id, Phase phase) {
        get(id).setPhase(phase);
    }

    /**
     * Records that the recall of the layer's archive was requested, which puts the job in the RECALLING phase.
     */
    @UnitOfWork
    public void recallRequested(UUID id, OffsetDateTime when) {
        var job = get(id);
        job.setPhase(Phase.RECALLING);
        job.setRecallRequested(when);
    }

    /**
     * Resets jobs of the source type that were RUNNING when the service stopped to PENDING, so that the polling task executor picks them up again.
     * Must be called at startup, before the executor is started.
     */
    @UnitOfWork
    public synchronized void resetInterruptedJobs() {
        jobsByStatus(Status.RUNNING).getResultList().stream().filter(job -> job.getType() == sourceType).forEach(job -> {
            job.setStatus(Status.PENDING);
            job.setStarted(null);
            job.setMessage("Interrupted by a restart of the service");
        });
    }

    private Optional<LayerArchiveJob> findActive(long layerId) {
        var criteria = currentSession().getCriteriaBuilder();
        var query = criteria.createQuery(LayerArchiveJob.class);
        var root = query.from(LayerArchiveJob.class);
        query.where(criteria.equal(root.get("activeLayerId"), layerId));
        return currentSession().createQuery(query).uniqueResultOptional();
    }

    private Query<LayerArchiveJob> jobsByStatus(Status status) {
        var criteria = currentSession().getCriteriaBuilder();
        var query = criteria.createQuery(LayerArchiveJob.class);
        var root = query.from(LayerArchiveJob.class);
        if (status != null) {
            query.where(criteria.equal(root.get("status"), status));
        }
        query.orderBy(criteria.asc(root.get("created")));
        return currentSession().createQuery(query);
    }
}
