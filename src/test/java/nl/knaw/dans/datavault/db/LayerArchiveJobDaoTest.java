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

import nl.knaw.dans.layerstore.Item;
import nl.knaw.dans.layerstore.ItemRecord;
import io.dropwizard.testing.junit5.DAOTestExtension;
import io.dropwizard.testing.junit5.DropwizardExtensionsSupport;
import nl.knaw.dans.datavault.core.LayerArchiveJob;
import nl.knaw.dans.datavault.core.LayerArchiveJob.Phase;
import nl.knaw.dans.datavault.core.LayerArchiveJob.Status;
import nl.knaw.dans.datavault.core.LayerArchiveJob.Type;
import org.hibernate.context.internal.ManagedSessionContext;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;

import javax.persistence.PersistenceException;
import java.time.OffsetDateTime;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@ExtendWith(DropwizardExtensionsSupport.class)
public class LayerArchiveJobDaoTest {
    public final DAOTestExtension daoTestRule = DAOTestExtension.newBuilder()
        .addEntityClass(LayerArchiveJob.class)
        .addEntityClass(ItemRecord.class)
        .setProperty("hibernate.dialect", UuidAsCharH2Dialect.class.getName())
        .build();

    private LayerArchiveJobDao dao;
    private LayerArchiveJobDao reopenDao;

    @BeforeEach
    public void setUp() {
        daoTestRule.getSessionFactory().getCurrentSession().beginTransaction();
        dao = new LayerArchiveJobDao(daoTestRule.getSessionFactory(), 2);
        reopenDao = new LayerArchiveJobDao(daoTestRule.getSessionFactory(), Type.REOPEN, 1);
        // Empty layers are not archived; give the layers of the tests an item
        for (long layerId = 1; layerId <= 3; layerId++) {
            daoTestRule.getSessionFactory().getCurrentSession()
                .persist(ItemRecord.builder().layerId(layerId).path("file-" + layerId).type(Item.Type.File).build());
        }
        // Committed, so that they are also visible to the sessions of other threads
        daoTestRule.getSessionFactory().getCurrentSession().getTransaction().commit();
        daoTestRule.getSessionFactory().getCurrentSession().beginTransaction();
    }

    @Test
    public void register_creates_pending_job() {
        var job = dao.register(1L, false);

        assertThat(job.getStatus()).isEqualTo(Status.PENDING);
        assertThat(job.getActiveLayerId()).isEqualTo(1L);
        assertThat(dao.find(job.getId())).get().satisfies(found -> {
            assertThat(found.getLayerId()).isEqualTo(1L);
            assertThat(found.getActiveLayerId()).isEqualTo(1L);
        });
    }

    @Test
    public void register_returns_existing_unfinished_job_for_same_layer() {
        var first = dao.register(1L, false);
        var second = dao.register(1L, false);

        assertThat(second.getId()).isEqualTo(first.getId());
        assertThat(dao.list()).hasSize(1);
    }

    @Test
    public void register_creates_new_job_when_previous_one_has_finished() {
        var first = dao.register(1L, false);
        dao.finish(first.getId(), Status.FAILED, "oops");

        var second = dao.register(1L, false);

        assertThat(second.getId()).isNotEqualTo(first.getId());
        assertThat(dao.find(first.getId())).get().extracting(LayerArchiveJob::getMessage).isEqualTo("oops");
    }

    @Test
    public void find_latest_by_layer_returns_empty_when_layer_has_no_jobs() {
        dao.register(2L, false);

        assertThat(dao.findLatestByLayer(1L)).isEmpty();
    }

    @Test
    public void find_latest_by_layer_selects_newest_job_including_unfinished_retry() {
        var failed = dao.register(1L, false);
        failed.setCreated(OffsetDateTime.parse("2024-01-01T00:00:00Z"));
        dao.finish(failed.getId(), Status.FAILED, "failed");
        var retry = dao.register(1L, false);
        retry.setCreated(OffsetDateTime.parse("2024-01-02T00:00:00Z"));
        var unrelated = dao.register(2L, false);
        unrelated.setCreated(OffsetDateTime.parse("2024-01-03T00:00:00Z"));

        var session = daoTestRule.getSessionFactory().getCurrentSession();
        session.flush();
        session.clear();

        assertThat(dao.findLatestByLayer(1L)).get().satisfies(job -> {
            assertThat(job.getId()).isEqualTo(retry.getId());
            assertThat(job.getStatus()).isEqualTo(Status.PENDING);
        });
        assertThat(dao.findLatestByLayer(2L)).get().extracting(LayerArchiveJob::getId).isEqualTo(unrelated.getId());
    }

    @Test
    public void find_latest_by_layer_breaks_creation_time_ties_by_descending_id() {
        var created = OffsetDateTime.parse("2024-01-01T00:00:00Z");
        var first = dao.register(1L, false);
        first.setCreated(created);
        dao.finish(first.getId(), Status.FAILED, "failed");
        var second = dao.register(1L, false);
        second.setCreated(created);
        var expectedId = first.getId().toString().compareTo(second.getId().toString()) > 0 ? first.getId() : second.getId();

        var session = daoTestRule.getSessionFactory().getCurrentSession();
        session.flush();
        session.clear();

        assertThat(dao.findLatestByLayer(1L)).get().extracting(LayerArchiveJob::getId).isEqualTo(expectedId);
    }

    @Test
    public void finish_clears_active_layer_id_for_success_and_failed() {
        var first = dao.register(1L, false);
        dao.finish(first.getId(), Status.SUCCESS, "done");

        var finishedSuccess = dao.find(first.getId()).orElseThrow();
        assertThat(finishedSuccess.getStatus()).isEqualTo(Status.SUCCESS);
        assertThat(finishedSuccess.getActiveLayerId()).isNull();

        var second = dao.register(1L, false);
        assertThat(second.getActiveLayerId()).isEqualTo(1L);
        dao.finish(second.getId(), Status.FAILED, "error");

        var finishedFailed = dao.find(second.getId()).orElseThrow();
        assertThat(finishedFailed.getStatus()).isEqualTo(Status.FAILED);
        assertThat(finishedFailed.getActiveLayerId()).isNull();
    }

    @Test
    public void nextInputs_claims_oldest_pending_jobs_up_to_the_parallelism_limit() {
        var j1 = dao.register(1L, false);
        var j2 = dao.register(2L, false);
        var j3 = dao.register(3L, false);

        var claimed = dao.nextInputs();

        assertThat(claimed).extracting(LayerArchiveJob::getId).containsExactly(j1.getId(), j2.getId());
        assertThat(dao.findByStatus(Status.RUNNING)).hasSize(2);
        assertThat(dao.nextInputs()).isEmpty();

        dao.finish(j1.getId(), Status.SUCCESS, null);

        assertThat(dao.nextInputs()).extracting(LayerArchiveJob::getId).containsExactly(j3.getId());
    }

    @Test
    public void nextInputs_counts_attempts_and_requeue_does_not() {
        var job = dao.register(1L, false);

        assertThat(dao.nextInputs()).singleElement().extracting(LayerArchiveJob::getAttempts).isEqualTo(1);
        dao.requeue(job.getId(), "moratorium");

        var requeued = dao.find(job.getId()).orElseThrow();
        assertThat(requeued.getStatus()).isEqualTo(Status.PENDING);
        assertThat(requeued.getActiveLayerId()).isEqualTo(1L);
        assertThat(requeued.getAttempts()).isZero();
        assertThat(requeued.getMessage()).isEqualTo("moratorium");
    }

    @Test
    public void requeue_maintains_active_layer_id() {
        var job = dao.register(1L, false);
        dao.nextInputs();

        var running = dao.find(job.getId()).orElseThrow();
        assertThat(running.getStatus()).isEqualTo(Status.RUNNING);
        assertThat(running.getActiveLayerId()).isEqualTo(1L);

        dao.requeue(job.getId(), "moratorium");

        var requeued = dao.find(job.getId()).orElseThrow();
        assertThat(requeued.getStatus()).isEqualTo(Status.PENDING);
        assertThat(requeued.getActiveLayerId()).isEqualTo(1L);
    }

    @Test
    public void resetInterruptedJobs_makes_running_jobs_pending_again() {
        dao.register(1L, false);
        dao.register(2L, false);
        dao.nextInputs();
        var done = dao.register(3L, false);
        dao.finish(done.getId(), Status.SUCCESS, null);

        dao.resetInterruptedJobs();

        assertThat(dao.findByStatus(Status.PENDING)).extracting(LayerArchiveJob::getLayerId).containsExactly(1L, 2L);
        assertThat(dao.findByStatus(Status.PENDING)).extracting(LayerArchiveJob::getActiveLayerId).containsExactly(1L, 2L);
        assertThat(dao.findByStatus(Status.RUNNING)).isEmpty();
    }

    @Test
    public void persisting_duplicate_active_jobs_for_same_layer_fails_unique_constraint() {
        var session = daoTestRule.getSessionFactory().getCurrentSession();

        var job1 = LayerArchiveJob.builder()
            .layerId(10L)
            .activeLayerId(10L)
            .created(OffsetDateTime.now())
            .status(Status.PENDING)
            .build();
        session.save(job1);
        session.flush();

        var job2 = LayerArchiveJob.builder()
            .layerId(10L)
            .activeLayerId(10L)
            .created(OffsetDateTime.now())
            .status(Status.PENDING)
            .build();
        session.save(job2);

        assertThatThrownBy(session::flush)
            .isInstanceOf(PersistenceException.class);
    }

    @Test
    public void multiple_finished_jobs_for_same_layer_can_coexist_with_null_active_layer_id() {
        var j1 = dao.register(1L, false);
        dao.finish(j1.getId(), Status.SUCCESS, "archived");

        var j2 = dao.register(1L, false);
        dao.finish(j2.getId(), Status.FAILED, "failed");

        var j3 = dao.register(1L, false);

        var session = daoTestRule.getSessionFactory().getCurrentSession();
        session.flush();

        var allJobs = dao.list();
        assertThat(allJobs).hasSize(3);
        assertThat(dao.find(j1.getId())).get().extracting(LayerArchiveJob::getActiveLayerId).isNull();
        assertThat(dao.find(j2.getId())).get().extracting(LayerArchiveJob::getActiveLayerId).isNull();
        assertThat(dao.find(j3.getId())).get().extracting(LayerArchiveJob::getActiveLayerId).isEqualTo(1L);

        var registeredAgain = dao.register(1L, true);
        assertThat(registeredAgain.getId()).isEqualTo(j3.getId());
        assertThat(registeredAgain.isOverwrite()).isTrue();
    }

    @Test
    public void register_creates_archive_job() {
        assertThat(dao.register(1L, false).getType()).isEqualTo(Type.ARCHIVE);
    }

    @Test
    public void registerReopen_creates_pending_reopen_job() {
        var job = reopenDao.registerReopen(1L);

        assertThat(job.getType()).isEqualTo(Type.REOPEN);
        assertThat(job.getStatus()).isEqualTo(Status.PENDING);
        assertThat(job.getActiveLayerId()).isEqualTo(1L);
        assertThat(job.getPhase()).isNull();
        assertThat(job.getRecallRequested()).isNull();
    }

    @Test
    public void registerReopen_returns_existing_unfinished_reopen_job_for_same_layer() {
        var first = reopenDao.registerReopen(1L);

        assertThat(reopenDao.registerReopen(1L).getId()).isEqualTo(first.getId());
        assertThat(dao.list()).hasSize(1);
    }

    @Test
    public void registerReopen_fails_while_layer_has_unfinished_archive_job() {
        dao.register(1L, false);

        assertThatThrownBy(() -> reopenDao.registerReopen(1L))
            .isInstanceOf(IllegalStateException.class)
            .hasMessageContaining("unfinished ARCHIVE job");
    }

    @Test
    public void register_fails_while_layer_has_unfinished_reopen_job() {
        reopenDao.registerReopen(1L);

        assertThatThrownBy(() -> dao.register(1L, true))
            .isInstanceOf(IllegalStateException.class)
            .hasMessageContaining("unfinished REOPEN job");
    }

    @Test
    public void register_succeeds_after_reopen_job_has_finished() {
        var reopen = reopenDao.registerReopen(1L);
        reopenDao.finish(reopen.getId(), Status.SUCCESS, null);

        assertThat(dao.register(1L, true).getType()).isEqualTo(Type.ARCHIVE);
    }

    @Test
    public void each_dao_only_hands_out_jobs_of_its_source_type() {
        var archiveJob = dao.register(1L, false);
        var reopenJob = reopenDao.registerReopen(2L);

        assertThat(dao.nextInputs()).extracting(LayerArchiveJob::getId).containsExactly(archiveJob.getId());
        assertThat(reopenDao.nextInputs()).extracting(LayerArchiveJob::getId).containsExactly(reopenJob.getId());
    }

    @Test
    public void parallelism_limit_is_per_source_type() {
        dao.register(1L, false);
        dao.register(2L, false);
        dao.nextInputs();
        var reopenJob = reopenDao.registerReopen(3L);
        reopenDao.registerReopen(4L);

        // Two archive jobs running do not keep the reopen DAO from handing out its single slot
        assertThat(reopenDao.nextInputs()).extracting(LayerArchiveJob::getId).containsExactly(reopenJob.getId());
        assertThat(reopenDao.nextInputs()).isEmpty();
    }

    @Test
    public void requeued_job_is_not_handed_out_before_not_before() {
        var job = reopenDao.registerReopen(1L);
        reopenDao.nextInputs();

        reopenDao.requeue(job.getId(), "waiting", OffsetDateTime.now().plusHours(1));

        assertThat(reopenDao.nextInputs()).isEmpty();
        assertThat(reopenDao.find(job.getId())).get().satisfies(found -> {
            assertThat(found.getStatus()).isEqualTo(Status.PENDING);
            assertThat(found.getMessage()).isEqualTo("waiting");
            assertThat(found.getAttempts()).isZero();
        });

        reopenDao.find(job.getId()).orElseThrow().setNotBefore(OffsetDateTime.now().minusSeconds(1));

        assertThat(reopenDao.nextInputs()).extracting(LayerArchiveJob::getId).containsExactly(job.getId());
    }

    @Test
    public void requeue_without_not_before_clears_it() {
        var job = reopenDao.registerReopen(1L);
        reopenDao.nextInputs();
        reopenDao.requeue(job.getId(), "waiting", OffsetDateTime.now().plusHours(1));
        reopenDao.find(job.getId()).orElseThrow().setNotBefore(OffsetDateTime.now().minusSeconds(1));
        reopenDao.nextInputs();

        reopenDao.requeue(job.getId(), "moratorium");

        assertThat(reopenDao.find(job.getId())).get().extracting(LayerArchiveJob::getNotBefore).isNull();
    }

    @Test
    public void recallRequested_puts_job_in_recalling_phase() {
        var job = reopenDao.registerReopen(1L);
        var when = OffsetDateTime.parse("2026-01-01T00:00:00Z");

        reopenDao.recallRequested(job.getId(), when);

        assertThat(reopenDao.find(job.getId())).get().satisfies(found -> {
            assertThat(found.getPhase()).isEqualTo(Phase.RECALLING);
            assertThat(found.getRecallRequested()).isEqualTo(when);
        });
    }

    @Test
    public void resetInterruptedJobs_only_resets_jobs_of_the_source_type() {
        dao.register(1L, false);
        dao.nextInputs();
        reopenDao.registerReopen(2L);
        reopenDao.nextInputs();

        reopenDao.resetInterruptedJobs();

        assertThat(dao.findByStatus(Status.PENDING)).extracting(LayerArchiveJob::getLayerId).containsExactly(2L);
        assertThat(dao.findByStatus(Status.RUNNING)).extracting(LayerArchiveJob::getLayerId).containsExactly(1L);
    }

    @Test
    public void starting_a_job_clears_not_before() {
        var job = reopenDao.registerReopen(1L);
        reopenDao.nextInputs();
        reopenDao.requeue(job.getId(), "waiting", OffsetDateTime.now().minusSeconds(1));

        assertThat(reopenDao.nextInputs()).singleElement().extracting(LayerArchiveJob::getNotBefore).isNull();

        reopenDao.finish(job.getId(), Status.SUCCESS, null);
        assertThat(reopenDao.find(job.getId())).get().extracting(LayerArchiveJob::getNotBefore).isNull();
    }

    @Test
    public void registering_fails_when_another_job_for_the_layer_is_registered_at_the_same_time() throws Exception {
        var sessionFactory = daoTestRule.getSessionFactory();
        // Not committed yet, so not visible to the other thread
        reopenDao.registerReopen(1L);

        var archiveRegistration = CompletableFuture.supplyAsync(() -> {
            try (var session = sessionFactory.openSession()) {
                ManagedSessionContext.bind(session);
                session.beginTransaction();
                try {
                    dao.register(1L, false);
                    return null;
                }
                catch (Exception e) {
                    return e;
                }
                finally {
                    session.getTransaction().rollback();
                    ManagedSessionContext.unbind(sessionFactory);
                }
            }
        });
        // Give the other thread the time to conclude that there is no unfinished job; it then waits for this transaction
        Thread.sleep(300);
        sessionFactory.getCurrentSession().getTransaction().commit();
        sessionFactory.getCurrentSession().beginTransaction();

        assertThat(archiveRegistration.get(10, TimeUnit.SECONDS))
            .isInstanceOf(IllegalStateException.class)
            .hasMessageContaining("registered at the same time");
    }

    @AfterEach
    public void tearDown() {
        daoTestRule.getSessionFactory().getCurrentSession().getTransaction().rollback();
    }

    @Test
    public void register_should_refuse_an_empty_layer() {
        daoTestRule.getSessionFactory().getCurrentSession()
            .persist(ItemRecord.builder().layerId(4L).path("").type(Item.Type.Directory).build());

        assertThatThrownBy(() -> dao.register(4L, true))
            .isInstanceOf(IllegalStateException.class)
            .hasMessageContaining("contains no items")
            .hasMessageContaining("layer delete-empty 4");
        assertThat(dao.list()).isEmpty();
    }

    @Test
    public void is_layer_empty_should_only_count_items_other_than_the_root() {
        daoTestRule.getSessionFactory().getCurrentSession()
            .persist(ItemRecord.builder().layerId(4L).path("").type(Item.Type.Directory).build());

        assertThat(dao.isLayerEmpty(1L)).isFalse();
        assertThat(dao.isLayerEmpty(4L)).isTrue();
        assertThat(dao.isLayerEmpty(5L)).isTrue();
    }

    @Test
    public void find_unfinished_should_find_the_unfinished_job_of_any_type() {
        var archiveJob = dao.register(1L, false);
        var reopenJob = reopenDao.registerReopen(2L);
        dao.finish(reopenJob.getId(), Status.SUCCESS, null);

        assertThat(reopenDao.findUnfinished(1L)).contains(archiveJob);
        assertThat(dao.findUnfinished(2L)).isEmpty();
        assertThat(dao.findUnfinished(3L)).isEmpty();
    }
}
