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

import io.dropwizard.testing.junit5.DAOTestExtension;
import io.dropwizard.testing.junit5.DropwizardExtensionsSupport;
import nl.knaw.dans.datavault.core.ExportJob;
import nl.knaw.dans.datavault.core.ExportJob.Phase;
import nl.knaw.dans.datavault.core.ExportJob.State;
import nl.knaw.dans.datavault.core.ExportJobLayer;
import nl.knaw.dans.datavault.core.ExportJobObject;
import nl.knaw.dans.datavault.core.LayerArchiveJob;
import nl.knaw.dans.datavault.db.ExportJobDao.RequestedObject;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;

import java.nio.file.Path;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;

@ExtendWith(DropwizardExtensionsSupport.class)
public class ExportJobDaoTest {
    private static final Path EXPORT_ROOT = Path.of("/data/export");
    private static final OffsetDateTime STATE_AT = OffsetDateTime.of(2026, 12, 1, 0, 0, 0, 0, ZoneOffset.UTC);

    private final DAOTestExtension db = DAOTestExtension.newBuilder()
        .addEntityClass(ExportJob.class)
        .addEntityClass(ExportJobLayer.class)
        .addEntityClass(ExportJobObject.class)
        .addEntityClass(LayerArchiveJob.class)
        .setProperty("hibernate.dialect", UuidAsCharH2Dialect.class.getName())
        .build();

    private ExportJobDao dao;

    @BeforeEach
    public void setUp() {
        db.getSessionFactory().getCurrentSession().beginTransaction();
        dao = new ExportJobDao(db.getSessionFactory());
    }

    private ExportJob createAll() {
        return dao.createUnlessConflict(true, List.of(), 5L, STATE_AT, EXPORT_ROOT, List.of()).job();
    }

    @Test
    public void create_should_store_the_job_with_its_objects_and_a_directory_named_after_it() {
        var result = dao.createUnlessConflict(false, List.of(new RequestedObject("o1", "root/o1", false), new RequestedObject("o2", "root/o2", true)),
            5L, STATE_AT, EXPORT_ROOT, List.of());

        assertThat(result.created()).isTrue();
        var job = result.job();
        assertThat(job.getState()).isEqualTo(State.PENDING);
        assertThat(job.isAllObjects()).isFalse();
        assertThat(job.getObjectCount()).isEqualTo(2L);
        assertThat(job.getUpToLayerId()).isEqualTo(5L);
        assertThat(job.getStateAt()).isEqualTo(STATE_AT);
        assertThat(job.getDirectoryPath()).isEqualTo(EXPORT_ROOT.resolve(job.getId().toString()));
        assertThat(job.getStorageRootPath()).isEqualTo(EXPORT_ROOT.resolve(job.getId().toString()).resolve("root"));
        assertThat(dao.findObjects(job.getId())).extracting(ExportJobObject::getObjectRootPath).containsExactly("root/o1", "root/o2");
        assertThat(dao.findObjectsChangedLater(job.getId())).containsExactly("o2");
    }

    @Test
    public void create_should_refuse_while_another_export_is_unfinished() {
        var first = createAll();

        var second = dao.createUnlessConflict(true, List.of(), 5L, STATE_AT, EXPORT_ROOT, List.of());

        assertThat(second.created()).isFalse();
        assertThat(second.unfinishedExport().getId()).isEqualTo(first.getId());
    }

    @Test
    public void create_should_be_possible_again_after_the_export_finished() {
        var first = createAll();
        dao.finish(first.getId(), State.FAILED, "failed");

        assertThat(dao.createUnlessConflict(true, List.of(), 5L, STATE_AT, EXPORT_ROOT, List.of()).created()).isTrue();
    }

    @Test
    public void create_should_refuse_while_a_reopen_job_is_pending_or_running_but_not_for_archive_jobs() {
        var archiveJob = LayerArchiveJob.builder().layerId(1L).activeLayerId(1L).type(LayerArchiveJob.Type.ARCHIVE)
            .status(LayerArchiveJob.Status.RUNNING).created(OffsetDateTime.now()).build();
        var finishedReopenJob = LayerArchiveJob.builder().layerId(2L).type(LayerArchiveJob.Type.REOPEN)
            .status(LayerArchiveJob.Status.SUCCESS).created(OffsetDateTime.now()).build();
        db.getSessionFactory().getCurrentSession().persist(archiveJob);
        db.getSessionFactory().getCurrentSession().persist(finishedReopenJob);
        assertThat(dao.createUnlessConflict(true, List.of(), 5L, STATE_AT, EXPORT_ROOT, List.of()).created()).isTrue();

        var otherDao = new ExportJobDao(db.getSessionFactory());
        dao.finish(otherDao.findUnfinished().orElseThrow().getId(), State.DONE, null);
        var reopenJob = LayerArchiveJob.builder().layerId(3L).activeLayerId(3L).type(LayerArchiveJob.Type.REOPEN)
            .status(LayerArchiveJob.Status.PENDING).created(OffsetDateTime.now()).build();
        db.getSessionFactory().getCurrentSession().persist(reopenJob);

        var result = dao.createUnlessConflict(true, List.of(), 5L, STATE_AT, EXPORT_ROOT, List.of());

        assertThat(result.created()).isFalse();
        assertThat(result.reopenJobs()).extracting(LayerArchiveJob::getLayerId).containsExactly(3L);
    }

    @Test
    public void create_should_refuse_if_layers_are_not_archived_after_checking_for_an_unfinished_export() {
        var result = dao.createUnlessConflict(true, List.of(), 5L, STATE_AT, EXPORT_ROOT, List.of(3L, 4L));

        assertThat(result.created()).isFalse();
        assertThat(result.layersNotArchived()).containsExactly(3L, 4L);
        assertThat(dao.list()).isEmpty();

        var job = createAll();
        var second = dao.createUnlessConflict(true, List.of(), 5L, STATE_AT, EXPORT_ROOT, List.of(3L));
        assertThat(second.unfinishedExport().getId()).isEqualTo(job.getId());
        assertThat(second.layersNotArchived()).isEmpty();
    }

    @Test
    public void next_input_should_be_the_unfinished_job_also_when_running_or_cancelling() {
        assertThat(dao.nextInput()).isEmpty();
        var job = createAll();
        assertThat(dao.nextInput()).map(ExportJob::getId).contains(job.getId());

        dao.start(job.getId());
        assertThat(dao.getState(job.getId())).isEqualTo(State.RUNNING);
        assertThat(dao.nextInput()).map(ExportJob::getId).contains(job.getId());

        dao.cancel(job.getId());
        assertThat(dao.nextInput()).map(ExportJob::getId).contains(job.getId());

        dao.finish(job.getId(), State.CANCELLED, null);
        assertThat(dao.nextInput()).isEmpty();
    }

    @Test
    public void start_should_not_change_a_cancelling_job() {
        var job = createAll();
        dao.cancel(job.getId());

        assertThat(dao.start(job.getId()).getState()).isEqualTo(State.CANCELLING);
        assertThat(job.getStarted()).isNull();
    }

    @Test
    public void cancel_should_only_change_pending_and_running_jobs() {
        var job = createAll();

        assertThat(dao.cancel(job.getId())).map(ExportJob::getState).contains(State.CANCELLING);
        assertThat(dao.cancel(job.getId())).map(ExportJob::getState).contains(State.CANCELLING);
        dao.finish(job.getId(), State.CANCELLED, null);
        assertThat(dao.cancel(job.getId())).map(ExportJob::getState).contains(State.CANCELLED);
        assertThat(dao.cancel(UUID.randomUUID())).isEmpty();
    }

    @Test
    public void finish_should_not_overwrite_a_cancellation_except_with_cancelled() {
        var job = createAll();
        dao.start(job.getId());
        dao.cancel(job.getId());

        assertThat(dao.finish(job.getId(), State.DONE, "done")).isEqualTo(State.CANCELLING);
        assertThat(dao.finish(job.getId(), State.FAILED, "failed")).isEqualTo(State.CANCELLING);
        assertThat(dao.finish(job.getId(), State.CANCELLED, "cancelled")).isEqualTo(State.CANCELLED);
        assertThat(job.getFinished()).isNotNull();
        assertThatIllegalArgumentException().isThrownBy(() -> dao.finish(job.getId(), State.RUNNING, null));
    }

    @Test
    public void save_selection_should_replace_the_layers_and_count_the_files() {
        var job = createAll();
        dao.saveSelection(job.getId(), new TreeMap<>(Map.of(1L, 10L, 2L, 5L)));
        dao.saveSelection(job.getId(), new TreeMap<>(Map.of(2L, 3L, 4L, 7L)));
        db.getSessionFactory().getCurrentSession().flush();

        assertThat(dao.findLayers(job.getId())).extracting(ExportJobLayer::getLayerId).containsExactly(2L, 4L);
        assertThat(dao.findLayers(job.getId())).extracting(ExportJobLayer::getState).containsOnly(ExportJobLayer.State.PENDING);
        assertThat(dao.find(job.getId()).orElseThrow().getFileCount()).isEqualTo(10L);
    }

    @Test
    public void layer_updates_should_be_recorded() {
        var job = createAll();
        dao.setPhase(job.getId(), Phase.FETCHING);
        dao.saveSelection(job.getId(), new TreeMap<>(Map.of(1L, 10L, 2L, 5L)));
        var when = OffsetDateTime.now(ZoneOffset.UTC);

        dao.layerRecallRequested(job.getId(), 1L, when);
        dao.setLayerState(job.getId(), 2L, ExportJobLayer.State.FAILED, "broken");

        var layers = dao.findLayers(job.getId());
        assertThat(layers.get(0).getState()).isEqualTo(ExportJobLayer.State.RECALLING);
        assertThat(layers.get(0).getRecallRequested()).isEqualTo(when);
        assertThat(layers.get(1).getState()).isEqualTo(ExportJobLayer.State.FAILED);
        assertThat(layers.get(1).getMessage()).isEqualTo("broken");
        assertThat(job.getPhase()).isEqualTo(Phase.FETCHING);
        assertThatIllegalArgumentException().isThrownBy(() -> dao.setLayerState(job.getId(), 3L, ExportJobLayer.State.DONE, null));
    }

    @Test
    public void warnings_should_be_appended() {
        var job = createAll();
        dao.addWarnings(job.getId(), List.of("w1"));
        dao.addWarnings(job.getId(), List.of());
        dao.addWarnings(job.getId(), List.of("w2", "w3"));

        assertThat(job.getWarningList()).containsExactly("w1", "w2", "w3");
    }

    @Test
    public void delete_should_only_delete_finished_jobs_with_their_layers_and_objects() {
        var job = dao.createUnlessConflict(false, List.of(new RequestedObject("o1", "root/o1", false)), 5L, STATE_AT, EXPORT_ROOT, List.of()).job();
        dao.saveSelection(job.getId(), new TreeMap<>(Map.of(1L, 10L)));

        assertThat(dao.deleteIfFinished(job.getId())).isFalse();
        dao.finish(job.getId(), State.DONE, null);
        assertThat(dao.deleteIfFinished(job.getId())).isTrue();

        assertThat(dao.find(job.getId())).isEmpty();
        assertThat(dao.findLayers(job.getId())).isEmpty();
        assertThat(dao.findObjects(job.getId())).isEmpty();
    }

    @Test
    public void list_should_return_the_newest_first() {
        var first = createAll();
        dao.finish(first.getId(), State.DONE, null);
        var second = createAll();

        assertThat(dao.list()).extracting(ExportJob::getId).containsExactly(second.getId(), first.getId());
    }
}
