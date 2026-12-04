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
import nl.knaw.dans.datavault.core.PurgeJob;
import nl.knaw.dans.datavault.core.PurgeJob.Result;
import nl.knaw.dans.layerstore.Item;
import nl.knaw.dans.layerstore.ItemRecord;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

@ExtendWith(DropwizardExtensionsSupport.class)
public class PurgeJobDaoTest {
    private final DAOTestExtension db = DAOTestExtension.newBuilder()
        .addEntityClass(PurgeJob.class)
        .addEntityClass(ItemRecord.class)
        .setProperty("hibernate.dialect", UuidAsCharH2Dialect.class.getName())
        .build();

    private PurgeJobDao dao;

    @BeforeEach
    public void setUp() {
        db.getSessionFactory().getCurrentSession().beginTransaction();
        dao = new PurgeJobDao(db.getSessionFactory());
    }

    @Test
    public void create_should_return_the_unfinished_job_instead_of_creating_a_second_one() {
        var first = dao.createUnlessUnfinished("o1", "root/o1", "reason 1");
        var second = dao.createUnlessUnfinished("o1", "root/o1", "reason 2");

        assertThat(first.created()).isTrue();
        assertThat(second.created()).isFalse();
        assertThat(second.job().getId()).isEqualTo(first.job().getId());
        assertThat(dao.findUnfinishedByObjectId("o1")).map(PurgeJob::getId).contains(first.job().getId());
    }

    @Test
    public void create_should_create_a_new_job_after_the_previous_one_finished() {
        var first = dao.createUnlessUnfinished("o1", "root/o1", "reason").job();
        dao.finish(first.getId(), Result.FAILED, "failed", List.of(), List.of());

        var second = dao.createUnlessUnfinished("o1", "root/o1", "reason");

        assertThat(second.created()).isTrue();
        assertThat(dao.findByObjectId("o1")).extracting(PurgeJob::getId).containsExactly(second.job().getId(), first.getId());
        assertThat(dao.findByObjectId("other")).isEmpty();
    }

    @Test
    public void next_input_should_be_the_oldest_unfinished_job() {
        var first = dao.createUnlessUnfinished("o1", "root/o1", "reason").job();
        var second = dao.createUnlessUnfinished("o2", "root/o2", "reason").job();

        assertThat(dao.nextInput()).map(PurgeJob::getId).contains(first.getId());
        dao.start(first.getId());
        assertThat(dao.nextInput()).map(PurgeJob::getId).contains(first.getId());
        dao.finish(first.getId(), Result.SUCCESS, "done", List.of(1L, 2L), List.of(3L));
        assertThat(dao.nextInput()).map(PurgeJob::getId).contains(second.getId());
    }

    @Test
    public void finish_should_record_the_result_and_the_layers() {
        var job = dao.createUnlessUnfinished("o1", "root/o1", "reason").job();

        dao.start(job.getId());
        dao.finish(job.getId(), Result.SUCCESS, "done", List.of(1L, 2L), List.of(3L));

        var finished = dao.find(job.getId()).orElseThrow();
        assertThat(finished.getStarted()).isNotNull();
        assertThat(finished.getFinished()).isNotNull();
        assertThat(finished.getResult()).isEqualTo(Result.SUCCESS);
        assertThat(finished.getLayersToRearchiveList()).containsExactly(1L, 2L);
        assertThat(finished.getEmptyLayersList()).containsExactly(3L);
    }

    @Test
    public void find_root_paths_of_incomplete_purges_should_return_the_objects_whose_latest_job_is_unfinished_or_failed() {
        dao.createUnlessUnfinished("o1", "root/o1", "unfinished");
        var failed = dao.createUnlessUnfinished("o2", "root/o2", "failed").job();
        dao.finish(failed.getId(), Result.FAILED, "error", List.of(), List.of());
        var succeeded = dao.createUnlessUnfinished("o3", "root/o3", "succeeded").job();
        dao.finish(succeeded.getId(), Result.SUCCESS, "done", List.of(), List.of());
        var failedFirst = dao.createUnlessUnfinished("o4", "root/o4", "failed first").job();
        dao.finish(failedFirst.getId(), Result.FAILED, "error", List.of(), List.of());
        var retried = dao.createUnlessUnfinished("o4", "root/o4", "retried").job();
        dao.finish(retried.getId(), Result.SUCCESS, "done", List.of(), List.of());

        assertThat(dao.findRootPathsOfIncompletePurges()).containsExactlyInAnyOrder("root/o1", "root/o2");
    }

    @Test
    public void find_empty_layers_should_return_layers_with_only_the_root() {
        var session = db.getSessionFactory().getCurrentSession();
        session.persist(ItemRecord.builder().layerId(1L).path("").type(Item.Type.Directory).build());
        session.persist(ItemRecord.builder().layerId(1L).path("a").type(Item.Type.Directory).build());
        session.persist(ItemRecord.builder().layerId(2L).path("").type(Item.Type.Directory).build());

        assertThat(dao.findEmptyLayers(List.of(1L, 2L, 3L))).containsExactly(2L, 3L);
        assertThat(dao.findEmptyLayers(List.of())).isEmpty();
    }
}
