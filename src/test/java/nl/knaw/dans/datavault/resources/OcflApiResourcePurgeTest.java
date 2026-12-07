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

import nl.knaw.dans.datavault.api.PurgeConflictDto;
import nl.knaw.dans.datavault.api.PurgeJobDto;
import nl.knaw.dans.datavault.api.PurgeRequestDto;
import nl.knaw.dans.datavault.core.PurgeCheck;
import nl.knaw.dans.datavault.core.PurgeJob;
import nl.knaw.dans.datavault.core.RepositoryProvider;
import nl.knaw.dans.datavault.db.PurgeJobDao;
import nl.knaw.dans.datavault.db.PurgeJobDao.CreateResult;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.OffsetDateTime;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

public class OcflApiResourcePurgeTest {
    private static final String OBJECT_ID = "urn:nbn:o1";

    private RepositoryProvider repositoryProvider;
    private PurgeJobDao purgeJobDao;
    private OcflApiResource resource;

    @BeforeEach
    public void setUp() {
        repositoryProvider = mock(RepositoryProvider.class);
        purgeJobDao = mock(PurgeJobDao.class);
        resource = new OcflApiResource(repositoryProvider, purgeJobDao, true, null);
    }

    @Test
    public void purge_should_be_refused_with_403_if_disabled() {
        resource = new OcflApiResource(repositoryProvider, purgeJobDao, false, null);

        var response = resource.ocflObjectsIdPurgePost(OBJECT_ID, new PurgeRequestDto().reason("reason"));

        assertThat(response.getStatus()).isEqualTo(403);
        verifyNoInteractions(repositoryProvider, purgeJobDao);
    }

    @Test
    public void purge_should_be_refused_with_400_if_the_reason_is_missing_or_blank() {
        assertThat(resource.ocflObjectsIdPurgePost(OBJECT_ID, null).getStatus()).isEqualTo(400);
        assertThat(resource.ocflObjectsIdPurgePost(OBJECT_ID, new PurgeRequestDto()).getStatus()).isEqualTo(400);
        assertThat(resource.ocflObjectsIdPurgePost(OBJECT_ID, new PurgeRequestDto().reason(" \n")).getStatus()).isEqualTo(400);
        verifyNoInteractions(repositoryProvider, purgeJobDao);
    }

    @Test
    public void purge_should_be_refused_with_404_if_the_object_does_not_exist() {
        when(repositoryProvider.checkPurge(OBJECT_ID)).thenReturn(PurgeCheck.notFound());

        var response = resource.ocflObjectsIdPurgePost(OBJECT_ID, new PurgeRequestDto().reason("reason"));

        assertThat(response.getStatus()).isEqualTo(404);
        verifyNoInteractions(purgeJobDao);
    }

    @Test
    public void purge_should_be_refused_with_409_if_the_object_is_not_blocked() {
        when(repositoryProvider.checkPurge(OBJECT_ID)).thenReturn(PurgeCheck.notBlocked());

        var response = resource.ocflObjectsIdPurgePost(OBJECT_ID, new PurgeRequestDto().reason("reason"));

        assertThat(response.getStatus()).isEqualTo(409);
        assertThat(((PurgeConflictDto) response.getEntity()).getMessage()).contains("not blocked").contains("ocfl block-object " + OBJECT_ID);
        verifyNoInteractions(purgeJobDao);
    }

    @Test
    public void purge_should_be_refused_with_409_and_the_job_if_there_is_an_unfinished_job() {
        when(repositoryProvider.checkPurge(OBJECT_ID)).thenReturn(PurgeCheck.layersNotOpen(List.of(1L)));
        var unfinished = job();
        when(purgeJobDao.findUnfinishedByObjectId(OBJECT_ID)).thenReturn(Optional.of(unfinished));

        var response = resource.ocflObjectsIdPurgePost(OBJECT_ID, new PurgeRequestDto().reason("reason"));

        assertThat(response.getStatus()).isEqualTo(409);
        var conflict = (PurgeConflictDto) response.getEntity();
        assertThat(conflict.getUnfinishedJob().getId()).isEqualTo(unfinished.getId());
        assertThat(conflict.getLayersNotOpen()).isEmpty();
        verify(purgeJobDao, never()).createUnlessUnfinished(anyString(), anyString(), anyString());
    }

    @Test
    public void purge_should_be_refused_with_409_and_the_layers_if_not_every_layer_is_open() {
        when(repositoryProvider.checkPurge(OBJECT_ID)).thenReturn(PurgeCheck.layersNotOpen(List.of(1L, 3L)));
        when(purgeJobDao.findUnfinishedByObjectId(OBJECT_ID)).thenReturn(Optional.empty());

        var response = resource.ocflObjectsIdPurgePost(OBJECT_ID, new PurgeRequestDto().reason("reason"));

        assertThat(response.getStatus()).isEqualTo(409);
        assertThat(((PurgeConflictDto) response.getEntity()).getLayersNotOpen()).containsExactly(1L, 3L);
        verify(purgeJobDao, never()).createUnlessUnfinished(anyString(), anyString(), anyString());
    }

    @Test
    public void purge_should_create_a_job_and_return_202() {
        when(repositoryProvider.checkPurge(OBJECT_ID)).thenReturn(PurgeCheck.ok(List.of(1L, 2L)));
        when(purgeJobDao.findUnfinishedByObjectId(OBJECT_ID)).thenReturn(Optional.empty());
        var job = job();
        when(repositoryProvider.getObjectRootPath(OBJECT_ID)).thenReturn("root/path");
        when(purgeJobDao.createUnlessUnfinished(OBJECT_ID, "root/path", "reason")).thenReturn(new CreateResult(job, true));

        var response = resource.ocflObjectsIdPurgePost(OBJECT_ID, new PurgeRequestDto().reason("reason"));

        assertThat(response.getStatus()).isEqualTo(202);
        var dto = (PurgeJobDto) response.getEntity();
        assertThat(dto.getId()).isEqualTo(job.getId());
        assertThat(dto.getObjectId()).isEqualTo(OBJECT_ID);
        assertThat(dto.getResult()).isNull();
    }

    @Test
    public void purge_job_should_be_returned_with_its_layer_lists() {
        var job = job();
        job.setResult(PurgeJob.Result.SUCCESS);
        job.setLayersToRearchive("1,2");
        job.setEmptyLayers("3");
        when(purgeJobDao.find(job.getId())).thenReturn(Optional.of(job));

        var response = resource.ocflPurgeJobsJobIdGet(job.getId());

        assertThat(response.getStatus()).isEqualTo(200);
        var dto = (PurgeJobDto) response.getEntity();
        assertThat(dto.getResult()).isEqualTo(PurgeJobDto.ResultEnum.SUCCESS);
        assertThat(dto.getLayersToRearchive()).containsExactly(1L, 2L);
        assertThat(dto.getEmptyLayers()).containsExactly(3L);
    }

    @Test
    public void unknown_purge_job_should_give_404() {
        when(purgeJobDao.find(any())).thenReturn(Optional.empty());

        assertThat(resource.ocflPurgeJobsJobIdGet(UUID.randomUUID()).getStatus()).isEqualTo(404);
    }

    @Test
    public void purge_jobs_of_an_object_should_be_returned_as_a_list() {
        when(purgeJobDao.findByObjectId(OBJECT_ID)).thenReturn(List.of(job(), job()));

        var response = resource.ocflObjectsIdPurgeJobsGet(OBJECT_ID);

        assertThat(response.getStatus()).isEqualTo(200);
        assertThat((List<?>) response.getEntity()).hasSize(2);
    }

    private static PurgeJob job() {
        var job = new PurgeJob();
        job.setId(UUID.randomUUID());
        job.setObjectId(OBJECT_ID);
        job.setReason("reason");
        job.setCreated(OffsetDateTime.now());
        return job;
    }
}
