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

import io.dropwizard.jackson.Jackson;
import nl.knaw.dans.datavault.core.ExportJob;
import nl.knaw.dans.datavault.core.ExportReopenLock;
import nl.knaw.dans.datavault.core.ImportPurgeGate;
import nl.knaw.dans.datavault.LayerStatusJsonMixin;
import nl.knaw.dans.datavault.api.LayerJobDto;
import nl.knaw.dans.datavault.api.LayerStatusDto;
import nl.knaw.dans.datavault.core.LayerArchiveJob;
import nl.knaw.dans.datavault.core.MoratoriumException;
import nl.knaw.dans.datavault.core.LayerArchiveJob.Phase;
import nl.knaw.dans.datavault.core.LayerArchiveJob.Type;
import nl.knaw.dans.datavault.db.ExportJobDao;
import nl.knaw.dans.datavault.db.LayerArchiveJobDao;
import nl.knaw.dans.layerstore.LayerState;
import nl.knaw.dans.layerstore.LayeredItemStore;
import org.junit.jupiter.api.Test;

import javax.ws.rs.core.Response;
import java.io.IOException;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class LayersApiResourceTest {
    private static final long ID = 42L;
    private static final UUID JOB_ID = UUID.randomUUID();
    private final LayeredItemStore store = mock(LayeredItemStore.class);
    private final LayerArchiveJobDao jobs = mock(LayerArchiveJobDao.class);
    private final LayerArchiveJobDao reopenJobs = mock(LayerArchiveJobDao.class);
    private final ExportJobDao exportJobs = mock(ExportJobDao.class);
    private final LayersApiResource resource = new LayersApiResource(store, jobs, reopenJobs, new ImportPurgeGate(), exportJobs,
        new ExportReopenLock());

    @Test
    public void id_returns_open_and_closed_status_with_size() throws Exception {
        for (var state : new LayerState[] { LayerState.OPEN, LayerState.CLOSED }) {
            when(store.getLayerState(ID)).thenReturn(state);
            when(store.getLayerSizeInBytes(ID)).thenReturn(123L);
            when(jobs.findLatestByLayer(ID)).thenReturn(Optional.empty());

            var response = resource.layersIdGet(ID);
            assertStatus(response, 200, state.name(), 123L, null);
        }
    }

    @Test
    public void top_and_create_return_status_for_the_returned_layer_id() throws Exception {
        when(store.getTopLayerId()).thenReturn(ID);
        when(store.newTopLayer()).thenReturn(ID);
        when(store.getLayerState(ID)).thenReturn(LayerState.OPEN);
        when(store.getLayerSizeInBytes(ID)).thenReturn(12L);
        when(jobs.findLatestByLayer(ID)).thenReturn(Optional.of(job(LayerArchiveJob.Status.FAILED, "archive failed")));

        assertStatus(resource.layersTopGet(), 200, "OPEN", 12L, "archive failed");
        assertStatus(resource.layersPost(), 201, "OPEN", 12L, "archive failed");
        verify(store, times(2)).getTopLayerId();
        verify(store).newTopLayer();
    }

    @Test
    public void latest_failed_job_message_is_returned_but_other_outcomes_are_suppressed() throws Exception {
        when(store.getLayerState(ID)).thenReturn(LayerState.CLOSED);
        when(store.getLayerSizeInBytes(ID)).thenReturn(99L);
        when(jobs.findLatestByLayer(ID)).thenReturn(Optional.of(job(LayerArchiveJob.Status.FAILED, "failure")));
        assertStatus(resource.layersIdGet(ID), 200, "CLOSED", 99L, "failure");

        for (var status : new LayerArchiveJob.Status[] { LayerArchiveJob.Status.PENDING, LayerArchiveJob.Status.RUNNING,
            LayerArchiveJob.Status.SUCCESS }) {
            when(jobs.findLatestByLayer(ID)).thenReturn(Optional.of(job(status, "old failure")));
            assertStatus(resource.layersIdGet(ID), 200, "CLOSED", 99L, null);
        }
        when(jobs.findLatestByLayer(ID)).thenReturn(Optional.empty());
        assertStatus(resource.layersIdGet(ID), 200, "CLOSED", 99L, null);
    }

    @Test
    public void archived_layer_has_no_size_or_failure_message() throws Exception {
        when(store.getLayerState(ID)).thenReturn(LayerState.ARCHIVED);
        when(jobs.findLatestByLayer(ID)).thenReturn(Optional.of(job(LayerArchiveJob.Status.FAILED, "old failure")));

        assertStatus(resource.layersIdGet(ID), 200, "ARCHIVED", null, null);
        verify(store, never()).getLayerSizeInBytes(ID);
    }

    @Test
    public void status_includes_the_latest_job_with_type_and_phase() throws Exception {
        var created = OffsetDateTime.parse("2026-11-28T10:00:00+01:00");
        when(store.getLayerState(ID)).thenReturn(LayerState.ARCHIVED);
        when(jobs.findLatestByLayer(ID)).thenReturn(Optional.of(LayerArchiveJob.builder()
            .id(JOB_ID).layerId(ID).type(Type.REOPEN).status(LayerArchiveJob.Status.PENDING).phase(Phase.RECALLING)
            .created(created).recallRequested(created.plusMinutes(1)).notBefore(created.plusMinutes(11)).attempts(1).message("Waiting").build()));

        var job = ((LayerStatusDto) resource.layersIdGet(ID).getEntity()).getLatestJob();

        assertThat(job.getId()).isEqualTo(JOB_ID);
        assertThat(job.getLayerId()).isEqualTo(ID);
        assertThat(job.getType()).isEqualTo(LayerJobDto.TypeEnum.REOPEN);
        assertThat(job.getStatus()).isEqualTo(LayerJobDto.StatusEnum.PENDING);
        assertThat(job.getPhase()).isEqualTo(LayerJobDto.PhaseEnum.RECALLING);
        assertThat(job.getCreated()).isEqualTo(created);
        assertThat(job.getRecallRequested()).isEqualTo(created.plusMinutes(1));
        assertThat(job.getNotBefore()).isEqualTo(created.plusMinutes(11));
        assertThat(job.getAttempts()).isEqualTo(1);
        assertThat(job.getMessage()).isEqualTo("Waiting");
    }

    @Test
    public void reopen_registers_a_reopen_job_for_a_closed_or_archived_layer() {
        when(store.getTopLayerId()).thenReturn(ID + 1);
        when(reopenJobs.registerReopen(ID)).thenReturn(LayerArchiveJob.builder()
            .id(JOB_ID).layerId(ID).type(Type.REOPEN).status(LayerArchiveJob.Status.PENDING).build());
        for (var state : new LayerState[] { LayerState.CLOSED, LayerState.ARCHIVED }) {
            when(store.getLayerState(ID)).thenReturn(state);

            var response = resource.layersIdReopenPost(ID);

            assertThat(response.getStatus()).isEqualTo(202);
            var job = (LayerJobDto) response.getEntity();
            assertThat(job.getId()).isEqualTo(JOB_ID);
            assertThat(job.getType()).isEqualTo(LayerJobDto.TypeEnum.REOPEN);
            assertThat(job.getStatus()).isEqualTo(LayerJobDto.StatusEnum.PENDING);
        }
        verify(jobs, never()).registerReopen(ID);
    }

    @Test
    public void reopen_refuses_the_top_layer_and_an_open_layer() {
        when(store.getTopLayerId()).thenReturn(ID);
        var top = resource.layersIdReopenPost(ID);
        assertThat(top.getStatus()).isEqualTo(400);
        assertThat(top.getEntity()).asString().contains("top layer");

        when(store.getTopLayerId()).thenReturn(ID + 1);
        when(store.getLayerState(ID)).thenReturn(LayerState.OPEN);
        var open = resource.layersIdReopenPost(ID);
        assertThat(open.getStatus()).isEqualTo(400);
        assertThat(open.getEntity()).asString().contains("already OPEN");

        verify(reopenJobs, never()).registerReopen(ID);
    }

    @Test
    public void reopen_returns_404_for_an_unknown_layer() {
        when(store.getTopLayerId()).thenReturn(ID + 1);
        when(store.getLayerState(ID)).thenThrow(new IllegalArgumentException("No layer found with id " + ID));

        assertThat(resource.layersIdReopenPost(ID).getStatus()).isEqualTo(404);
        verify(reopenJobs, never()).registerReopen(ID);
    }

    @Test
    public void reopen_returns_409_while_an_export_job_is_unfinished() {
        when(store.getTopLayerId()).thenReturn(ID + 1);
        when(store.getLayerState(ID)).thenReturn(LayerState.ARCHIVED);
        var exportJob = new ExportJob();
        exportJob.setId(JOB_ID);
        when(exportJobs.findUnfinished()).thenReturn(Optional.of(exportJob));

        var response = resource.layersIdReopenPost(ID);

        assertThat(response.getStatus()).isEqualTo(409);
        assertThat(response.getEntity()).asString().contains("Export job " + JOB_ID + " is unfinished");
        verify(reopenJobs, never()).registerReopen(ID);
    }

    @Test
    public void reopen_returns_409_if_the_layer_has_an_unfinished_job_of_another_type() {
        when(store.getTopLayerId()).thenReturn(ID + 1);
        when(store.getLayerState(ID)).thenReturn(LayerState.CLOSED);
        when(reopenJobs.registerReopen(ID)).thenThrow(new IllegalStateException("Layer 42 already has an unfinished ARCHIVE job"));

        var response = resource.layersIdReopenPost(ID);

        assertThat(response.getStatus()).isEqualTo(409);
        assertThat(response.getEntity()).asString().contains("unfinished ARCHIVE job");
    }

    @Test
    public void archive_transition_discards_successful_size() throws Exception {
        when(store.getLayerState(ID)).thenReturn(LayerState.CLOSED, LayerState.ARCHIVED);
        when(store.getLayerSizeInBytes(ID)).thenReturn(99L);

        assertStatus(resource.layersIdGet(ID), 200, "ARCHIVED", null, null);
    }

    @Test
    public void archive_transition_suppresses_size_errors() throws Exception {
        for (var exception : new Exception[] { new IOException("size"), new IllegalStateException("size") }) {
            when(store.getLayerState(ID)).thenReturn(LayerState.CLOSED, LayerState.ARCHIVED, LayerState.ARCHIVED);
            doThrow(exception).when(store).getLayerSizeInBytes(ID);
            assertStatus(resource.layersIdGet(ID), 200, "ARCHIVED", null, null);
        }
    }

    @Test
    public void missing_layer_and_size_failures_keep_their_error_outcomes() throws Exception {
        when(store.getLayerState(ID)).thenThrow(new IllegalArgumentException("missing"));
        assertThat(resource.layersIdGet(ID).getStatus()).isEqualTo(404);

        doReturn(LayerState.CLOSED).when(store).getLayerState(ID);
        when(store.getLayerSizeInBytes(ID)).thenThrow(new IOException("size"));
        assertThat(resource.layersIdGet(ID).getStatus()).isEqualTo(500);

        doThrow(new IllegalStateException("size")).when(store).getLayerSizeInBytes(ID);
        assertThatThrownBy(() -> resource.layersIdGet(ID)).isInstanceOf(IllegalStateException.class).hasMessage("size");
        verify(jobs, never()).findLatestByLayer(ID);
    }

    @Test
    public void top_and_create_report_size_io_failure() throws Exception {
        when(store.getTopLayerId()).thenReturn(ID);
        when(store.newTopLayer()).thenReturn(ID);
        when(store.getLayerState(ID)).thenReturn(LayerState.OPEN);
        when(store.getLayerSizeInBytes(ID)).thenThrow(new IOException("size"));
        assertThat(resource.layersTopGet().getStatus()).isEqualTo(500);
        assertThat(resource.layersPost().getStatus()).isEqualTo(500);
    }

    @Test
    public void mixin_serializes_null_size_and_omits_null_message() throws Exception {
        var mapper = Jackson.newObjectMapper();
        mapper.addMixIn(LayerStatusDto.class, LayerStatusJsonMixin.class);
        when(store.getLayerState(ID)).thenReturn(LayerState.ARCHIVED);
        var archived = mapper.readTree(mapper.writeValueAsString(resource.layersIdGet(ID).getEntity()));
        assertThat(archived.get("layerId").asLong()).isEqualTo(ID);
        assertThat(archived.get("state").asText()).isEqualTo("ARCHIVED");
        assertThat(archived.has("sizeInBytes")).isTrue();
        assertThat(archived.get("sizeInBytes").isNull()).isTrue();
        assertThat(archived.has("message")).isFalse();
        assertThat(archived.has("latestJob")).isFalse();

        when(store.getLayerState(ID)).thenReturn(LayerState.CLOSED);
        when(store.getLayerSizeInBytes(ID)).thenReturn(123L);
        when(jobs.findLatestByLayer(ID)).thenReturn(Optional.of(job(LayerArchiveJob.Status.FAILED, "failure")));
        var failed = mapper.readTree(mapper.writeValueAsString(resource.layersIdGet(ID).getEntity()));
        assertThat(failed.get("sizeInBytes").asLong()).isEqualTo(123L);
        assertThat(failed.get("message").asText()).isEqualTo("failure");
    }

    private LayerArchiveJob job(LayerArchiveJob.Status status, String message) {
        return LayerArchiveJob.builder().status(status).message(message).build();
    }

    private void assertStatus(Response response, int code, String state, Long size, String message) {
        assertThat(response.getStatus()).isEqualTo(code);
        assertThat(response.getEntity()).isInstanceOf(LayerStatusDto.class);
        var dto = (LayerStatusDto) response.getEntity();
        assertThat(dto.getLayerId()).isEqualTo(ID);
        assertThat(dto.getState().name()).isEqualTo(state);
        assertThat(dto.getSizeInBytes()).isEqualTo(size);
        assertThat(dto.getMessage()).isEqualTo(message);
    }

    @Test
    public void rearchive_is_refused_while_layer_has_unfinished_reopen_job() {
        doThrow(new IllegalStateException("Layer 42 already has an unfinished REOPEN job")).when(store).archiveLayer(ID, true);

        assertThat(resource.layersIdRearchivePost(ID).getStatus()).isEqualTo(409);
    }

    @Test
    public void close_closes_the_layer() throws Exception {
        assertThat(resource.layersIdClosePost(ID).getStatus()).isEqualTo(200);

        verify(store).closeLayer(ID);
    }

    @Test
    public void close_of_unknown_layer_is_404() throws Exception {
        doThrow(new IllegalArgumentException("No layer found with id 42")).when(store).closeLayer(ID);

        var response = resource.layersIdClosePost(ID);

        assertThat(response.getStatus()).isEqualTo(404);
        assertThat(response.getEntity()).isEqualTo("No layer found with id 42");
    }

    @Test
    public void close_of_layer_that_is_not_open_is_400() throws Exception {
        doThrow(new IllegalStateException("Layer 42 is in state ARCHIVED")).when(store).closeLayer(ID);

        var response = resource.layersIdClosePost(ID);

        assertThat(response.getStatus()).isEqualTo(400);
        assertThat(response.getEntity()).isEqualTo("Layer 42 is in state ARCHIVED");
    }

    @Test
    public void close_during_a_moratorium_is_left_to_the_exception_mapper() throws Exception {
        doThrow(new MoratoriumException(Instant.now())).when(store).closeLayer(ID);

        assertThatThrownBy(() -> resource.layersIdClosePost(ID)).isInstanceOf(MoratoriumException.class);
    }

    @Test
    public void ids_without_filters_returns_all_layer_ids() throws Exception {
        when(store.listLayerIds()).thenReturn(List.of(1L, 2L, 3L));

        var response = resource.layersIdsGet(List.of(), null);

        assertThat(response.getStatus()).isEqualTo(200);
        assertThat(response.getEntity()).isEqualTo(List.of(1L, 2L, 3L));
        verify(store, never()).getStagedLayerState(anyLong());
    }

    @Test
    public void ids_filtered_on_state_uses_the_staged_state_and_treats_unstaged_layers_as_archived() throws Exception {
        when(store.listLayerIds()).thenReturn(List.of(1L, 2L, 3L, 4L));
        when(store.getStagedLayerState(1L)).thenReturn(Optional.of(LayerState.OPEN));
        when(store.getStagedLayerState(2L)).thenReturn(Optional.of(LayerState.CLOSED));
        when(store.getStagedLayerState(3L)).thenReturn(Optional.empty());
        when(store.getStagedLayerState(4L)).thenReturn(Optional.of(LayerState.OPEN));

        assertThat(resource.layersIdsGet(List.of("OPEN"), null).getEntity()).isEqualTo(List.of(1L, 4L));
        assertThat(resource.layersIdsGet(List.of("CLOSED", "ARCHIVED"), null).getEntity()).isEqualTo(List.of(2L, 3L));
        assertThat(resource.layersIdsGet(List.of("OPEN", "CLOSED", "ARCHIVED"), null).getEntity()).isEqualTo(List.of(1L, 2L, 3L, 4L));
        verify(store, never()).getLayerState(anyLong());
    }

    @Test
    public void ids_filtered_on_path_uses_the_database_only() throws Exception {
        when(store.findLayersWithRecordsUnder("000/000/0o1/o1")).thenReturn(List.of(2L, 4L));

        var response = resource.layersIdsGet(null, "000/000/0o1/o1");

        assertThat(response.getStatus()).isEqualTo(200);
        assertThat(response.getEntity()).isEqualTo(List.of(2L, 4L));
        verify(store, never()).listLayerIds();
    }

    @Test
    public void ids_filtered_on_path_and_state_applies_both() throws Exception {
        when(store.findLayersWithRecordsUnder("a/b")).thenReturn(List.of(2L, 3L, 4L));
        when(store.getStagedLayerState(2L)).thenReturn(Optional.of(LayerState.CLOSED));
        when(store.getStagedLayerState(3L)).thenReturn(Optional.empty());
        when(store.getStagedLayerState(4L)).thenReturn(Optional.of(LayerState.OPEN));

        assertThat(resource.layersIdsGet(List.of("ARCHIVED", "CLOSED"), "a/b").getEntity()).isEqualTo(List.of(2L, 3L));
        verify(store, never()).getStagedLayerState(1L);
    }

    @Test
    public void ids_with_unknown_state_or_empty_path_is_bad_request() throws Exception {
        var unknownState = resource.layersIdsGet(List.of("OPEN", "open"), null);
        assertThat(unknownState.getStatus()).isEqualTo(400);
        assertThat((String) unknownState.getEntity()).contains("open");

        assertThat(resource.layersIdsGet(null, "").getStatus()).isEqualTo(400);
        verify(store, never()).listLayerIds();
        verify(store, never()).findLayersWithRecordsUnder(anyString());
    }

    @Test
    public void delete_should_delete_the_layer_and_return_204() throws Exception {
        when(store.getTopLayerId()).thenReturn(ID + 1);
        when(jobs.findUnfinished(ID)).thenReturn(Optional.empty());

        var response = resource.layersIdDeleteEmpty(ID);

        assertThat(response.getStatus()).isEqualTo(204);
        verify(store).deleteLayer(ID);
    }

    @Test
    public void delete_should_refuse_the_top_layer_with_400() throws Exception {
        when(store.getTopLayerId()).thenReturn(ID);

        var response = resource.layersIdDeleteEmpty(ID);

        assertThat(response.getStatus()).isEqualTo(400);
        assertThat(response.getEntity().toString()).contains("top layer");
        verify(store, never()).deleteLayer(anyLong());
    }

    @Test
    public void delete_should_refuse_a_layer_with_an_unfinished_job_with_409() throws Exception {
        when(store.getTopLayerId()).thenReturn(ID + 1);
        when(jobs.findUnfinished(ID)).thenReturn(Optional.of(job(LayerArchiveJob.Status.PENDING, null)));

        var response = resource.layersIdDeleteEmpty(ID);

        assertThat(response.getStatus()).isEqualTo(409);
        assertThat(response.getEntity().toString()).contains("unfinished");
        verify(store, never()).deleteLayer(anyLong());
    }

    @Test
    public void delete_should_return_400_with_the_message_if_the_store_refuses_and_404_for_an_unknown_layer() throws Exception {
        when(store.getTopLayerId()).thenReturn(ID + 1);
        when(jobs.findUnfinished(anyLong())).thenReturn(Optional.empty());
        doThrow(new IllegalStateException("Layer 42 is not empty")).when(store).deleteLayer(ID);
        doThrow(new IllegalArgumentException("No layer found with id 43")).when(store).deleteLayer(ID + 2);

        var notEmpty = resource.layersIdDeleteEmpty(ID);
        var unknown = resource.layersIdDeleteEmpty(ID + 2);

        assertThat(notEmpty.getStatus()).isEqualTo(400);
        assertThat(notEmpty.getEntity()).isEqualTo("Layer 42 is not empty");
        assertThat(unknown.getStatus()).isEqualTo(404);
    }

    @Test
    public void archive_and_rearchive_should_return_409_with_the_message_if_the_layer_is_empty() {
        doThrow(new IllegalStateException(LayerArchiveJobDao.emptyLayerMessage(ID))).when(store).archiveLayer(anyLong(), anyBoolean());

        var archive = resource.layersIdArchivePost(ID);
        var rearchive = resource.layersIdRearchivePost(ID);

        assertThat(archive.getStatus()).isEqualTo(409);
        assertThat(archive.getEntity().toString()).contains("layer delete-empty 42");
        assertThat(rearchive.getStatus()).isEqualTo(409);
        assertThat(rearchive.getEntity().toString()).contains("layer delete-empty 42");
    }

    @Test
    public void create_should_refuse_with_409_while_the_top_layer_is_empty() throws Exception {
        when(store.getTopLayerId()).thenReturn(ID);
        when(jobs.isLayerEmpty(ID)).thenReturn(true);

        var response = resource.layersPost();

        assertThat(response.getStatus()).isEqualTo(409);
        assertThat(response.getEntity().toString()).contains("top layer contains no items");
        verify(store, never()).newTopLayer();
    }

    @Test
    public void archive_and_rearchive_of_the_top_layer_are_400() {
        when(store.getTopLayerId()).thenReturn(ID);

        var archive = resource.layersIdArchivePost(ID);
        var rearchive = resource.layersIdRearchivePost(ID);

        assertThat(archive.getStatus()).isEqualTo(400);
        assertThat(archive.getEntity()).isEqualTo(
            "Layer 42 is the top layer, which cannot be archived; it is archived when a new top layer is created");
        assertThat(rearchive.getStatus()).isEqualTo(400);
        assertThat(rearchive.getEntity()).isEqualTo(archive.getEntity());
        verify(store, never()).archiveLayer(anyLong(), anyBoolean());
    }

    @Test
    public void close_of_the_top_layer_is_400() throws Exception {
        doThrow(new IllegalStateException("Layer 42 is the top layer, which cannot be closed; create a new top layer instead")).when(store)
            .closeLayer(ID);

        var response = resource.layersIdClosePost(ID);

        assertThat(response.getStatus()).isEqualTo(400);
        assertThat(response.getEntity()).isEqualTo("Layer 42 is the top layer, which cannot be closed; create a new top layer instead");
    }
}
