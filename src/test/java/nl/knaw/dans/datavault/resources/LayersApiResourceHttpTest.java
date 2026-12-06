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

import io.dropwizard.core.Application;
import io.dropwizard.core.Configuration;
import io.dropwizard.core.setup.Environment;
import io.dropwizard.testing.ConfigOverride;
import io.dropwizard.testing.junit5.DropwizardAppExtension;
import nl.knaw.dans.datavault.core.ExportReopenLock;
import nl.knaw.dans.datavault.core.ImportPurgeGate;
import nl.knaw.dans.datavault.DdDataVaultApplication;
import nl.knaw.dans.datavault.core.LayerArchiveJob;
import nl.knaw.dans.datavault.core.MoratoriumException;
import nl.knaw.dans.datavault.db.ExportJobDao;
import nl.knaw.dans.datavault.db.LayerArchiveJobDao;
import nl.knaw.dans.layerstore.LayerState;
import nl.knaw.dans.layerstore.LayeredItemStore;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import javax.ws.rs.client.Entity;
import javax.ws.rs.core.MediaType;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class LayersApiResourceHttpTest {
    private static final long ID = 42L;
    private static final LayeredItemStore STORE = mock(LayeredItemStore.class);
    private static final LayerArchiveJobDao JOBS = mock(LayerArchiveJobDao.class);
    private static final LayerArchiveJobDao REOPEN_JOBS = mock(LayerArchiveJobDao.class);

    @RegisterExtension
    static final DropwizardAppExtension<Configuration> APP = new DropwizardAppExtension<>(TestApplication.class, null, ConfigOverride.randomPorts());

    public static class TestApplication extends Application<Configuration> {
        @Override
        public void run(Configuration configuration, Environment environment) {
            DdDataVaultApplication.configureObjectMapper(environment.getObjectMapper());
            environment.jersey().register(new LayersApiResource(STORE, JOBS, REOPEN_JOBS, new ImportPurgeGate(), mock(ExportJobDao.class),
                new ExportReopenLock()));
            environment.jersey().register(new MoratoriumExceptionMapper());
        }
    }

    @Test
    public void archived_and_failed_layer_status_are_serialized_over_http() throws Exception {
        when(STORE.getLayerState(ID)).thenReturn(LayerState.ARCHIVED);
        var target = APP.client().target("http://localhost:" + APP.getLocalPort() + "/layers/" + ID);
        try (var response = target.request(MediaType.APPLICATION_JSON_TYPE).get()) {
            assertThat(response.getStatus()).isEqualTo(200);
            assertThat(response.getMediaType().isCompatible(MediaType.APPLICATION_JSON_TYPE)).isTrue();
            var json = APP.getObjectMapper().readTree(response.readEntity(String.class));
            assertThat(json.get("layerId").asLong()).isEqualTo(ID);
            assertThat(json.get("state").asText()).isEqualTo("ARCHIVED");
            assertThat(json.has("sizeInBytes")).isTrue();
            assertThat(json.get("sizeInBytes").isNull()).isTrue();
            assertThat(json.has("message")).isFalse();
        }

        var message = "failure \"quoted\"\\path\nnext line";
        when(STORE.getLayerState(ID)).thenReturn(LayerState.CLOSED);
        when(STORE.getLayerSizeInBytes(ID)).thenReturn(123L);
        when(JOBS.findLatestByLayer(ID)).thenReturn(
            Optional.of(LayerArchiveJob.builder().status(LayerArchiveJob.Status.FAILED).message(message).build()));
        try (var response = target.request(MediaType.APPLICATION_JSON_TYPE).get()) {
            assertThat(response.getStatus()).isEqualTo(200);
            assertThat(response.getMediaType().isCompatible(MediaType.APPLICATION_JSON_TYPE)).isTrue();
            var body = response.readEntity(String.class);
            assertThat(body).contains("failure \\\"quoted\\\"\\\\path\\nnext line");
            var json = APP.getObjectMapper().readTree(body);
            assertThat(json.get("layerId").asLong()).isEqualTo(ID);
            assertThat(json.get("state").asText()).isEqualTo("CLOSED");
            assertThat(json.get("sizeInBytes").asLong()).isEqualTo(123L);
            assertThat(json.get("message").asText()).isEqualTo(message);
        }
    }

    @Test
    public void reopen_returns_the_job_as_json_without_absent_properties() throws Exception {
        var jobId = UUID.randomUUID();
        when(STORE.getTopLayerId()).thenReturn(ID + 1);
        when(STORE.getLayerState(ID)).thenReturn(LayerState.ARCHIVED);
        when(REOPEN_JOBS.registerReopen(ID)).thenReturn(LayerArchiveJob.builder()
            .id(jobId).layerId(ID).type(LayerArchiveJob.Type.REOPEN).status(LayerArchiveJob.Status.PENDING)
            .created(OffsetDateTime.parse("2026-11-28T10:00:00+01:00")).build());
        var target = APP.client().target("http://localhost:" + APP.getLocalPort() + "/layers/" + ID + "/reopen");
        try (var response = target.request(MediaType.APPLICATION_JSON_TYPE).post(Entity.json(""))) {
            assertThat(response.getStatus()).isEqualTo(202);
            var json = APP.getObjectMapper().readTree(response.readEntity(String.class));
            assertThat(json.get("id").asText()).isEqualTo(jobId.toString());
            assertThat(json.get("type").asText()).isEqualTo("REOPEN");
            assertThat(json.get("status").asText()).isEqualTo("PENDING");
            assertThat(OffsetDateTime.parse(json.get("created").asText())).isAtSameInstantAs(OffsetDateTime.parse("2026-11-28T10:00:00+01:00"));
            assertThat(json.has("phase")).isFalse();
            assertThat(json.has("finished")).isFalse();
        }
    }

    @Test
    public void status_of_a_layer_that_cannot_be_determined_during_a_moratorium_is_503_with_retry_after() throws Exception {
        when(STORE.getLayerState(ID + 7)).thenThrow(new MoratoriumException(Instant.now().plusSeconds(60)));
        // Not APP.client(), because that retries a 503 after the time in the Retry-After header
        var request = HttpRequest.newBuilder(URI.create("http://localhost:" + APP.getLocalPort() + "/layers/" + (ID + 7))).build();

        var response = HttpClient.newHttpClient().send(request, HttpResponse.BodyHandlers.ofString());

        assertThat(response.statusCode()).isEqualTo(503);
        assertThat(response.headers().firstValueAsLong("Retry-After").orElseThrow()).isBetween(1L, 60L);
        assertThat(response.body()).contains("suspended until");
    }

    @Test
    public void ids_accepts_a_repeated_state_and_a_path_as_query_parameters() throws Exception {
        when(STORE.findLayersWithRecordsUnder("000/000/0o1/o1")).thenReturn(List.of(ID - 1, ID, ID + 1));
        when(STORE.getStagedLayerState(ID - 1)).thenReturn(Optional.of(LayerState.OPEN));
        when(STORE.getStagedLayerState(ID)).thenReturn(Optional.of(LayerState.CLOSED));
        when(STORE.getStagedLayerState(ID + 1)).thenReturn(Optional.empty());
        var target = APP.client().target("http://localhost:" + APP.getLocalPort()).path("layers/ids")
            .queryParam("state", "OPEN", "ARCHIVED")
            .queryParam("path", "000/000/0o1/o1");
        try (var response = target.request(MediaType.APPLICATION_JSON_TYPE).get()) {
            assertThat(response.getStatus()).isEqualTo(200);
            var json = APP.getObjectMapper().readTree(response.readEntity(String.class));
            assertThat(json.isArray()).isTrue();
            assertThat(json).extracting(node -> node.asLong()).containsExactly(ID - 1, ID + 1);
        }
    }

    @Test
    public void ids_with_an_unknown_state_is_400() throws Exception {
        var target = APP.client().target("http://localhost:" + APP.getLocalPort()).path("layers/ids").queryParam("state", "REOPENED");
        try (var response = target.request().get()) {
            assertThat(response.getStatus()).isEqualTo(400);
            assertThat(response.readEntity(String.class)).contains("Unknown state: REOPENED");
        }
    }
}
