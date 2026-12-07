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

import nl.knaw.dans.datavault.core.RepositoryProvider;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import javax.ws.rs.core.Response;
import java.util.List;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.verify;

public class OcflApiResourceTest {
    private RepositoryProvider repositoryProvider;
    private OcflApiResource resource;

    @BeforeEach
    public void setUp() {
        repositoryProvider = Mockito.mock(RepositoryProvider.class);
        resource = new OcflApiResource(repositoryProvider, null, false, null);
    }

    @Test
    public void ocflObjectsGet_should_pass_limit_and_offset_to_repository_provider() {
        var expected = List.of("id1", "id2");
        Mockito.when(repositoryProvider.listObjectIds(10, 20, true, false)).thenReturn(expected);

        var response = resource.ocflObjectsGet(10, 20, true, false);

        assertEquals(Response.Status.OK.getStatusCode(), response.getStatus());
        assertEquals(expected, response.getEntity());
        verify(repositoryProvider).listObjectIds(eq(10), eq(20), eq(true), eq(false));
    }

    @Test
    public void ocflObjectsGet_should_pass_null_parameters_to_repository_provider() {
        var expected = List.of("id1");
        Mockito.when(repositoryProvider.listObjectIds(null, null, null, null)).thenReturn(expected);

        var response = resource.ocflObjectsGet(null, null, null, null);

        assertEquals(Response.Status.OK.getStatusCode(), response.getStatus());
        assertEquals(expected, response.getEntity());
        verify(repositoryProvider).listObjectIds(isNull(), isNull(), isNull(), isNull());
    }

    @Test
    public void ocfl_objects_get_should_pass_ingested_without_blocked_filter() {
        resource.ocflObjectsGet(null, null, null, true);
        verify(repositoryProvider).listObjectIds(null, null, null, true);
    }

    @Test
    public void ocfl_objects_id_blocked_get_should_return_blocked_status_or_not_found() {
        Mockito.when(repositoryProvider.isObjectBlocked("blocked")).thenReturn(Optional.of(true));
        Mockito.when(repositoryProvider.isObjectBlocked("unblocked")).thenReturn(Optional.of(false));
        Mockito.when(repositoryProvider.isObjectBlocked("missing")).thenReturn(Optional.empty());

        var blocked = resource.ocflObjectsIdBlockedGet("blocked");
        var unblocked = resource.ocflObjectsIdBlockedGet("unblocked");
        var missing = resource.ocflObjectsIdBlockedGet("missing");
        assertEquals(200, blocked.getStatus());
        assertEquals(true, blocked.getEntity());
        assertEquals(200, unblocked.getStatus());
        assertEquals(false, unblocked.getEntity());
        assertEquals(404, missing.getStatus());
    }

    @Test
    public void ocfl_objects_id_blocked_put_should_return_no_content_or_not_found() {
        Mockito.when(repositoryProvider.blockObject("existing")).thenReturn(Optional.of(true));
        Mockito.when(repositoryProvider.blockObject("missing")).thenReturn(Optional.empty());

        var existing = resource.ocflObjectsIdBlockedPut("existing");
        var missing = resource.ocflObjectsIdBlockedPut("missing");
        assertEquals(204, existing.getStatus());
        assertNull(existing.getEntity());
        assertEquals(404, missing.getStatus());
        verify(repositoryProvider).blockObject("existing");
        verify(repositoryProvider).blockObject("missing");
    }

    @Test
    public void ocfl_objects_id_blocked_delete_should_return_result_or_not_found() {
        Mockito.when(repositoryProvider.clearObjectBlock("existing")).thenReturn(Optional.of(false));
        Mockito.when(repositoryProvider.clearObjectBlock("missing")).thenReturn(Optional.empty());

        var existing = resource.ocflObjectsIdBlockedDelete("existing");
        var missing = resource.ocflObjectsIdBlockedDelete("missing");
        assertEquals(204, existing.getStatus());
        assertNull(existing.getEntity());
        assertEquals(404, missing.getStatus());
        verify(repositoryProvider).clearObjectBlock("existing");
        verify(repositoryProvider).clearObjectBlock("missing");
    }

    @Test
    public void ocflObjectsIdVersionsNrDetailsGet_should_pass_null_when_nr_is_latest() {
        resource.ocflObjectsIdVersionsNrDetailsGet("id", "latest");
        verify(repositoryProvider).getVersionDetails(eq("id"), isNull());
    }

    @Test
    public void ocflObjectsIdVersionsNrDetailsGet_should_pass_v_prefixed_number_when_nr_is_integer() {
        resource.ocflObjectsIdVersionsNrDetailsGet("id", "1");
        verify(repositoryProvider).getVersionDetails(eq("id"), eq("v1"));
    }

    @Test
    public void ocflObjectsIdVersionsNrDetailsGet_should_pass_v_prefixed_number_when_nr_is_v_prefixed_integer() {
        resource.ocflObjectsIdVersionsNrDetailsGet("id", "v1");
        verify(repositoryProvider).getVersionDetails(eq("id"), eq("v1"));
    }

    @Test
    public void ocflObjectsIdVersionsNrDetailsGet_should_return_bad_request_when_nr_is_invalid() {
        var response = resource.ocflObjectsIdVersionsNrDetailsGet("id", "invalid");
        assertEquals(Response.Status.BAD_REQUEST.getStatusCode(), response.getStatus());
    }

    @Test
    public void ocflObjectsIdVersionsNrFilesGet_should_pass_null_when_nr_is_latest() {
        resource.ocflObjectsIdVersionsNrFilesGet("id", "latest");
        verify(repositoryProvider).listFiles(eq("id"), isNull());
    }

    @Test
    public void ocflObjectsIdVersionsNrFilesGet_should_pass_v_prefixed_number_when_nr_is_integer() {
        resource.ocflObjectsIdVersionsNrFilesGet("id", "1");
        verify(repositoryProvider).listFiles(eq("id"), eq("v1"));
    }

    @Test
    public void ocflObjectsIdVersionsNrFilesGet_should_return_bad_request_when_nr_is_invalid() {
        var response = resource.ocflObjectsIdVersionsNrFilesGet("id", "invalid");
        assertEquals(Response.Status.BAD_REQUEST.getStatusCode(), response.getStatus());
    }

}
