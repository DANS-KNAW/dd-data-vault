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
package nl.knaw.dans.datavault.config;

import com.fasterxml.jackson.annotation.JsonIgnore;
import io.dropwizard.util.DataSize;
import lombok.Data;

import javax.validation.Valid;
import javax.validation.constraints.AssertTrue;
import javax.validation.constraints.NotNull;
import java.nio.file.Path;

@Data
public class LayerStoreConfig {
    @NotNull
    private Path stagingRoot;
    @Valid
    @NotNull
    private ArchiveProviderFactory archiveProvider;
    @NotNull
    private ConsistencyCheckExecutorConfig consistencyCheckExecutor;
    @NotNull
    private DataSize layerArchivingThreshold;
    @Valid
    @NotNull
    private InitChecksConfig initChecks;
    @Valid
    @NotNull
    private LayerArchiverConfig layerArchiver = new LayerArchiverConfig();
    @Valid
    @NotNull
    private LayerReopenerConfig layerReopener = new LayerReopenerConfig();

    @JsonIgnore
    @AssertTrue(message = "localTransferRoot of the DMFTAR archiveProvider must not be, or be inside, the stagingRoot")
    public boolean isLocalTransferRootOutsideStagingRoot() {
        if (stagingRoot == null || !(archiveProvider instanceof DmfTarArchiveProviderFactory dmfTar) || dmfTar.getLocalTransferRoot() == null) {
            return true;
        }
        return !dmfTar.getLocalTransferRoot().toAbsolutePath().normalize().startsWith(stagingRoot.toAbsolutePath().normalize());
    }
}
