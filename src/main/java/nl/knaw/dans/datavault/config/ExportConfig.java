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

import io.dropwizard.util.Duration;
import lombok.Data;

import javax.validation.constraints.Min;
import javax.validation.constraints.NotNull;
import java.nio.file.Path;

/**
 * Settings for exporting OCFL objects to a local OCFL storage root, so that it can be validated by an independent tool.
 */
@Data
public class ExportConfig {
    /**
     * Whether exports may be requested through the API. Disabled by default.
     */
    private boolean enabled = false;

    /**
     * The directory under which each export job gets a directory of its own. Exporting is only possible if it is set. It is checked when an export is
     * requested, not at startup, so that the service can start while the (temporary) disk that holds it is absent.
     */
    private Path root;

    /**
     * The maximum number of layers whose archives are downloaded and extracted at the same time. Each needs room for its archive in the job's
     * transfer directory.
     */
    @Min(1)
    private int maxParallelDownloads = 2;

    /**
     * How often to poll for export jobs to start.
     */
    @NotNull
    private Duration pollingInterval = Duration.seconds(10);

    /**
     * How long to wait between checks of whether the recall of a layer's archive has completed.
     */
    @NotNull
    private Duration recallCheckInterval = Duration.minutes(10);

    /**
     * An export job fails if the recall of a layer's archive has not completed within this time after it was requested.
     */
    @NotNull
    private Duration maxRecallWait = Duration.days(3);

    /**
     * Whether exporting is possible: enabled, with a root directory.
     */
    public boolean isAvailable() {
        return enabled && root != null && !root.toString().isBlank();
    }
}
