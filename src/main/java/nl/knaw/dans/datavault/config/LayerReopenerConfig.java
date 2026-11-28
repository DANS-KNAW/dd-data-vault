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

/**
 * Settings for the jobs that reopen layers.
 */
@Data
public class LayerReopenerConfig {
    // How often to poll for layer reopen jobs to start
    @NotNull
    private Duration pollingInterval = Duration.seconds(10);

    // The maximum number of reopen jobs that are running in parallel. Jobs that are waiting for a recall do not count.
    @Min(1)
    private int maxParallelReopenJobs = 2;

    // How long to wait between checks of whether the recall of a layer's archive has completed
    @NotNull
    private Duration recallCheckInterval = Duration.minutes(10);

    // A reopen job fails if the recall of the layer's archive has not completed within this time after it was requested
    @NotNull
    private Duration maxRecallWait = Duration.days(3);
}
