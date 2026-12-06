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
package nl.knaw.dans.datavault.core;

import lombok.AllArgsConstructor;
import nl.knaw.dans.datavault.config.ExportConfig;
import nl.knaw.dans.datavault.db.ExportJobDao;
import nl.knaw.dans.layerstore.LayeredItemStore;
import nl.knaw.dans.lib.util.pollingtaskexec.TaskFactory;

import java.time.Clock;

/**
 * Creates {@link ExportJobTask}s. The DAO and the selector must declare their own units of work, so the task itself is not wrapped in one.
 */
@AllArgsConstructor
public class ExportJobTaskFactory implements TaskFactory<ExportJob> {
    private final ExportJobDao dao;
    private final ExportSelector selector;
    private final LayeredItemStore layeredItemStore;
    private final ExportConfig config;
    private final Clock clock;

    public ExportJobTaskFactory(ExportJobDao dao, ExportSelector selector, LayeredItemStore layeredItemStore, ExportConfig config) {
        this(dao, selector, layeredItemStore, config, Clock.systemDefaultZone());
    }

    @Override
    public Runnable create(ExportJob job) {
        return new ExportJobTask(job.getId(), dao, selector, layeredItemStore, config, clock);
    }
}
