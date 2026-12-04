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

import lombok.RequiredArgsConstructor;
import nl.knaw.dans.datavault.db.PurgeJobDao;
import nl.knaw.dans.lib.util.pollingtaskexec.TaskFactory;

/**
 * Creates {@link PurgeJobTask}s. The DAO and the repository provider must declare their own units of work, so the task itself is not wrapped in one.
 */
@RequiredArgsConstructor
public class PurgeJobTaskFactory implements TaskFactory<PurgeJob> {
    private final PurgeJobDao purgeJobDao;
    private final RepositoryProvider repositoryProvider;
    private final ImportPurgeGate importPurgeGate;

    @Override
    public Runnable create(PurgeJob record) {
        return new PurgeJobTask(record.getId(), purgeJobDao, repositoryProvider, importPurgeGate);
    }
}
