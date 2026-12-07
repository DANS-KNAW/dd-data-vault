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

import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;
import lombok.ToString;
import org.hibernate.annotations.GenericGenerator;

import javax.persistence.Column;
import javax.persistence.Entity;
import javax.persistence.GeneratedValue;
import javax.persistence.Id;
import javax.persistence.Index;
import javax.persistence.Table;
import java.util.UUID;

/**
 * An object requested in an {@link ExportJob} that exports a selection of objects.
 */
@Entity
@Table(name = "export_job_object", indexes = @Index(name = "idx_export_job_object_job_id", columnList = "job_id"))
@Getter
@Setter
@ToString
@NoArgsConstructor
public class ExportJobObject {
    @Id
    @GeneratedValue(generator = "UUID")
    @GenericGenerator(name = "UUID", strategy = "org.hibernate.id.UUIDGenerator")
    @Column(name = "id", nullable = false)
    private UUID id;

    @Column(name = "job_id", nullable = false)
    private UUID jobId;

    @Column(name = "object_id", nullable = false, length = 1024)
    private String objectId;

    /**
     * The root path of the object, relative to the storage root.
     */
    @Column(name = "object_root_path", nullable = false, length = 1024)
    private String objectRootPath;

    /**
     * Whether the object has changes in layers newer than the job's last layer, so that the export shows an older state of it than the current one.
     */
    @Column(name = "changed_later", nullable = false)
    private boolean changedLater;

    public ExportJobObject(UUID jobId, String objectId, String objectRootPath, boolean changedLater) {
        this.jobId = jobId;
        this.objectId = objectId;
        this.objectRootPath = objectRootPath;
        this.changedLater = changedLater;
    }
}
