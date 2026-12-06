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
import javax.persistence.EnumType;
import javax.persistence.Enumerated;
import javax.persistence.GeneratedValue;
import javax.persistence.Id;
import javax.persistence.Index;
import javax.persistence.Lob;
import javax.persistence.Table;
import javax.persistence.UniqueConstraint;
import java.time.OffsetDateTime;
import java.util.UUID;

/**
 * The progress of an {@link ExportJob} for one layer that files are taken from.
 */
@Entity
@Table(name = "export_job_layer",
       uniqueConstraints = @UniqueConstraint(name = "uc_export_job_layer", columnNames = { "job_id", "layer_id" }),
       indexes = @Index(name = "idx_export_job_layer_job_id", columnList = "job_id"))
@Getter
@Setter
@ToString
@NoArgsConstructor
public class ExportJobLayer {
    @Id
    @GeneratedValue(generator = "UUID")
    @GenericGenerator(name = "UUID", strategy = "org.hibernate.id.UUIDGenerator")
    @Column(name = "id", nullable = false)
    private UUID id;

    @Column(name = "job_id", nullable = false)
    private UUID jobId;

    @Column(name = "layer_id", nullable = false)
    private long layerId;

    /**
     * The number of files to extract from the layer, which is the number of paths in its path list.
     */
    @Column(name = "file_count", nullable = false)
    private long fileCount;

    @Column(name = "state", nullable = false, length = 16)
    @Enumerated(EnumType.STRING)
    private State state;

    /**
     * When the recall of the layer's archive was requested; null if that was not needed (yet).
     */
    @Column(name = "recall_requested")
    private OffsetDateTime recallRequested;

    @Column(name = "message")
    @Lob
    private String message;

    public ExportJobLayer(UUID jobId, long layerId, long fileCount) {
        this.jobId = jobId;
        this.layerId = layerId;
        this.fileCount = fileCount;
        this.state = State.PENDING;
    }

    public enum State {
        PENDING, RECALLING, DOWNLOADING, EXTRACTING, DONE, FAILED
    }
}
