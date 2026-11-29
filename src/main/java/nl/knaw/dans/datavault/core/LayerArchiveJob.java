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
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;
import org.hibernate.annotations.GenericGenerator;

import javax.persistence.Column;
import javax.persistence.Entity;
import javax.persistence.EnumType;
import javax.persistence.Enumerated;
import javax.persistence.GeneratedValue;
import javax.persistence.Id;
import javax.persistence.Lob;
import java.time.OffsetDateTime;
import java.util.UUID;

/**
 * A request to archive or to reopen a layer. Jobs survive a restart of the service, so that unfinished jobs can be resumed. At most one job per layer
 * is active (not finished) at any time, whatever its type; this is enforced by the unique {@link #activeLayerId}.
 */
@Data
@NoArgsConstructor
@AllArgsConstructor
@Builder
@Entity(name = "layer_archive_job")
public class LayerArchiveJob {
    @Id
    @GeneratedValue(generator = "UUID")
    @GenericGenerator(name = "UUID", strategy = "org.hibernate.id.UUIDGenerator")
    @Column(nullable = false)
    private UUID id;
    @Column(nullable = false)
    private long layerId;
    @Enumerated(EnumType.STRING)
    @Column(name = "job_type", nullable = false, columnDefinition = "varchar(16) default 'ARCHIVE'")
    @Builder.Default
    private Type type = Type.ARCHIVE;
    /**
     * The phase a REOPEN job is in; null for ARCHIVE jobs, for REOPEN jobs that have not yet started and for REOPEN jobs of layers that were not
     * ARCHIVED.
     */
    @Enumerated(EnumType.STRING)
    @Column(length = 16)
    private Phase phase;
    /**
     * When the recall of the layer's archive was requested, if it was.
     */
    @Column
    private OffsetDateTime recallRequested;
    /**
     * A PENDING job is not started before this time, e.g., because it is waiting for a recall to complete. Cleared when the job is started.
     */
    @Column
    private OffsetDateTime notBefore;
    @Column(name = "active_layer_id", unique = true)
    private Long activeLayerId;
    @Column(nullable = false)
    private OffsetDateTime created;
    @Column
    private OffsetDateTime started;
    @Column
    private OffsetDateTime finished;
    @Column(nullable = false)
    private Status status;
    @Column
    private int attempts;
    /**
     * Whether an existing archive of the layer must be overwritten, because a rearchive was requested.
     */
    @Column(nullable = false, columnDefinition = "boolean default false")
    private boolean overwrite;
    @Column
    @Lob
    private String message;

    public enum Status {
        PENDING,
        RUNNING,
        SUCCESS,
        FAILED
    }

    public enum Type {
        ARCHIVE,
        REOPEN
    }

    public enum Phase {
        /**
         * Waiting for the archive to be recalled, e.g., from tape. The job is PENDING between checks, so that it does not occupy a worker.
         */
        RECALLING,
        /**
         * Unarchiving the layer into its staging directory.
         */
        UNARCHIVING
    }
}
