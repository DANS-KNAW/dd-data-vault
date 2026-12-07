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
import javax.persistence.Lob;
import javax.persistence.Table;
import java.nio.file.Path;
import java.time.OffsetDateTime;
import java.util.Arrays;
import java.util.EnumSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;

/**
 * A job that exports OCFL objects to a local OCFL storage root, as they were up to and including one layer. Jobs are kept until they are deleted. At
 * most one job is unfinished at any time (see {@link #UNFINISHED}).
 */
@Entity
@Table(name = "export_job")
@Getter
@Setter
@ToString
@NoArgsConstructor
public class ExportJob {
    public static final Set<State> UNFINISHED = EnumSet.of(State.PENDING, State.RUNNING, State.CANCELLING);

    /**
     * The subdirectory of the job's directory that holds the exported storage root.
     */
    public static final String STORAGE_ROOT_DIR = "root";

    /**
     * The subdirectory of the job's directory that holds the path lists, one per layer.
     */
    public static final String WORK_DIR = "work";

    /**
     * The subdirectory of the job's directory into which archives are downloaded before the files are extracted from them.
     */
    public static final String TRANSFER_DIR = "transfer";

    @Id
    @GeneratedValue(generator = "UUID")
    @GenericGenerator(name = "UUID", strategy = "org.hibernate.id.UUIDGenerator")
    @Column(name = "id", nullable = false)
    private UUID id;

    @Column(name = "state", nullable = false, length = 16)
    @Enumerated(EnumType.STRING)
    private State state;

    @Column(name = "phase", length = 16)
    @Enumerated(EnumType.STRING)
    private Phase phase;

    @Column(name = "all_objects", nullable = false)
    private boolean allObjects;

    /**
     * The number of objects requested; null if all objects are exported.
     */
    @Column(name = "object_count")
    private Long objectCount;

    /**
     * The newest layer taken into account (inclusive).
     */
    @Column(name = "up_to_layer_id", nullable = false)
    private long upToLayerId;

    /**
     * The creation time of the layer after {@link #upToLayerId}: the moment the exported state corresponds to.
     */
    @Column(name = "state_at", nullable = false)
    private OffsetDateTime stateAt;

    /**
     * The directory of the job, <code>&lt;export root&gt;/&lt;id&gt;</code>. Recorded when the job is created, so that the job keeps its directory if
     * the configured export root is changed.
     */
    @Column(name = "directory", nullable = false, length = 1024)
    private String directory;

    /**
     * The number of files selected; null until the selection is done.
     */
    @Column(name = "file_count")
    private Long fileCount;

    /**
     * Findings that do not make the job fail, one per line.
     */
    @Column(name = "warnings")
    @Lob
    private String warnings;

    @Column(name = "created", nullable = false)
    private OffsetDateTime created;

    @Column(name = "started")
    private OffsetDateTime started;

    @Column(name = "finished")
    private OffsetDateTime finished;

    @Column(name = "message")
    @Lob
    private String message;

    public enum State {
        PENDING, RUNNING, CANCELLING, CANCELLED, DONE, FAILED
    }

    public enum Phase {
        SELECTING, FETCHING, CHECKING
    }

    public boolean isUnfinished() {
        return UNFINISHED.contains(state);
    }

    public Path getDirectoryPath() {
        return Path.of(directory);
    }

    public Path getStorageRootPath() {
        return getDirectoryPath().resolve(STORAGE_ROOT_DIR);
    }

    public Path getWorkDirPath() {
        return getDirectoryPath().resolve(WORK_DIR);
    }

    public Path getTransferDirPath() {
        return getDirectoryPath().resolve(TRANSFER_DIR);
    }

    public List<String> getWarningList() {
        if (warnings == null || warnings.isBlank()) {
            return List.of();
        }
        return Arrays.stream(warnings.split("\n")).filter(line -> !line.isBlank()).toList();
    }

    public void setWarningList(List<String> warningList) {
        warnings = warningList.isEmpty() ? null : String.join("\n", warningList);
    }
}
