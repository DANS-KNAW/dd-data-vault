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
import java.time.OffsetDateTime;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.UUID;
import java.util.stream.Collectors;

/**
 * A job that purges an OCFL object from the vault. A job is unfinished as long as {@link #getFinished()} is null; finished jobs are kept as history.
 */
@Entity
@Table(name = "purge_job", indexes = {
    @Index(name = "idx_purge_job_object_id", columnList = "object_id")
})
@Getter
@Setter
@ToString
@NoArgsConstructor
public class PurgeJob {
    @Id
    @GeneratedValue(generator = "UUID")
    @GenericGenerator(name = "UUID", strategy = "org.hibernate.id.UUIDGenerator")
    @Column(name = "id", nullable = false)
    private UUID id;

    @Column(name = "object_id", nullable = false, length = 1024)
    private String objectId;

    /**
     * The root path of the object, relative to the storage root. Recorded when the job is created, so that the service can still find the object's
     * items after a purge that was interrupted or failed halfway (see {@link OcflRepositoryProvider#start()}).
     */
    @Column(name = "object_root_path", length = 1024)
    private String objectRootPath;

    @Column(name = "reason", nullable = false)
    @Lob
    private String reason;

    @Column(name = "created", nullable = false)
    private OffsetDateTime created;

    @Column(name = "started")
    private OffsetDateTime started;

    @Column(name = "finished")
    private OffsetDateTime finished;

    @Column(name = "result")
    @Enumerated(EnumType.STRING)
    private Result result;

    @Column(name = "message")
    @Lob
    private String message;

    /**
     * The changed layers, other than the top layer, that still contain other items, as a comma-separated list of layer ids.
     */
    @Column(name = "layers_to_rearchive")
    @Lob
    private String layersToRearchive;

    /**
     * The changed layers, other than the top layer, that are now empty, as a comma-separated list of layer ids.
     */
    @Column(name = "empty_layers")
    @Lob
    private String emptyLayers;

    public enum Result {
        SUCCESS, FAILED
    }

    public List<Long> getLayersToRearchiveList() {
        return parseLayerIds(layersToRearchive);
    }

    public List<Long> getEmptyLayersList() {
        return parseLayerIds(emptyLayers);
    }

    public static String formatLayerIds(Collection<Long> layerIds) {
        return layerIds.stream().map(String::valueOf).collect(Collectors.joining(","));
    }

    private static List<Long> parseLayerIds(String layerIds) {
        if (layerIds == null || layerIds.isBlank()) {
            return List.of();
        }
        return Arrays.stream(layerIds.split(",")).map(String::trim).map(Long::valueOf).toList();
    }
}
