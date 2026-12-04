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
import nl.knaw.dans.layerstore.ItemStore;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.format.DateTimeFormatter;
import java.time.temporal.ChronoUnit;
import java.util.UUID;

/**
 * The file {@value #PATH} in the root of the OCFL storage root, which records changes to the storage root that the OCFL objects themselves do not
 * record, such as the purge of an object. One line per entry, oldest first, after a header line.
 * <p>
 * An entry is appended by reading the file and writing it again as a whole, through the item store, so to the top layer. Reading it is cheap, because
 * a file outside the content directories of the objects is also stored in the database, so it can be read even if the latest copy is in an archived
 * layer. Appends must be serialised by the caller; purge jobs run one at a time.
 */
@RequiredArgsConstructor
public class StorageRootChangelog {
    public static final String PATH = "changelog.txt";
    static final String HEADER = "# Changes to this OCFL storage root that are not recorded in the OCFL objects themselves, one per line, oldest first.\n";

    private final ItemStore itemStore;

    /**
     * Appends an entry for the purge of an object.
     *
     * @param when     when the object was purged
     * @param objectId the id of the purged object
     * @param reason   why the object was purged; line breaks are replaced by spaces
     * @param jobId    the id of the purge job, or null
     * @throws IOException if the file cannot be read or written
     */
    public void appendPurge(Instant when, String objectId, String reason, UUID jobId) throws IOException {
        var line = new StringBuilder()
            .append(DateTimeFormatter.ISO_INSTANT.format(when.truncatedTo(ChronoUnit.SECONDS)))
            .append(" PURGE ")
            .append(objectId)
            .append(" reason: \"")
            .append(toOneLine(reason).replace("\\", "\\\\").replace("\"", "\\\""))
            .append('"');
        if (jobId != null) {
            line.append(" job: ").append(jobId);
        }
        append(line.append('\n').toString());
    }

    private void append(String line) throws IOException {
        var content = readCurrentContent() + line;
        itemStore.writeFile(PATH, new ByteArrayInputStream(content.getBytes(StandardCharsets.UTF_8)));
    }

    private String readCurrentContent() throws IOException {
        if (!itemStore.existsPath(PATH)) {
            return HEADER;
        }
        try (var is = itemStore.readFile(PATH)) {
            var content = new String(is.readAllBytes(), StandardCharsets.UTF_8);
            return content.isEmpty() || content.endsWith("\n") ? content : content + "\n";
        }
    }

    private static String toOneLine(String text) {
        return text.replaceAll("\\R", " ");
    }
}
