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

import io.dropwizard.lifecycle.Managed;
import nl.knaw.dans.datavault.api.OcflExtensionFileDetailsDto;
import nl.knaw.dans.datavault.api.OcflFileDetailsDto;
import nl.knaw.dans.datavault.api.OcflObjectDetailsDto;
import nl.knaw.dans.datavault.api.OcflObjectVersionDto;
import nl.knaw.dans.datavault.api.OcflVersionDetailsDto;

import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Optional;
import java.util.UUID;

/**
 * Provides access to the repository.
 */
public interface RepositoryProvider extends Managed {

    /**
     * Adds a new version to the object identified by the given object id. If the object does not exist yet, it will be created. Note that the version
     * number must be the next version number in the sequence of versions for the object.
     *
     * @param objectId               The identifier of the object
     * @param version                The version number of the new version
     * @param objectVersionDirectory The directory containing the new version of the object
     */
    void addVersion(String objectId, int version, Path objectVersionDirectory);

    @FunctionalInterface
    interface ImportOperation {
        void run(RepositoryProvider provider) throws Exception;
    }

    Optional<Exception> importObject(String objectId, ImportOperation operation);

    Optional<Boolean> isObjectBlocked(String objectId);

    Optional<Boolean> clearObjectBlock(String objectId);

    /**
     * Blocks the object, so that the import of new versions of it is refused until the block is cleared. Blocking an object that is already blocked
     * succeeds as well.
     *
     * @param objectId The identifier of the object
     * @return true if the object is now blocked; empty if the object has no record in the vault_object table
     */
    Optional<Boolean> blockObject(String objectId);

    List<String> listObjectIds(Integer limit, Integer offset, Boolean blocked, Boolean ingested);

    /**
     * Checks whether the object can be purged: it must exist in the OCFL repository, be blocked, and every layer that contains it must be OPEN. The
     * state of the layers is determined from their staging directories, without contacting the archive. Nothing is changed.
     *
     * @param objectId The identifier of the object
     * @return the first problem found, in the order given above; if there is none, the layers that contain the object
     */
    PurgeCheck checkPurge(String objectId);

    /**
     * Returns the root path of the object, relative to the storage root, according to the storage layout. The object does not need to exist.
     *
     * @param objectId The identifier of the object
     * @return the root path
     */
    String getObjectRootPath(String objectId);

    /**
     * Purges the object: removes it from every layer, appends an entry to the changelog in the storage root and deletes its record from the
     * vault_object table (which also removes the block). Takes the object lock and repeats the checks of {@link #checkPurge(String)} first; if one
     * fails, nothing is changed. The caller must make sure that no import runs and no new top layer is created at the same time.
     *
     * @param objectId The identifier of the object
     * @param reason   Why the object is purged, for the changelog
     * @param jobId    The id of the purge job, for the changelog; may be null
     * @return the outcome; if the object was purged, the layers other than the top layer from which it was removed
     * @throws IOException if an I/O error occurs; the database changes are then rolled back, but directories already deleted from the layers stay
     *                     deleted until the purge is repeated
     */
    PurgeCheck purgeObject(String objectId, String reason, UUID jobId) throws IOException;

    /**
     * Retrieves the version information for the object identified by the given object id and version number.
     *
     * @param objectId The identifier of the object
     * @param version  The version number of the object
     * @return the version information for the object
     */
    Optional<OcflObjectVersionDto> getOcflObjectVersion(String objectId, int version);

    /**
     * Lists object IDs in the vault with pagination.
     *
     * @param limit  the maximum number of object IDs to return (or null for no limit)
     * @param offset the number of object IDs to skip (or null / 0 for no offset)
     * @return a list of object IDs
     */
    List<String> listObjectIds(Integer limit, Integer offset);

    /**
     * Gets a detailed overview of an object.
     *
     * @param objectId The identifier of the object
     * @return the object details
     */
    Optional<OcflObjectDetailsDto> describeObject(String objectId);

    /**
     * Returns the details of a specific version of an object.
     *
     * @param objectId      The identifier of the object
     * @param versionNumber The version number or "latest"
     * @return the version details
     */
    Optional<OcflVersionDetailsDto> getVersionDetails(String objectId, String versionNumber);

    /**
     * Returns the files in a specific version of an object.
     *
     * @param objectId      The identifier of the object
     * @param versionNumber The version number or "latest"
     * @return the files in the specified version
     */
    Optional<List<OcflFileDetailsDto>> listFiles(String objectId, String versionNumber);

    /**
     * Lists all files below the OCFL object's `extensions/` directory.
     *
     * @param objectId The identifier of the object
     * @return the extension files
     * @throws NoSuchElementException when the object does not exist
     */
    List<OcflExtensionFileDetailsDto> listExtensionFiles(String objectId) throws NoSuchElementException;

    /**
     * Returns the content of a specific extension file (path is relative to `extensions/`).
     *
     * @param objectId The identifier of the object
     * @param path     The path to the extension file
     * @return the content of the extension file
     * @throws NoSuchElementException when the object or the file does not exist
     */
    InputStream getExtensionFile(String objectId, String path) throws NoSuchElementException;

    /**
     * Returns the object version properties of a version of an object, as recorded by the object-version-properties extension.
     *
     * @param objectId      The identifier of the object
     * @param versionNumber The version number in OCFL format (e.g. 'v1'), or null for the head version
     * @return the properties of the version; an empty map if none are recorded
     * @throws NoSuchElementException   when the object or the version does not exist
     * @throws IllegalArgumentException when the version number is invalid
     */
    Map<String, Object> getObjectVersionProperties(String objectId, String versionNumber) throws NoSuchElementException;

    /**
     * Adds or replaces an object version property. The resulting properties of the version are validated against the property registry and the
     * resulting object_version_properties.json is validated against its schema before anything is written.
     *
     * @param objectId      The identifier of the object
     * @param versionNumber The version number in OCFL format (e.g. 'v1')
     * @param name          The name of the property
     * @param value         The new value; a JSON-compatible value (String, Number, Boolean, List or Map)
     * @throws NoSuchElementException   when the object or the version does not exist
     * @throws IllegalArgumentException when the version number is invalid or the result is invalid
     * @throws IllegalStateException    when the object is blocked
     */
    void setObjectVersionProperty(String objectId, String versionNumber, String name, Object value);

    /**
     * Removes an object version property. The resulting properties of the version are validated against the property registry before anything is
     * written, so a required property cannot be removed.
     *
     * @param objectId      The identifier of the object
     * @param versionNumber The version number in OCFL format (e.g. 'v1')
     * @param name          The name of the property
     * @throws NoSuchElementException   when the object, the version or the property does not exist
     * @throws IllegalArgumentException when the version number is invalid or the result is invalid
     * @throws IllegalStateException    when the object is blocked
     */
    void deleteObjectVersionProperty(String objectId, String versionNumber, String name);
}
