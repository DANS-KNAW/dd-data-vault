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

import io.dropwizard.hibernate.UnitOfWork;
import lombok.extern.slf4j.Slf4j;
import nl.knaw.dans.layerstore.DatabaseBackedContentManager;
import nl.knaw.dans.layerstore.Item;
import nl.knaw.dans.layerstore.ItemLocation;
import nl.knaw.dans.layerstore.ItemRecord;
import nl.knaw.dans.layerstore.LayeredItemStore;
import nl.knaw.dans.layerstore.PathList;
import org.hibernate.SessionFactory;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.io.Writer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.TreeMap;
import java.util.stream.Stream;

/**
 * Reads the layer database for an {@link ExportJob}: checks the requested objects, selects the files to export and compares the exported inventories
 * with the copies in the database. The public methods declare their own {@link UnitOfWork}, so an instance must be created with a
 * {@code UnitOfWorkAwareProxyFactory}; they do not call each other.
 */
@Slf4j
public class ExportSelector {
    /**
     * The file in the work directory of a job that lists the root paths of the exported objects, as a {@link PathList}.
     */
    public static final String OBJECT_ROOTS_FILE = "object-roots";

    private static final String PATH_LIST_SUFFIX = ".paths";
    private static final String OBJECT_DECLARATION_PREFIX = "0=ocfl_object_";
    private static final String INVENTORY = "inventory.json";
    private static final String EXTENSIONS = "extensions";

    private final LayeredItemStore layeredItemStore;
    private final DatabaseBackedContentManager databaseBackedContentManager;
    private final SessionFactory sessionFactory;

    public ExportSelector(LayeredItemStore layeredItemStore, DatabaseBackedContentManager databaseBackedContentManager,
        SessionFactory sessionFactory) {
        this.layeredItemStore = layeredItemStore;
        this.databaseBackedContentManager = databaseBackedContentManager;
        this.sessionFactory = sessionFactory;
    }

    /**
     * What the layer database says about a requested object.
     *
     * @param objectId       the id of the object
     * @param objectRootPath the root path of the object
     * @param status         whether the object can be exported
     * @param changedLater   whether the object has changes in layers newer than the last layer of the export
     */
    public record ObjectCheck(String objectId, String objectRootPath, ObjectStatus status, boolean changedLater) {
    }

    public enum ObjectStatus {
        /**
         * The object has files up to and including the last layer of the export.
         */
        OK,
        /**
         * The object has no records in any layer.
         */
        UNKNOWN,
        /**
         * The object only has records in layers newer than the last layer of the export: it was created later.
         */
        NO_FILES_UP_TO_LAYER
    }

    /**
     * The result of {@link #select}.
     *
     * @param fileCountsByLayer the number of files to extract per layer, ordered by layer id
     * @param objectRootCount   the number of exported objects
     */
    public record Selection(TreeMap<Long, Long> fileCountsByLayer, int objectRootCount) {
    }

    /**
     * Checks the requested objects against the layer database.
     *
     * @param upToLayerId     the newest layer to take into account
     * @param objectRootPaths the root paths of the objects, by object id, in the order of the request
     * @return the result per object, in the order given
     */
    @UnitOfWork(readOnly = true)
    public List<ObjectCheck> checkObjects(long upToLayerId, List<ObjectRoot> objectRootPaths) {
        var result = new ArrayList<ObjectCheck>();
        for (var objectRoot : objectRootPaths) {
            var layers = layeredItemStore.findLayersWithRecordsUnder(objectRoot.rootPath());
            ObjectStatus status;
            if (layers.isEmpty()) {
                status = ObjectStatus.UNKNOWN;
            }
            else if (layers.stream().noneMatch(layerId -> layerId <= upToLayerId)) {
                status = ObjectStatus.NO_FILES_UP_TO_LAYER;
            }
            else {
                status = ObjectStatus.OK;
            }
            var changedLater = layers.stream().anyMatch(layerId -> layerId > upToLayerId);
            result.add(new ObjectCheck(objectRoot.objectId(), objectRoot.rootPath(), status, changedLater));
        }
        return result;
    }

    /**
     * An object id with the root path of the object.
     */
    public record ObjectRoot(String objectId, String rootPath) {
    }

    /**
     * Selects the files to export and writes their paths to one {@link PathList} per layer in the work directory, named
     * <code>&lt;layerId&gt;.paths</code>; each path is taken from the newest layer up to and including upToLayerId that has it. Also creates the
     * selected directories under the storage root, so that empty directories are exported as well, and writes the root paths of the exported objects
     * to {@link #OBJECT_ROOTS_FILE}. Path lists of an earlier attempt are replaced.
     * <p>
     * Selected are: the files directly in the storage root, everything under <code>extensions</code>, and everything under the root paths of the
     * objects; or, if objectRootPaths is null, everything.
     *
     * @param upToLayerId     the newest layer to take into account
     * @param objectRootPaths the root paths of the objects to export; null to export everything
     * @param storageRoot     the root directory of the exported storage root; it must exist
     * @param workDir         the work directory of the job; it must exist
     * @return the number of files per layer
     * @throws IOException if writing fails
     */
    @UnitOfWork(readOnly = true)
    public Selection select(long upToLayerId, List<String> objectRootPaths, Path storageRoot, Path workDir) throws IOException {
        deletePathLists(workDir);
        var objectRoots = new LinkedHashSet<String>();
        try (var writer = new PathListWriter(workDir, storageRoot)) {
            if (objectRootPaths == null) {
                try (var locations = layeredItemStore.streamLatestItemLocations(upToLayerId, "")) {
                    writer.writeAll(locations.peek(location -> {
                        if (location.type() == Item.Type.File && fileName(location.path()).startsWith(OBJECT_DECLARATION_PREFIX)) {
                            objectRoots.add(parent(location.path()));
                        }
                    }));
                }
            }
            else {
                writer.writeAll(layeredItemStore.getLatestItemLocationsInDirectory(upToLayerId, "").stream()
                    .filter(location -> location.type() == Item.Type.File));
                try (var locations = layeredItemStore.streamLatestItemLocations(upToLayerId, EXTENSIONS)) {
                    writer.writeAll(locations);
                }
                for (var objectRoot : objectRootPaths) {
                    try (var locations = layeredItemStore.streamLatestItemLocations(upToLayerId, objectRoot)) {
                        writer.writeAll(locations);
                    }
                    objectRoots.add(objectRoot);
                }
            }
            PathList.write(workDir.resolve(OBJECT_ROOTS_FILE), objectRoots);
            return new Selection(writer.getFileCountsByLayer(), objectRoots.size());
        }
        catch (UncheckedIOException e) {
            throw e.getCause();
        }
    }

    /**
     * Returns the path list of a layer in the work directory of a job.
     *
     * @param workDir the work directory of the job
     * @param layerId the id of the layer
     * @return the path of the path list
     */
    public static Path pathList(Path workDir, long layerId) {
        return workDir.resolve(layerId + PATH_LIST_SUFFIX);
    }

    private static void deletePathLists(Path workDir) throws IOException {
        try (var files = Files.list(workDir)) {
            for (var file : files.filter(f -> f.getFileName().toString().endsWith(PATH_LIST_SUFFIX)).toList()) {
                Files.delete(file);
            }
        }
    }

    /**
     * Compares the inventories in the roots of the exported objects (<code>inventory.json</code> and its sidecars) with the copies the database keeps
     * of the records that were exported. A difference is reported, not thrown: the external validator judges the exported storage root.
     *
     * @param upToLayerId     the newest layer taken into account
     * @param objectRootPaths the root paths of the objects
     * @param storageRoot     the root directory of the exported storage root
     * @return a warning for each difference, or for each inventory of which the database has no copy
     * @throws IOException if an exported inventory cannot be read
     */
    @UnitOfWork(readOnly = true)
    public List<String> compareInventories(long upToLayerId, List<String> objectRootPaths, Path storageRoot) throws IOException {
        var warnings = new ArrayList<String>();
        var session = sessionFactory.getCurrentSession();
        for (var objectRoot : objectRootPaths) {
            var inventories = layeredItemStore.getLatestItemLocationsInDirectory(upToLayerId, objectRoot).stream()
                .filter(location -> location.type() == Item.Type.File && isInventory(fileName(location.path())))
                .toList();
            for (var location : inventories) {
                var record = session.get(ItemRecord.class, location.recordId());
                var content = record == null ? null : record.getContent();
                if (record != null) {
                    session.evict(record);
                }
                if (content == null) {
                    warnings.add("The database has no copy of %s (layer %d) to compare with".formatted(location.path(), location.layerId()));
                    continue;
                }
                var exported = storageRoot.resolve(location.path());
                if (!Files.isRegularFile(exported)) {
                    // Reported by the check that all listed files exist
                    continue;
                }
                var expected = databaseBackedContentManager.postRetrieve(location.path(), content);
                if (!Arrays.equals(expected, Files.readAllBytes(exported))) {
                    warnings.add("%s (layer %d) differs from the copy in the database".formatted(location.path(), location.layerId()));
                }
            }
        }
        return warnings;
    }

    private static boolean isInventory(String fileName) {
        return fileName.equals(INVENTORY) || fileName.startsWith(INVENTORY + ".");
    }

    private static String fileName(String path) {
        return path.substring(path.lastIndexOf('/') + 1);
    }

    private static String parent(String path) {
        var slash = path.lastIndexOf('/');
        return slash < 0 ? "" : path.substring(0, slash);
    }

    /**
     * Appends the paths of files to the path list of their layer and creates the directories under the storage root. Locations come grouped by layer
     * mostly, so one path list is open at a time and reopened for appending when the layer changes.
     */
    private static class PathListWriter implements AutoCloseable {
        private final Path workDir;
        private final Path storageRoot;
        private final TreeMap<Long, Long> fileCountsByLayer = new TreeMap<>();
        private long currentLayerId;
        private Writer currentWriter;

        PathListWriter(Path workDir, Path storageRoot) {
            this.workDir = workDir;
            this.storageRoot = storageRoot.toAbsolutePath().normalize();
        }

        void writeAll(Stream<ItemLocation> locations) {
            locations.forEach(location -> {
                try {
                    write(location);
                }
                catch (IOException e) {
                    throw new UncheckedIOException(e);
                }
            });
        }

        private void write(ItemLocation location) throws IOException {
            var target = storageRoot.resolve(location.path()).normalize();
            if (!target.startsWith(storageRoot) || target.equals(storageRoot)) {
                throw new IllegalStateException("Path in the layer database points outside the storage root: '" + location.path() + "'");
            }
            if (location.type() == Item.Type.Directory) {
                // Extracting creates the directories of the files, but empty directories only exist if they are created here
                Files.createDirectories(target);
                return;
            }
            if (currentWriter == null || currentLayerId != location.layerId()) {
                closeCurrent();
                currentLayerId = location.layerId();
                currentWriter = Files.newBufferedWriter(pathList(workDir, currentLayerId), StandardCharsets.UTF_8, StandardOpenOption.CREATE,
                    StandardOpenOption.APPEND);
            }
            PathList.append(currentWriter, location.path());
            fileCountsByLayer.merge(location.layerId(), 1L, Long::sum);
        }

        TreeMap<Long, Long> getFileCountsByLayer() {
            return fileCountsByLayer;
        }

        private void closeCurrent() throws IOException {
            if (currentWriter != null) {
                currentWriter.close();
                currentWriter = null;
            }
        }

        @Override
        public void close() throws IOException {
            closeCurrent();
        }
    }
}
