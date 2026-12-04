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

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.jayway.jsonpath.Configuration;
import com.jayway.jsonpath.JsonPath;
import com.jayway.jsonpath.Option;
import io.dropwizard.lifecycle.Managed;
import io.ocfl.api.OcflRepository;
import io.ocfl.api.exception.NotFoundException;
import io.ocfl.api.exception.OcflExtensionException;
import io.ocfl.api.model.ObjectVersionId;
import io.ocfl.core.OcflRepositoryBuilder;
import io.ocfl.core.extension.UnsupportedExtensionBehavior;
import io.ocfl.core.extension.storage.layout.config.NTupleOmitPrefixStorageLayoutConfig;
import io.ocfl.core.storage.OcflStorage;
import io.ocfl.core.storage.OcflStorageBuilder;
import lombok.AccessLevel;
import lombok.Builder;
import lombok.NonNull;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import nl.knaw.dans.datavault.api.OcflExtensionFileDetailsDto;
import nl.knaw.dans.datavault.api.OcflFileDetailsDto;
import nl.knaw.dans.datavault.api.OcflObjectDetailsDto;
import nl.knaw.dans.datavault.api.OcflObjectVersionDto;
import nl.knaw.dans.datavault.api.OcflUserDto;
import nl.knaw.dans.datavault.api.OcflVersionDetailsDto;
import nl.knaw.dans.datavault.config.InitChecksConfig;
import nl.knaw.dans.datavault.config.RootExtensionsInitChecksConfig;
import nl.knaw.dans.datavault.config.RootExtensionsInitEdit;
import nl.knaw.dans.datavault.db.PurgeJobDao;
import nl.knaw.dans.datavault.db.VaultObjectDao;
import nl.knaw.dans.layerstore.Item;
import nl.knaw.dans.layerstore.ItemsMismatchException;
import nl.knaw.dans.layerstore.LayerConsistencyChecker;
import nl.knaw.dans.layerstore.LayerIdsMismatchException;
import nl.knaw.dans.layerstore.LayerState;
import nl.knaw.dans.layerstore.LayeredItemStore;
import nl.knaw.dans.lib.ocflext.LayeredStorage;
import org.apache.commons.io.FileUtils;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.file.FileVisitResult;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.SimpleFileVisitor;
import java.nio.file.attribute.BasicFileAttributes;
import java.nio.file.attribute.PosixFilePermission;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Optional;
import java.util.Set;
import java.util.function.BiConsumer;
import java.util.UUID;
import java.util.stream.Collectors;

import static java.nio.file.StandardCopyOption.COPY_ATTRIBUTES;
import static java.nio.file.StandardCopyOption.REPLACE_EXISTING;

/**
 * An implementation of {@link RepositoryProvider} that uses the OCFL library to store object versions.
 */
@Slf4j
@RequiredArgsConstructor(access = AccessLevel.PRIVATE) // Builder should be used to create instances
public class OcflRepositoryProvider implements RepositoryProvider, Managed {
    private static final Set<PosixFilePermission> DIR_PERMISSIONS = Set.of(
        PosixFilePermission.OWNER_READ, PosixFilePermission.OWNER_WRITE, PosixFilePermission.OWNER_EXECUTE,
        PosixFilePermission.GROUP_READ, PosixFilePermission.GROUP_WRITE, PosixFilePermission.GROUP_EXECUTE);
    private static final Set<PosixFilePermission> FILE_PERMISSIONS = Set.of(PosixFilePermission.OWNER_READ, PosixFilePermission.OWNER_WRITE,
        PosixFilePermission.GROUP_READ, PosixFilePermission.GROUP_WRITE);
    private static final ObjectMapper MAPPER = new ObjectMapper();

    @NonNull
    private final LayeredItemStore layeredItemStore;

    @NonNull
    private final Path workDir;

    @NonNull
    private final LayerConsistencyChecker layerConsistencyChecker;

    private final Path rootExtensionsSourcePath;
    private final Path rootDocsSourcePath;
    private final List<RootExtensionsInitEdit> rootExtensionsInitEdits;
    private final InitChecksConfig initChecks;
    private final RootExtensionsInitChecksConfig rootExtensionsInitChecks;
    @NonNull
    private final VaultObjectDao vaultObjectDao;
    /**
     * Optional: if set, the startup check of the top layer tolerates items missing on storage that an incomplete purge has deleted.
     */
    private final PurgeJobDao purgeJobDao;

    private OcflRepository ocflRepository;
    private OcflStorage ocflStorage;
    private PropertyRegistryValidator propertyRegistryValidator;
    private ObjectVersionPropertiesValidator objectVersionPropertiesValidator;

    @Builder
    public static OcflRepositoryProvider create(LayeredItemStore itemStore, Path workDir, LayerConsistencyChecker layerConsistencyChecker,
        Path rootExtensionsSourcePath, Path rootDocsSourcePath, List<RootExtensionsInitEdit> rootExtensionsInitEdits, InitChecksConfig initChecks,
        RootExtensionsInitChecksConfig rootExtensionsInitChecks, @NonNull VaultObjectDao vaultObjectDao, PurgeJobDao purgeJobDao) {
        return new OcflRepositoryProvider(itemStore, workDir, layerConsistencyChecker, rootExtensionsSourcePath, rootDocsSourcePath,
            rootExtensionsInitEdits, initChecks,
            rootExtensionsInitChecks, vaultObjectDao, purgeJobDao);
    }

    private static Object getNodeToReplace(RootExtensionsInitEdit edit, Object matchesRaw) {
        List<?> matches = matchesRaw instanceof List ? (List<?>) matchesRaw : List.of(matchesRaw);
        if (matches.isEmpty()) {
            throw new IllegalStateException("JSONPath did not match any nodes: " + edit.getJsonPath() + " in file " + edit.getFile());
        }
        if (matches.size() != 1) {
            throw new IllegalStateException(
                "JSONPath matched multiple nodes (" + matches.size() + ") for " + edit.getJsonPath() + " in file " + edit.getFile());
        }
        var current = matches.get(0);
        return current;
    }

    @Override
    public void addVersion(String objectId, int version, Path objectVersionDirectory) {
        log.debug("Adding version import directory {} to object {} as version v{}", objectVersionDirectory, objectId, version);
        if (ocflRepository == null) {
            throw new IllegalStateException("OCFL repository is not yet started");
        }
        var versionInfoFile = objectVersionDirectory.resolveSibling(objectVersionDirectory.getFileName().toString() + ".json");
        var reader = createVersionInfoJsonReader(versionInfoFile);
        // Validate custom properties against the storage-root property registry before writing anything
        propertyRegistryValidator.validate(reader.getObjectVersionProperties());

        // Precompute candidate object_version_properties for the new version and validate against schema
        var ovp = new ObjectVersionProperties(layeredItemStore, ocflStorage.objectRootPath(objectId));
        try {
            ovp.load();
            reader.getObjectVersionProperties().forEach((key, value) -> ovp.putProperty(version, key, value));
            objectVersionPropertiesValidator.validate(ovp.getProperties());
        }
        catch (IOException e) {
            throw new RuntimeException("Failed to prepare object version properties", e);
        }

        // putObject wants the version number of HEAD, so we need to subtract 1 from the version number
        ocflRepository.putObject(ObjectVersionId.version(objectId, version - 1), objectVersionDirectory, reader.getVersionInfo());
        ovp.save();

        var existing = vaultObjectDao.findByObjectId(objectId);
        var now = Instant.now();
        if (existing.isPresent()) {
            var obj = existing.get();
            obj.setUpdatedAt(now);
            obj.setIngested(true);
            vaultObjectDao.save(obj);
        }
        else {
            vaultObjectDao.save(VaultObject.builder()
                .objectId(objectId)
                .createdAt(now)
                .updatedAt(now)
                .ingested(true)
                .build());
        }
    }

    @Override
    public Optional<Exception> importObject(String objectId, ImportOperation operation) {
        vaultObjectDao.lockObject(objectId);
        var existing = vaultObjectDao.findByObjectId(objectId);
        if (existing.isPresent() && existing.get().isBlocked()) {
            return Optional.of(new IllegalStateException("Object is blocked: " + objectId));
        }
        try {
            operation.run(this);
            return Optional.empty();
        }
        catch (Exception e) {
            var now = Instant.now();
            var object = vaultObjectDao.findByObjectId(objectId).orElseGet(() -> VaultObject.builder()
                .objectId(objectId).createdAt(now).updatedAt(now).build());
            object.setBlocked(true);
            object.setUpdatedAt(now);
            vaultObjectDao.save(object);
            return Optional.of(e);
        }
    }

    @Override
    public Optional<Boolean> isObjectBlocked(String objectId) {
        return vaultObjectDao.findByObjectId(objectId).map(VaultObject::isBlocked);
    }

    @Override
    public Optional<Boolean> clearObjectBlock(String objectId) {
        vaultObjectDao.lockObject(objectId);
        return vaultObjectDao.findByObjectId(objectId).map(object -> {
            object.setBlocked(false);
            object.setUpdatedAt(Instant.now());
            vaultObjectDao.save(object);
            return false;
        });
    }

    @Override
    public Optional<Boolean> blockObject(String objectId) {
        vaultObjectDao.lockObject(objectId);
        return vaultObjectDao.findByObjectId(objectId).map(object -> {
            object.setBlocked(true);
            object.setUpdatedAt(Instant.now());
            vaultObjectDao.save(object);
            return true;
        });
    }

    @Override
    public PurgeCheck checkPurge(String objectId) {
        if (ocflRepository == null) {
            throw new IllegalStateException("OCFL repository is not yet started");
        }
        if (!ocflRepository.containsObject(objectId)) {
            return PurgeCheck.notFound();
        }
        if (!isObjectBlocked(objectId).orElse(false)) {
            return PurgeCheck.notBlocked();
        }
        var layers = layeredItemStore.findLayersWithRecordsUnder(ocflStorage.objectRootPath(objectId));
        var notOpen = layers.stream()
            .filter(layerId -> layeredItemStore.getStagedLayerState(layerId).orElse(LayerState.ARCHIVED) != LayerState.OPEN)
            .toList();
        return notOpen.isEmpty() ? PurgeCheck.ok(layers) : PurgeCheck.layersNotOpen(notOpen);
    }

    @Override
    public String getObjectRootPath(String objectId) {
        if (ocflStorage == null) {
            throw new IllegalStateException("OCFL repository is not yet started");
        }
        return ocflStorage.objectRootPath(objectId);
    }

    @Override
    public PurgeCheck purgeObject(String objectId, String reason, UUID jobId) throws IOException {
        vaultObjectDao.lockObject(objectId);
        var check = checkPurge(objectId);
        if (!check.isOk()) {
            return check;
        }
        log.info("Purging object {} from layers {}", objectId, check.layers());
        ocflRepository.purgeObject(objectId);
        new StorageRootChangelog(layeredItemStore).appendPurge(Instant.now(), objectId, reason, jobId);
        // Last change, so that an interrupted purge still finds the object blocked when it is resumed
        vaultObjectDao.findByObjectId(objectId).ifPresent(vaultObjectDao::delete);
        var topLayerId = layeredItemStore.getTopLayerId();
        return PurgeCheck.ok(check.layers().stream().filter(layerId -> !layerId.equals(topLayerId)).toList());
    }

    @Override
    public Optional<OcflObjectVersionDto> getOcflObjectVersion(String objectId, int version) {
        try {
            var versionInfo = ocflRepository.getObject(ObjectVersionId.version(objectId, version));
            return Optional.of(new OcflObjectVersionDto()
                .versionNumber(version).created(versionInfo.getCreated()));
        }
        catch (NotFoundException e) {
            return Optional.empty();
        }
    }

    @Override
    public List<String> listObjectIds(Integer limit, Integer offset) {
        return vaultObjectDao.findObjectIds(limit, offset);
    }

    @Override
    public List<String> listObjectIds(Integer limit, Integer offset, Boolean blocked, Boolean ingested) {
        return vaultObjectDao.findObjectIds(limit, offset, blocked, ingested);
    }

    @Override
    public Optional<OcflObjectDetailsDto> describeObject(String objectId) {
        try {
            var details = ocflRepository.describeObject(objectId);
            return Optional.of(new OcflObjectDetailsDto()
                .id(details.getId())
                .rootPath(ocflStorage.objectRootPath(objectId))
                .headVersionNum(details.getHeadVersionNum().toString())
                .digestAlgorithm(details.getDigestAlgorithm().getOcflName())
                .objectOcflVersion(details.getObjectOcflVersion().toString()));
        }
        catch (NotFoundException e) {
            return Optional.empty();
        }
    }

    @Override
    public Optional<OcflVersionDetailsDto> getVersionDetails(String objectId, String versionNumber) {
        try {
            var details = versionNumber == null ?
                ocflRepository.describeVersion(ObjectVersionId.head(objectId)) :
                ocflRepository.describeVersion(ObjectVersionId.version(objectId, versionNumber));
            var user = details.getVersionInfo() != null && details.getVersionInfo().getUser() != null ? new OcflUserDto()
                .name(details.getVersionInfo().getUser().getName())
                .address(details.getVersionInfo().getUser().getAddress()) : null;

            return Optional.of(new OcflVersionDetailsDto()
                .objectId(details.getObjectId())
                .versionNum(details.getVersionNum().toString())
                .created(details.getCreated())
                .message(details.getVersionInfo() != null ? details.getVersionInfo().getMessage() : null)
                .user(user));
        }
        catch (NotFoundException e) {
            return Optional.empty();
        }
    }

    @Override
    public Optional<List<OcflFileDetailsDto>> listFiles(String objectId, String versionNumber) {
        try {
            var objectVersionId = versionNumber == null ? ObjectVersionId.head(objectId) : ObjectVersionId.version(objectId, versionNumber);
            var objectVersion = ocflRepository.getObject(objectVersionId);
            var files = objectVersion.getFiles().stream()
                .map(this::mapToFileDetailsDto)
                .collect(Collectors.toList());
            return Optional.of(files);
        }
        catch (NotFoundException e) {
            return Optional.empty();
        }
    }

    @Override
    public List<OcflExtensionFileDetailsDto> listExtensionFiles(String objectId) {
        if (ocflRepository == null) {
            throw new IllegalStateException("OCFL repository is not yet started");
        }
        if (!ocflRepository.containsObject(objectId)) {
            throw new NoSuchElementException("OCFL object not found: " + objectId);
        }

        try {
            var objectRoot = ocflStorage.objectRootPath(objectId);
            var extensionsPath = Path.of(objectRoot).resolve("extensions").toString();

            if (!layeredItemStore.existsPathLike(extensionsPath)) {
                return List.of();
            }

            return layeredItemStore.listRecursive(extensionsPath).stream()
                .filter(item -> item.getType() == Item.Type.File)
                .map(item -> {
                    var rel = Path.of(extensionsPath).relativize(Path.of(item.getPath())).toString();
                    return new OcflExtensionFileDetailsDto()
                        .path(rel)
                        .storageRelativePath(item.getPath());
                })
                .collect(Collectors.toList());
        }
        catch (IOException e) {
            throw new RuntimeException("Failed to list extension files for object " + objectId, e);
        }
    }

    @Override
    public InputStream getExtensionFile(String objectId, String path) {
        if (ocflRepository == null) {
            throw new IllegalStateException("OCFL repository is not yet started");
        }
        if (!ocflRepository.containsObject(objectId)) {
            throw new NoSuchElementException("OCFL object not found: " + objectId);
        }

        try {
            var objectRoot = ocflStorage.objectRootPath(objectId);
            var fullPath = Path.of(objectRoot).resolve("extensions").resolve(path).toString();

            return layeredItemStore.readFile(fullPath);
        }
        catch (NoSuchFileException e) {
            throw new NoSuchElementException("Extension file not found: " + path + " in object " + objectId, e);
        }
        catch (IOException e) {
            throw new RuntimeException("Error reading extension file: " + path + " in object " + objectId, e);
        }
    }

    @Override
    public Map<String, Object> getObjectVersionProperties(String objectId, String versionNumber) {
        var version = resolveExistingVersion(objectId, versionNumber);
        return loadObjectVersionProperties(objectId).getVersionProperties(version);
    }

    @Override
    public void setObjectVersionProperty(String objectId, String versionNumber, @NonNull String name, @NonNull Object value) {
        editObjectVersionProperties(objectId, versionNumber, (properties, version) -> properties.putProperty(version, name, value));
    }

    @Override
    public void deleteObjectVersionProperty(String objectId, String versionNumber, @NonNull String name) {
        editObjectVersionProperties(objectId, versionNumber, (properties, version) -> {
            if (!properties.removeProperty(version, name)) {
                throw new NoSuchElementException("Property '" + name + "' not found in version v" + version + " of object " + objectId);
            }
            // Checked here for a clear message; the validation of the result would also refuse it, but describe it as a missing property
            if (propertyRegistryValidator.isRequired(name)) {
                throw new IllegalArgumentException("Property '" + name + "' is required by the property registry and cannot be deleted");
            }
        });
    }

    /**
     * Applies an edit to the object version properties of an existing object version. The object is locked for the duration of the current
     * transaction, so that the edit cannot interfere with an import of the same object. The result is validated before anything is written.
     */
    private void editObjectVersionProperties(String objectId, @NonNull String versionNumber, BiConsumer<ObjectVersionProperties, Long> edit) {
        vaultObjectDao.lockObject(objectId);
        if (vaultObjectDao.findByObjectId(objectId).map(VaultObject::isBlocked).orElse(false)) {
            throw new IllegalStateException("Object is blocked: " + objectId);
        }
        var version = resolveExistingVersion(objectId, versionNumber);
        var properties = loadObjectVersionProperties(objectId);
        edit.accept(properties, version);
        propertyRegistryValidator.validate(toJsonNodes(properties.getVersionProperties(version)));
        objectVersionPropertiesValidator.validate(properties.getProperties());
        properties.save();
        log.info("Updated object version properties of version v{} of object {}", version, objectId);
    }

    /**
     * Checks that the version exists and returns its number.
     *
     * @param objectId      the object id
     * @param versionNumber the version number in OCFL format, or null for the head version
     * @return the version number as a long
     * @throws NoSuchElementException   if the object or version does not exist
     * @throws IllegalArgumentException if the version number is invalid
     */
    private long resolveExistingVersion(String objectId, String versionNumber) {
        if (ocflRepository == null) {
            throw new IllegalStateException("OCFL repository is not yet started");
        }
        var objectVersionId = versionNumber == null ? ObjectVersionId.head(objectId) : ObjectVersionId.version(objectId, versionNumber);
        try {
            return ocflRepository.describeVersion(objectVersionId).getVersionNum().getVersionNum();
        }
        catch (NotFoundException e) {
            throw new NoSuchElementException("Object or version not found: " + objectVersionId);
        }
        catch (OcflExtensionException e) {
            // The storage layout cannot map the object ID to a path (e.g. it lacks the ':' delimiter), so the object cannot exist
            throw new NoSuchElementException("Object not found: " + objectId + " (" + e.getMessage() + ")");
        }
    }

    private ObjectVersionProperties loadObjectVersionProperties(String objectId) {
        var properties = new ObjectVersionProperties(layeredItemStore, ocflStorage.objectRootPath(objectId));
        try {
            properties.load();
        }
        catch (IOException e) {
            throw new UncheckedIOException("Failed to load object version properties of object " + objectId, e);
        }
        return properties;
    }

    private Map<String, JsonNode> toJsonNodes(Map<String, Object> properties) {
        var result = new HashMap<String, JsonNode>();
        properties.forEach((key, value) -> result.put(key, MAPPER.valueToTree(value)));
        return result;
    }

    private OcflFileDetailsDto mapToFileDetailsDto(io.ocfl.api.model.OcflObjectVersionFile file) {
        return new OcflFileDetailsDto()
            .path(file.getPath())
            .storageRelativePath(file.getStorageRelativePath())
            .fixity(file.getFixity().entrySet().stream()
                .collect(Collectors.toMap(e -> e.getKey().getOcflName(), Map.Entry::getValue)));
    }

    private VersionInfoJsonReader createVersionInfoJsonReader(Path versionPropertiesFile) {
        try {
            return new VersionInfoJsonReader(versionPropertiesFile);
        }
        catch (IOException e) {
            throw new RuntimeException("Failed to read version info JSON file from " + versionPropertiesFile, e);
        }
    }

    @Override
    public void start() {
        log.info("Starting OCFL repository provider");
        var layeredStorage = new LayeredStorage(initTopLayer(layeredItemStore));
        performInitChecks(layeredItemStore);
        ocflStorage = new OcflStorageBuilder().storage(layeredStorage).build();
        var layoutConfig = new NTupleOmitPrefixStorageLayoutConfig().setDelimiter(":").setTupleSize(3); // TODO: make configurable
        try {
            ocflRepository = new OcflRepositoryBuilder()
                .unsupportedExtensionBehavior(UnsupportedExtensionBehavior.WARN)
                .ignoreUnsupportedExtensions(Set.of("object-version-properties", "property-registry", "packaging-format-registry"))
                .defaultLayoutConfig(layoutConfig)
                .inventoryCache(null)
                .storage(ocflStorage)
                .workDir(Files.createDirectories(workDir)).build();

            addExtensions();
            addRootDocs();
            propertyRegistryValidator = new PropertyRegistryValidator(layeredItemStore);
            objectVersionPropertiesValidator = new ObjectVersionPropertiesValidator(layeredItemStore);

            if (getRootExtensionsInitChecks().isPropertyRegistry()) {
                log.info("Validating OCFL repository property registry");
                propertyRegistryValidator.validate();
                log.info("OCFL repository property registry OK");
            }
            else {
                log.warn("Validation of the root extension 'property-registry' has been disabled.");
            }
            if (getRootExtensionsInitChecks().isPackagingFormatRegistry()) {
                PackagingFormatRegistryValidator packagingFormatRegistryValidator = new PackagingFormatRegistryValidator(layeredItemStore);
                log.info("Validating OCFL repository packaging format registry");
                packagingFormatRegistryValidator.validate();
                log.info("OCFL repository packaging format registry OK");
            }
            else {
                log.warn("Validation of the root extension 'packaging-format-registry' has been disabled.");
            }

            log.info("OCFL repository provider started");
        }
        catch (Exception e) {
            throw new RuntimeException("Failed to create OCFL repository", e);
        }
    }

    private LayeredItemStore initTopLayer(LayeredItemStore layeredItemStore) {
        try {
            if (layeredItemStore.getTopLayerId() == null) {
                layeredItemStore.newTopLayer();
            }
            return layeredItemStore;
        }
        catch (IOException e) {
            throw new RuntimeException("Failed to initialize top layer", e);
        }
    }

    private void performInitChecks(LayeredItemStore layeredItemStore) {
        try {
            // A deletion of an empty layer that was interrupted after the layer was removed from storage leaves its root record behind
            layeredItemStore.removeRecordsOfDeletedLayers();
            if (initChecks.isLayerIds()) {
                log.info("Checking layer IDs consistency between storage and database...");
                layeredItemStore.checkSameLayersOnStorageAndDb();
                log.info("Layer IDs OK.");
            }
            else {
                log.warn("Initial check of layer IDs consistency between storage and database has been disabled.");
            }
            if (initChecks.isTopLayerListingRecords()) {
                log.info("Checking top layer listing records consistency...");
                if (checkTopLayerListingRecords(layeredItemStore.getTopLayerId())) {
                    log.info("Top layer listing records OK.");
                }
            }
            else {
                log.warn("Initial check of top layer listing records consistency has been disabled.");
            }
        }
        catch (IOException | LayerIdsMismatchException | ItemsMismatchException e) {
            throw new IllegalStateException("Initialization check revealed consistency issues", e);
        }
    }

    /*
     * A purge deletes the files of an object from storage and writes the changelog before its changes to the database are committed. If it is
     * interrupted or fails halfway, the database is rolled back: the files that were already deleted are missing on storage, and a changelog that
     * the top layer did not have yet is missing in the database. Those items are left out of the check, so that the service can start and the purge
     * job, or a new purge of the object, can complete the purge (the next entry in the changelog overwrites it with the copy in the database plus the
     * entry). Any other mismatch still fails the check. Returns whether the top layer matches the database completely.
     */
    private boolean checkTopLayerListingRecords(long topLayerId) throws IOException, ItemsMismatchException {
        try {
            layerConsistencyChecker.check(topLayerId);
            return true;
        }
        catch (ItemsMismatchException e) {
            var rootPaths = purgeJobDao == null ? List.<String> of() : purgeJobDao.findRootPathsOfIncompletePurges();
            if (rootPaths.isEmpty()) {
                throw e;
            }
            var unexplainedMissingInDb = e.getMissingInDb().stream().filter(item -> !item.getPath().equals(StorageRootChangelog.PATH)).toList();
            var unexplainedMissingInStorage = e.getMissingInStorage().stream().filter(item -> !isDeletedByPurge(item, rootPaths)).toList();
            if (!unexplainedMissingInDb.isEmpty() || !unexplainedMissingInStorage.isEmpty()) {
                throw new ItemsMismatchException(unexplainedMissingInDb, unexplainedMissingInStorage);
            }
            log.warn("Top layer {} does not match the database, but only in items of unfinished or failed purges of objects with root paths {}: "
                    + "missing in database: {}, missing on storage: {} item(s). The purge job, or a new purge of these objects, completes the purge",
                topLayerId, rootPaths, e.getMissingInDb(), e.getMissingInStorage().size());
            return false;
        }
    }

    private static boolean isDeletedByPurge(Item item, List<String> rootPaths) {
        var path = item.getPath();
        return rootPaths.stream().anyMatch(rootPath -> path.equals(rootPath) || path.startsWith(rootPath + "/")
            // A purge also deletes the parent directories that it leaves empty
            || (item.getType() == Item.Type.Directory && rootPath.startsWith(path + "/")));
    }

    private void addExtensions() throws IOException {
        Path tempExtensionsPath = workDir.resolve("extensions");
        if (rootExtensionsSourcePath != null) {
            if (Files.exists(rootExtensionsSourcePath)) {
                log.info("Copying storage root extensions from {} to the extensions directory", rootExtensionsSourcePath);
                copyDirectoryAndSetPermissions(rootExtensionsSourcePath, tempExtensionsPath);
                // Apply initialization edits if configured
                applyRootExtensionsInitEdits(tempExtensionsPath);
                try (var stream = Files.list(tempExtensionsPath)) {
                    stream.forEach(path -> {
                        try {
                            if (Files.isDirectory(path)) {
                                var extensionPath = "extensions/" + path.getFileName().toString();
                                if (layeredItemStore.existsPathLike(extensionPath)) {
                                    log.info("Extension {} already exists in the OCFL repository, skipping", extensionPath);
                                }
                                else {
                                    layeredItemStore.moveDirectoryInto(path, extensionPath);
                                }
                            }
                        }
                        catch (IOException e) {
                            throw new RuntimeException("Failed to move directory " + path + " into extensions directory", e);
                        }
                    });
                }
                finally {
                    FileUtils.deleteQuietly(tempExtensionsPath.toFile());
                }
            }
            else {
                throw new IllegalStateException("Root extensions source path " + rootExtensionsSourcePath + " does not exist");
            }
        }
        else {
            log.info("Root extensions source path is not set, no extensions will be copied to the OCFL repository");
        }
    }

    private void addRootDocs() throws IOException {
        if (rootDocsSourcePath != null) {
            if (Files.exists(rootDocsSourcePath)) {
                log.info("Copying storage root docs from {} into the OCFL storage root (non-recursive)", rootDocsSourcePath);
                try (var stream = Files.list(rootDocsSourcePath)) {
                    for (Path entry : stream.toList()) {
                        if (Files.isDirectory(entry)) {
                            throw new IllegalStateException(
                                "Root docs source path must contain only files, found subdirectory: " + entry.getFileName());
                        }
                        if (layeredItemStore.existsPathLike(entry.getFileName().toString())) {
                            log.info("Skipping root doc file {} because it already exists in the OCFL repository", entry.getFileName());
                            continue;
                        }
                        var destFileName = entry.getFileName().toString();
                        try (var is = Files.newInputStream(entry)) {
                            layeredItemStore.writeFile(destFileName, is);
                        }
                    }
                }
            }
            else {
                throw new IllegalStateException("Root docs source path " + rootDocsSourcePath + " does not exist");
            }
        }
        else {
            log.info("Root docs source path is not set, no docs will be copied to the OCFL repository");
        }
    }

    private void copyDirectoryAndSetPermissions(Path source, Path target) throws IOException {
        if (Files.exists(target)) {
            FileUtils.deleteDirectory(target.toFile());
        }
        Files.walkFileTree(source, new SimpleFileVisitor<>() {

            @Override
            public FileVisitResult preVisitDirectory(Path dir, BasicFileAttributes attrs) throws IOException {
                Path targetDir = target.resolve(source.relativize(dir));
                if (!Files.exists(targetDir)) {
                    Files.createDirectory(targetDir);
                    Files.setPosixFilePermissions(targetDir, DIR_PERMISSIONS);
                }
                return FileVisitResult.CONTINUE;
            }

            @Override
            public FileVisitResult visitFile(Path file, BasicFileAttributes attrs) throws IOException {
                Path targetFile = target.resolve(source.relativize(file));
                Files.copy(file, targetFile, REPLACE_EXISTING, COPY_ATTRIBUTES);
                // Set permissions to rw for owner and group, and none for others
                Files.setPosixFilePermissions(targetFile, FILE_PERMISSIONS);
                return FileVisitResult.CONTINUE;
            }
        });
    }

    private void applyRootExtensionsInitEdits(Path tempExtensionsPath) throws IOException {
        var edits = getRootExtensionsInitEdits();
        if (edits.isEmpty()) {
            return;
        }
        var jsonPathConf = Configuration.builder().options(Option.DEFAULT_PATH_LEAF_TO_NULL).build();
        for (var edit : edits) {
            var targetFile = tempExtensionsPath.resolve(edit.getFile());
            if (!Files.exists(targetFile)) {
                throw new IllegalStateException("Root extension init edit target does not exist: " + edit.getFile());
            }
            var content = Files.readString(targetFile);
            var document = JsonPath.parse(content, jsonPathConf);
            var matchesRaw = document.read(edit.getJsonPath());
            var current = getNodeToReplace(edit, matchesRaw);
            var replacement = edit.getValue();
            if (!isTypeCompatible(current, replacement)) {
                throw new IllegalStateException("Type mismatch for JSONPath " + edit.getJsonPath() + " in file " + edit.getFile() +
                    ": existing type is " + current.getClass().getSimpleName() +
                    ", replacement type is " + replacement.getClass().getSimpleName());
            }
            document.set(edit.getJsonPath(), replacement);
            var updated = document.jsonString();
            Files.writeString(targetFile, updated);
            log.info("Applied root extension init edit on {} at {}", edit.getFile(), edit.getJsonPath());
        }
    }

    private boolean isTypeCompatible(Object current, Object replacement) {
        if (current == null || replacement == null) {
            // Allow setting null or replacing a null with any type
            return true;
        }
        var currentClass = current.getClass();
        var replClass = replacement.getClass();
        // Allow numeric replacements across numeric types
        if (Number.class.isAssignableFrom(currentClass) && Number.class.isAssignableFrom(replClass)) {
            return true;
        }
        // Allow boolean to boolean
        if (current instanceof Boolean && replacement instanceof Boolean) {
            return true;
        }
        // Allow string to string
        if (current instanceof CharSequence && replacement instanceof CharSequence) {
            return true;
        }
        // Allow map to map
        if (current instanceof Map && replacement instanceof Map) {
            return true;
        }
        // Allow list to list
        if (current instanceof List && replacement instanceof List) {
            return true;
        }
        // Otherwise, types are incompatible
        return false;
    }

    private List<RootExtensionsInitEdit> getRootExtensionsInitEdits() {
        return rootExtensionsInitEdits != null ? rootExtensionsInitEdits : List.of();
    }

    private RootExtensionsInitChecksConfig getRootExtensionsInitChecks() {
        if (rootExtensionsInitChecks == null) {
            var defaults = new RootExtensionsInitChecksConfig();
            defaults.setPropertyRegistry(true);
            defaults.setPackagingFormatRegistry(true);
            return defaults;
        }
        return rootExtensionsInitChecks;
    }
}
