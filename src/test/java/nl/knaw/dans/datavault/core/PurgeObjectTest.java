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

import io.dropwizard.testing.junit5.DAOTestExtension;
import io.dropwizard.testing.junit5.DropwizardExtensionsSupport;
import nl.knaw.dans.datavault.config.InitChecksConfig;
import nl.knaw.dans.datavault.config.RootExtensionsInitChecksConfig;
import nl.knaw.dans.datavault.core.PurgeJob.Result;
import nl.knaw.dans.datavault.db.PurgeJobDao;
import nl.knaw.dans.datavault.db.PurgeJobDao.CreateResult;
import nl.knaw.dans.datavault.db.UuidAsCharH2Dialect;
import nl.knaw.dans.datavault.db.VaultObjectDao;
import nl.knaw.dans.layerstore.ItemRecord;
import nl.knaw.dans.layerstore.ItemsMismatchException;
import nl.knaw.dans.layerstore.LayerDatabaseImpl;
import nl.knaw.dans.layerstore.LayerState;
import nl.knaw.dans.layerstore.LayeredItemStore;
import nl.knaw.dans.layerstore.ZipArchiveProvider;
import nl.knaw.dans.lib.ocflext.StoreInventoryDbBackedContentManager;
import nl.knaw.dans.lib.util.PersistenceProviderImpl;
import org.apache.commons.io.FileUtils;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;

import java.io.IOException;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.Callable;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.spy;

/**
 * Tests the purge of an object end to end: the purge job, the repository provider, the item store and the database. Each call to the repository
 * provider and the DAO runs in a transaction of its own, as the units of work do in the service.
 */
@ExtendWith(DropwizardExtensionsSupport.class)
public class PurgeObjectTest extends AbstractTestFixture {
    private static final String OBJECT_ID = "urn:nbn:o1";
    private static final String OTHER_OBJECT_ID = "urn:nbn:o2";

    private final DAOTestExtension db = DAOTestExtension.newBuilder()
        .addEntityClass(ItemRecord.class)
        .addEntityClass(VaultObject.class)
        .addEntityClass(PurgeJob.class)
        .setProperty("hibernate.dialect", UuidAsCharH2Dialect.class.getName())
        .build();

    private VaultObjectDao vaultObjectDao;
    private LayeredItemStore itemStore;
    private OcflRepositoryProvider ocflRepositoryProvider;
    private RepositoryProvider provider;
    private PurgeJobDao purgeJobDao;
    private final ImportPurgeGate gate = new ImportPurgeGate();
    private Path rootDocsPath;

    @BeforeEach
    public void setUp() throws Exception {
        super.setUp();
        rootDocsPath = testDir.resolve("root-docs");
        FileUtils.copyDirectory(Path.of("target/dans-ocfl-extensions/extension-docs/").toFile(), rootDocsPath.toFile());
        FileUtils.copyDirectory(Path.of("target/dans-ocfl-extensions/schemas/").toFile(), rootDocsPath.toFile());
        itemStore = new LayeredItemStore.Builder()
            .database(new LayerDatabaseImpl(new PersistenceProviderImpl<>(db.getSessionFactory(), ItemRecord.class)))
            .stagingRoot(createSubdir("layer-staging-root"))
            .archiveProvider(new ZipArchiveProvider(createSubdir("layer-archive-root")))
            .databaseBackedContentManager(new StoreInventoryDbBackedContentManager())
            .build();
        // lockObject uses a PostgreSQL advisory lock, which is not available in H2
        vaultObjectDao = spy(new VaultObjectDao(db.getSessionFactory()));
        doNothing().when(vaultObjectDao).lockObject(anyString());
        ocflRepositoryProvider = createProvider("work-dir", null);
        db.inTransaction(() -> ocflRepositoryProvider.start());
        provider = transactional(ocflRepositoryProvider);
        purgeJobDao = new TransactionalPurgeJobDao(db);
    }

    @Test
    public void purge_should_remove_an_object_spread_over_three_layers_and_report_the_changed_and_empty_layers() throws Exception {
        // Given
        var layers = addObjectInThreeLayersAndReopenThem();
        var rootPath = rootPath(OBJECT_ID);
        block(OBJECT_ID);

        // When
        var job = runPurgeJob(OBJECT_ID, "Personal data (ticket DD-1234)");

        // Then
        assertThat(job.getResult()).isEqualTo(Result.SUCCESS);
        assertThat(job.getFinished()).isNotNull();
        // The first layer also holds the files of the storage root; the second layer only held the object; the third layer is the top layer
        assertThat(job.getLayersToRearchiveList()).containsExactly(layers.get(0));
        assertThat(job.getEmptyLayersList()).containsExactly(layers.get(1));
        assertThat(provider.describeObject(OBJECT_ID)).isEmpty();
        assertThat(db.inTransaction(() -> itemStore.findLayersWithRecordsUnder(rootPath))).isEmpty();
        assertThat(db.inTransaction(() -> vaultObjectDao.findByObjectId(OBJECT_ID))).isEmpty();
        for (var layerId : layers) {
            assertThat(testDir.resolve("layer-staging-root").resolve(layerId.toString()).resolve(rootPath)).doesNotExist();
        }
    }

    @Test
    public void purge_should_record_the_purge_in_the_changelog_on_one_line() throws Exception {
        // Given
        addObjectVersion(OBJECT_ID, 1);
        block(OBJECT_ID);

        // When
        var job = runPurgeJob(OBJECT_ID, "First line\nsecond line with \"quotes\"");

        // Then
        assertThat(job.getResult()).isEqualTo(Result.SUCCESS);
        var lines = readChangelog().lines().toList();
        assertThat(lines).hasSize(2);
        assertThat(lines.get(0)).isEqualTo(StorageRootChangelog.HEADER.strip());
        assertThat(lines.get(1))
            .matches("\\d{4}-\\d{2}-\\d{2}T\\d{2}:\\d{2}:\\d{2}Z PURGE urn:nbn:o1 reason: \"First line second line with \\\\\"quotes\\\\\"\" job: .*")
            .endsWith("job: " + job.getId());
    }

    @Test
    public void second_purge_should_append_to_the_changelog_also_if_its_latest_copy_is_in_an_archived_layer() throws Exception {
        // Given
        addObjectVersion(OBJECT_ID, 1);
        block(OBJECT_ID);
        runPurgeJob(OBJECT_ID, "reason 1");
        var layerWithChangelog = itemStore.getTopLayerId();
        db.inTransaction(() -> itemStore.newTopLayer());
        assertThat(itemStore.getLayerState(layerWithChangelog)).isEqualTo(LayerState.ARCHIVED);
        addObjectVersion(OTHER_OBJECT_ID, 1);
        block(OTHER_OBJECT_ID);

        // When
        var job = runPurgeJob(OTHER_OBJECT_ID, "reason 2");

        // Then
        assertThat(job.getResult()).isEqualTo(Result.SUCCESS);
        var lines = readChangelog().lines().toList();
        assertThat(lines).hasSize(3);
        assertThat(lines.get(1)).contains("PURGE " + OBJECT_ID + " reason: \"reason 1\"");
        assertThat(lines.get(2)).contains("PURGE " + OTHER_OBJECT_ID + " reason: \"reason 2\"");
    }

    @Test
    public void purge_should_fail_without_changes_if_the_object_was_unblocked_after_the_request() throws Exception {
        // Given
        addObjectVersion(OBJECT_ID, 1);
        block(OBJECT_ID);
        var created = createJob(OBJECT_ID, "reason");
        provider.clearObjectBlock(OBJECT_ID);

        // When
        var job = runJob(created.job().getId());

        // Then
        assertThat(job.getResult()).isEqualTo(Result.FAILED);
        assertThat(job.getMessage()).contains("not blocked");
        assertThat(provider.describeObject(OBJECT_ID)).isPresent();
        assertThat(db.inTransaction(() -> itemStore.existsPath(StorageRootChangelog.PATH))).isFalse();
    }

    @Test
    public void purge_should_fail_without_changes_if_a_layer_was_closed_after_the_request() throws Exception {
        // Given
        var layers = addObjectInThreeLayersAndReopenThem();
        block(OBJECT_ID);
        var created = createJob(OBJECT_ID, "reason");
        db.inTransaction(() -> {
            itemStore.closeLayer(layers.get(1));
            return null;
        });

        // When
        var job = runJob(created.job().getId());

        // Then
        assertThat(job.getResult()).isEqualTo(Result.FAILED);
        assertThat(job.getMessage()).contains("[" + layers.get(1) + "]");
        assertThat(provider.describeObject(OBJECT_ID)).isPresent();
        assertThat(provider.isObjectBlocked(OBJECT_ID)).contains(true);
    }

    @Test
    public void purge_failing_halfway_should_be_rolled_back_and_a_new_purge_should_complete() throws Exception {
        // Given
        var layers = addObjectInThreeLayersAndReopenThem();
        block(OBJECT_ID);
        doThrow(new IllegalStateException("simulated failure")).doCallRealMethod().when(vaultObjectDao).delete(any());

        // When
        var failed = runPurgeJob(OBJECT_ID, "reason");

        // Then
        assertThat(failed.getResult()).isEqualTo(Result.FAILED);
        assertThat(failed.getMessage()).contains("simulated failure");
        var rootPath = rootPath(OBJECT_ID);
        assertThat(db.inTransaction(() -> itemStore.findLayersWithRecordsUnder(rootPath))).containsExactlyElementsOf(layers);
        assertThat(provider.isObjectBlocked(OBJECT_ID)).contains(true);
        assertThat(db.inTransaction(() -> itemStore.existsPath(StorageRootChangelog.PATH))).isFalse();

        // When
        var retried = runPurgeJob(OBJECT_ID, "reason");

        // Then
        assertThat(retried.getResult()).isEqualTo(Result.SUCCESS);
        assertThat(provider.describeObject(OBJECT_ID)).isEmpty();
        assertThat(readChangelog().lines()).hasSize(2);
    }

    @Test
    public void service_should_start_after_a_purge_that_failed_halfway_and_a_new_purge_should_complete() throws Exception {
        // Given: the files of the object were deleted from storage, but the changes to the database were rolled back
        addObjectInThreeLayersAndReopenThem();
        var rootPath = rootPath(OBJECT_ID);
        block(OBJECT_ID);
        doThrow(new IllegalStateException("simulated failure")).doCallRealMethod().when(vaultObjectDao).delete(any());
        assertThat(runPurgeJob(OBJECT_ID, "reason").getResult()).isEqualTo(Result.FAILED);
        assertThat(topLayerStagingDir().resolve(rootPath)).doesNotExist();
        assertThatThrownBy(() -> restart(null)).hasRootCauseInstanceOf(ItemsMismatchException.class);

        // When
        restart(new PurgeJobDao(db.getSessionFactory()));
        var retried = runPurgeJob(OBJECT_ID, "reason");

        // Then
        assertThat(retried.getResult()).isEqualTo(Result.SUCCESS);
        restart(null);
    }

    @Test
    public void service_should_start_after_a_purge_that_was_interrupted_and_resume_it() throws Exception {
        // Given: an interrupted purge deleted one file of the object from storage, but nothing from the database
        addObjectVersion(OBJECT_ID, 1);
        var rootPath = rootPath(OBJECT_ID);
        block(OBJECT_ID);
        var created = createJob(OBJECT_ID, "reason");
        purgeJobDao.start(created.job().getId());
        Files.delete(topLayerStagingDir().resolve(rootPath).resolve("v1/content/file1.txt"));
        assertThatThrownBy(() -> restart(null)).hasRootCauseInstanceOf(ItemsMismatchException.class);

        // When
        restart(new PurgeJobDao(db.getSessionFactory()));
        var resumed = runJob(purgeJobDao.nextInput().orElseThrow().getId());

        // Then
        assertThat(resumed.getId()).isEqualTo(created.job().getId());
        assertThat(resumed.getResult()).isEqualTo(Result.SUCCESS);
        assertThat(topLayerStagingDir().resolve(rootPath)).doesNotExist();
        restart(null);
    }

    @Test
    public void startup_check_should_still_fail_on_items_missing_outside_the_objects_with_an_incomplete_purge() throws Exception {
        // Given
        addObjectVersion(OBJECT_ID, 1);
        addObjectVersion(OTHER_OBJECT_ID, 1);
        var rootPath = rootPath(OBJECT_ID);
        var otherInventory = rootPath(OTHER_OBJECT_ID) + "/inventory.json";
        block(OBJECT_ID);
        doThrow(new IllegalStateException("simulated failure")).doCallRealMethod().when(vaultObjectDao).delete(any());
        assertThat(runPurgeJob(OBJECT_ID, "reason").getResult()).isEqualTo(Result.FAILED);
        Files.delete(topLayerStagingDir().resolve(otherInventory));

        // When / Then
        assertThatThrownBy(() -> restart(new PurgeJobDao(db.getSessionFactory())))
            .hasRootCauseInstanceOf(ItemsMismatchException.class)
            .rootCause()
            .hasMessageContaining(otherInventory)
            .hasMessageNotContaining(rootPath + "/");
    }

    @Test
    public void a_started_but_unfinished_job_should_be_resumed_and_complete() throws Exception {
        // Given
        addObjectVersion(OBJECT_ID, 1);
        block(OBJECT_ID);
        var created = createJob(OBJECT_ID, "reason");
        purgeJobDao.start(created.job().getId());

        // When
        var next = purgeJobDao.nextInput();

        // Then
        assertThat(next).map(PurgeJob::getId).contains(created.job().getId());
        assertThat(runJob(next.get().getId()).getResult()).isEqualTo(Result.SUCCESS);
        assertThat(purgeJobDao.nextInput()).isEmpty();
    }

    @Test
    public void purge_of_an_object_that_is_already_gone_should_succeed_with_empty_layer_lists() throws Exception {
        // Given
        addObjectVersion(OBJECT_ID, 1);
        block(OBJECT_ID);
        var first = createJob(OBJECT_ID, "reason").job();
        runJob(first.getId());
        var second = createJob(OBJECT_ID, "reason").job();

        // When
        var job = runJob(second.getId());

        // Then
        assertThat(job.getResult()).isEqualTo(Result.SUCCESS);
        assertThat(job.getMessage()).contains("already been purged");
        assertThat(job.getLayersToRearchiveList()).isEmpty();
        assertThat(job.getEmptyLayersList()).isEmpty();
        assertThat(readChangelog().lines()).hasSize(2);
    }

    @Test
    public void object_should_be_importable_again_with_the_same_id_after_the_purge() throws Exception {
        // Given
        addObjectVersion(OBJECT_ID, 1);
        addObjectVersion(OBJECT_ID, 2);
        block(OBJECT_ID);
        runPurgeJob(OBJECT_ID, "reason");

        // When
        var result = provider.importObject(OBJECT_ID, p -> p.addVersion(OBJECT_ID, 1, prepareVersion(OBJECT_ID, 1, "again")));

        // Then
        assertThat(result).isEmpty();
        assertThat(provider.describeObject(OBJECT_ID)).hasValueSatisfying(d -> assertThat(d.getHeadVersionNum()).isEqualTo("v1"));
        assertThat(provider.isObjectBlocked(OBJECT_ID)).contains(false);
        assertThat(purgeJobDao.findByObjectId(OBJECT_ID)).hasSize(1);
    }

    @Test
    public void imports_should_be_paused_while_the_purge_runs_and_resumed_afterwards() throws Exception {
        // Given
        addObjectVersion(OBJECT_ID, 1);
        block(OBJECT_ID);
        var pausedDuringPurge = new boolean[1];
        var observingProvider = (RepositoryProvider) Proxy.newProxyInstance(getClass().getClassLoader(), new Class<?>[] { RepositoryProvider.class },
            (proxy, method, args) -> {
                if (method.getName().equals("purgeObject")) {
                    pausedDuringPurge[0] = gate.isImportPaused();
                }
                return invoke(provider, method, args);
            });
        var created = createJob(OBJECT_ID, "reason");

        // When
        new PurgeJobTask(created.job().getId(), purgeJobDao, observingProvider, gate).run();

        // Then
        assertThat(pausedDuringPurge[0]).isTrue();
        assertThat(gate.isImportPaused()).isFalse();
    }

    private List<Long> addObjectInThreeLayersAndReopenThem() throws Exception {
        var layers = new ArrayList<Long>();
        for (int version = 1; version <= 3; version++) {
            if (version > 1) {
                db.inTransaction(() -> itemStore.newTopLayer());
            }
            layers.add(itemStore.getTopLayerId());
            addObjectVersion(OBJECT_ID, version);
        }
        for (var layerId : layers.subList(0, 2)) {
            assertThat(itemStore.getLayerState(layerId)).isEqualTo(LayerState.ARCHIVED);
            db.inTransaction(() -> {
                itemStore.reopenLayer(layerId);
                return null;
            });
        }
        var rootPath = rootPath(OBJECT_ID);
        assertThat(db.inTransaction(() -> itemStore.findLayersWithRecordsUnder(rootPath))).containsExactlyElementsOf(layers);
        return layers;
    }

    private void addObjectVersion(String objectId, int version) throws Exception {
        var versionDir = prepareVersion(objectId, version, "first time");
        assertThat(provider.importObject(objectId, p -> p.addVersion(objectId, version, versionDir))).isEmpty();
    }

    private Path prepareVersion(String objectId, int version, String label) throws IOException {
        var objectDir = testDir.resolve("input").resolve(label).resolve(objectId.replace(':', '_'));
        var versionDir = objectDir.resolve("v" + version);
        FileUtils.copyDirectory(getTestInput("simple-object/v1").toFile(), versionDir.toFile());
        Files.writeString(versionDir.resolve("version-" + version + ".txt"), "Content of version " + version);
        Files.writeString(objectDir.resolve("v" + version + ".json"), """
            {
              "version-info": {
                "user": {"name": "Test User", "email": "test.user@mail.com"},
                "message": "Version %d"
              },
              "object-version-properties": {
                "packaging-format": "DANS RDA BagPack Profile/0.1.0"
              }
            }
            """.formatted(version));
        return versionDir;
    }

    private OcflRepositoryProvider createProvider(String workDir, PurgeJobDao dao) {
        return OcflRepositoryProvider.builder()
            .itemStore(itemStore)
            .layerConsistencyChecker(itemStore.getLayerConsistencyChecker())
            .rootExtensionsSourcePath(Path.of("src/main/assembly/dist/cfg/ocfl-root-extensions"))
            .rootDocsSourcePath(rootDocsPath)
            .workDir(testDir.resolve(workDir))
            .initChecks(new InitChecksConfig())
            .rootExtensionsInitChecks(new RootExtensionsInitChecksConfig())
            .vaultObjectDao(vaultObjectDao)
            .purgeJobDao(dao)
            .build();
    }

    /*
     * Starts a second provider on the same storage and database, as a restart of the service does, with or without the purge job DAO that makes the
     * startup check tolerate the items of incomplete purges. Runs in one transaction, so the DAO must not start one of its own.
     */
    private void restart(PurgeJobDao dao) {
        var restarted = createProvider("work-dir-restarted", dao);
        db.inTransaction(() -> restarted.start());
    }

    private long countRecords(long layerId) throws Exception {
        return db.inTransaction(() -> db.getSessionFactory().getCurrentSession()
            .createQuery("select count(r) from listing_record r where r.layerId = :layerId", Long.class)
            .setParameter("layerId", layerId)
            .getSingleResult());
    }

    private Path topLayerStagingDir() {
        return testDir.resolve("layer-staging-root").resolve(itemStore.getTopLayerId().toString());
    }

    private void block(String objectId) {
        assertThat(provider.blockObject(objectId)).contains(true);
    }

    private String rootPath(String objectId) {
        return provider.describeObject(objectId).orElseThrow().getRootPath();
    }

    private String readChangelog() {
        return db.inTransaction(() -> {
            try (var is = itemStore.readFile(StorageRootChangelog.PATH)) {
                return new String(is.readAllBytes(), StandardCharsets.UTF_8);
            }
        });
    }

    private PurgeJob runPurgeJob(String objectId, String reason) {
        var created = createJob(objectId, reason);
        assertThat(created.created()).isTrue();
        return runJob(created.job().getId());
    }

    private CreateResult createJob(String objectId, String reason) {
        return purgeJobDao.createUnlessUnfinished(objectId, provider.getObjectRootPath(objectId), reason);
    }

    private PurgeJob runJob(UUID jobId) {
        new PurgeJobTask(jobId, purgeJobDao, provider, gate).run();
        return purgeJobDao.find(jobId).orElseThrow();
    }

    private RepositoryProvider transactional(RepositoryProvider delegate) {
        return (RepositoryProvider) Proxy.newProxyInstance(getClass().getClassLoader(), new Class<?>[] { RepositoryProvider.class },
            (proxy, method, args) -> inTransaction(db, () -> invoke(delegate, method, args)));
    }

    private static Object invoke(Object target, Method method, Object[] args) throws Exception {
        try {
            return method.invoke(target, args);
        }
        catch (InvocationTargetException e) {
            if (e.getCause() instanceof Exception cause) {
                throw cause;
            }
            throw e;
        }
    }

    /*
     * Like DAOTestExtension.inTransaction, but rethrows checked exceptions unchanged.
     */
    private static <T> T inTransaction(DAOTestExtension db, Callable<T> call) throws Exception {
        var transaction = db.getSessionFactory().getCurrentSession().beginTransaction();
        try {
            var result = call.call();
            transaction.commit();
            return result;
        }
        catch (Exception e) {
            transaction.rollback();
            throw e;
        }
    }

    /*
     * Runs each method in a transaction of its own, as the units of work do in the service.
     */
    private static class TransactionalPurgeJobDao extends PurgeJobDao {
        private final DAOTestExtension db;

        TransactionalPurgeJobDao(DAOTestExtension db) {
            super(db.getSessionFactory());
            this.db = db;
        }

        @Override
        public CreateResult createUnlessUnfinished(String objectId, String objectRootPath, String reason) {
            return db.inTransaction(() -> super.createUnlessUnfinished(objectId, objectRootPath, reason));
        }

        @Override
        public List<String> findRootPathsOfIncompletePurges() {
            return db.inTransaction(super::findRootPathsOfIncompletePurges);
        }

        @Override
        public Optional<PurgeJob> find(UUID id) {
            return db.inTransaction(() -> super.find(id));
        }

        @Override
        public Optional<PurgeJob> findUnfinishedByObjectId(String objectId) {
            return db.inTransaction(() -> super.findUnfinishedByObjectId(objectId));
        }

        @Override
        public List<PurgeJob> findByObjectId(String objectId) {
            return db.inTransaction(() -> super.findByObjectId(objectId));
        }

        @Override
        public Optional<PurgeJob> nextInput() {
            return db.inTransaction(super::nextInput);
        }

        @Override
        public PurgeJob start(UUID id) {
            return db.inTransaction(() -> super.start(id));
        }

        @Override
        public PurgeJob finish(UUID id, Result result, String message, Collection<Long> layersToRearchive, Collection<Long> emptyLayers) {
            return db.inTransaction(() -> super.finish(id, result, message, layersToRearchive, emptyLayers));
        }

        @Override
        public List<Long> findEmptyLayers(Collection<Long> layerIds) {
            return db.inTransaction(() -> super.findEmptyLayers(layerIds));
        }
    }

    @Test
    public void empty_layer_should_be_deletable_after_the_purge_and_the_service_should_start_afterwards() throws Exception {
        var layers = addObjectInThreeLayersAndReopenThem();
        block(OBJECT_ID);
        var job = runPurgeJob(OBJECT_ID, "Personal data");
        var emptyLayer = job.getEmptyLayersList().get(0);

        db.inTransaction(() -> {
            itemStore.deleteLayer(emptyLayer);
            return null;
        });

        assertThat(itemStore.listLayerIds()).containsExactly(layers.get(0), layers.get(2));
        assertThat(testDir.resolve("layer-archive-root").resolve(emptyLayer + ".zip")).doesNotExist();
        assertThat(testDir.resolve("layer-staging-root").resolve(emptyLayer.toString())).doesNotExist();
        restart(null);
    }

    @Test
    public void service_should_complete_a_layer_deletion_that_was_interrupted_before_the_records_were_deleted() throws Exception {
        addObjectInThreeLayersAndReopenThem();
        block(OBJECT_ID);
        var emptyLayer = runPurgeJob(OBJECT_ID, "Personal data").getEmptyLayersList().get(0);
        // The storage is changed at once, the deletion of the records is rolled back
        assertThatThrownBy(() -> db.inTransaction(() -> {
            itemStore.deleteLayer(emptyLayer);
            throw new IllegalStateException("crash");
        })).hasMessageContaining("crash");
        assertThat(db.inTransaction(() -> itemStore.listLayerIds())).doesNotContain(emptyLayer);
        assertThat(countRecords(emptyLayer)).isEqualTo(1); // the root directory

        restart(null);

        assertThat(countRecords(emptyLayer)).isZero();
    }
}
