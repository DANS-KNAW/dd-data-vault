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
import io.dropwizard.util.Duration;
import io.ocfl.core.OcflRepositoryBuilder;
import io.ocfl.core.extension.UnsupportedExtensionBehavior;
import nl.knaw.dans.datavault.api.ExportBadRequestDto;
import nl.knaw.dans.datavault.api.ExportConflictDto;
import nl.knaw.dans.datavault.api.ExportJobDto;
import nl.knaw.dans.datavault.api.ExportRequestDto;
import nl.knaw.dans.datavault.config.ExportConfig;
import nl.knaw.dans.datavault.config.InitChecksConfig;
import nl.knaw.dans.datavault.config.RootExtensionsInitChecksConfig;
import nl.knaw.dans.datavault.core.ExportJob.State;
import nl.knaw.dans.datavault.db.ExportJobDao;
import nl.knaw.dans.datavault.db.UuidAsCharH2Dialect;
import nl.knaw.dans.datavault.db.VaultObjectDao;
import nl.knaw.dans.datavault.resources.ExportJobsHandler;
import nl.knaw.dans.layerstore.Item;
import nl.knaw.dans.layerstore.ItemRecord;
import nl.knaw.dans.layerstore.LayerDatabaseImpl;
import nl.knaw.dans.layerstore.LayerState;
import nl.knaw.dans.layerstore.LayeredItemStore;
import nl.knaw.dans.layerstore.ZipArchiveProvider;
import nl.knaw.dans.lib.ocflext.StoreInventoryDbBackedContentManager;
import nl.knaw.dans.lib.util.PersistenceProviderImpl;
import org.apache.commons.io.FileUtils;
import org.hibernate.SessionFactory;
import org.hibernate.context.internal.ManagedSessionContext;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;

import javax.ws.rs.core.Response;
import java.io.IOException;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.withSettings;

/**
 * Tests the export end to end: the request handler, the export job, the selector, the item store (with ZIP archives, which use the default
 * implementation of extractFiles) and the database. Each call to the DAO, the selector and the repository provider runs in a unit of work of its own,
 * also in the threads of the job, as in the service.
 */
@ExtendWith(DropwizardExtensionsSupport.class)
public class ExportObjectTest extends AbstractTestFixture {
    private static final String OBJECT_ID = "urn:nbn:o1";
    private static final String OTHER_OBJECT_ID = "urn:nbn:o2";

    private final DAOTestExtension db = DAOTestExtension.newBuilder()
        .addEntityClass(ItemRecord.class)
        .addEntityClass(VaultObject.class)
        .addEntityClass(PurgeJob.class)
        .addEntityClass(ExportJob.class)
        .addEntityClass(ExportJobLayer.class)
        .addEntityClass(ExportJobObject.class)
        .addEntityClass(LayerArchiveJob.class)
        .setProperty("hibernate.dialect", UuidAsCharH2Dialect.class.getName())
        .build();

    private LayeredItemStore itemStore;
    private RepositoryProvider provider;
    private ExportJobDao dao;
    private ExportSelector selector;
    private ExportConfig config;
    private ExportJobsHandler handler;
    private Path exportRoot;

    @BeforeEach
    public void setUp() throws Exception {
        super.setUp();
        var rootDocsPath = testDir.resolve("root-docs");
        FileUtils.copyDirectory(Path.of("target/dans-ocfl-extensions/extension-docs/").toFile(), rootDocsPath.toFile());
        FileUtils.copyDirectory(Path.of("target/dans-ocfl-extensions/schemas/").toFile(), rootDocsPath.toFile());
        itemStore = new LayeredItemStore.Builder()
            .database(new LayerDatabaseImpl(new PersistenceProviderImpl<>(db.getSessionFactory(), ItemRecord.class)))
            .stagingRoot(createSubdir("layer-staging-root"))
            .archiveProvider(new ZipArchiveProvider(createSubdir("layer-archive-root")))
            .databaseBackedContentManager(new StoreInventoryDbBackedContentManager())
            .build();
        // lockObject uses a PostgreSQL advisory lock, which is not available in H2
        var vaultObjectDao = spy(new VaultObjectDao(db.getSessionFactory()));
        doNothing().when(vaultObjectDao).lockObject(anyString());
        var ocflRepositoryProvider = OcflRepositoryProvider.builder()
            .itemStore(itemStore)
            .layerConsistencyChecker(itemStore.getLayerConsistencyChecker())
            .rootExtensionsSourcePath(Path.of("src/main/assembly/dist/cfg/ocfl-root-extensions"))
            .rootDocsSourcePath(rootDocsPath)
            .workDir(testDir.resolve("work-dir"))
            .initChecks(new InitChecksConfig())
            .rootExtensionsInitChecks(new RootExtensionsInitChecksConfig())
            .vaultObjectDao(vaultObjectDao)
            .build();
        db.inTransaction(ocflRepositoryProvider::start);
        provider = (RepositoryProvider) Proxy.newProxyInstance(getClass().getClassLoader(), new Class<?>[] { RepositoryProvider.class },
            (proxy, method, args) -> inUnitOfWork(db.getSessionFactory(), () -> invoke(ocflRepositoryProvider, method, args)));
        dao = inUnitsOfWork(new ExportJobDao(db.getSessionFactory()), ExportJobDao.class);
        selector = inUnitsOfWork(new ExportSelector(itemStore, new StoreInventoryDbBackedContentManager(), db.getSessionFactory()),
            ExportSelector.class);
        exportRoot = createSubdir("export");
        config = new ExportConfig();
        config.setEnabled(true);
        config.setRoot(exportRoot);
        config.setRecallCheckInterval(Duration.milliseconds(10));
        handler = new ExportJobsHandler(config, dao, selector, itemStore, provider, new ExportReopenLock());
    }

    /**
     * Creates three layers: the first with version 1 of both objects (and the files of the storage root), the second with version 2 of OBJECT_ID and
     * the third, the top layer, with version 3 of OBJECT_ID. The first two are ARCHIVED.
     */
    private List<Long> addObjectsInThreeLayers() throws Exception {
        var layers = new ArrayList<Long>();
        layers.add(itemStore.getTopLayerId());
        addObjectVersion(OBJECT_ID, 1);
        addObjectVersion(OTHER_OBJECT_ID, 1);
        for (var version = 2; version <= 3; version++) {
            db.inTransaction(() -> itemStore.newTopLayer());
            layers.add(itemStore.getTopLayerId());
            addObjectVersion(OBJECT_ID, version);
        }
        assertThat(itemStore.getLayerState(layers.get(0))).isEqualTo(LayerState.ARCHIVED);
        assertThat(itemStore.getLayerState(layers.get(1))).isEqualTo(LayerState.ARCHIVED);
        return layers;
    }

    @Test
    public void export_should_write_a_valid_storage_root_with_the_requested_object_as_it_was_up_to_the_newest_layer_below_the_top_layer()
        throws Exception {
        // Given
        var layers = addObjectsInThreeLayers();

        // When
        var created = handler.create(new ExportRequestDto().objectIds(List.of(OBJECT_ID)));

        // Then
        assertThat(created.getStatus()).isEqualTo(202);
        var dto = (ExportJobDto) created.getEntity();
        assertThat(dto.getUpToLayerId()).isEqualTo(layers.get(1));
        assertThat(dto.getStateAt().toInstant().toEpochMilli()).isEqualTo(layers.get(2));
        assertThat(dto.getObjectsChangedLater()).containsExactly(OBJECT_ID);
        assertThat(dto.getStorageRoot()).isEqualTo(exportRoot.resolve(dto.getId().toString()).resolve("root").toString());

        var job = runJob(dto.getId());
        assertThat(job.getState()).as(job.getMessage()).isEqualTo(State.DONE);
        assertThat(job.getWarningList()).isEmpty();
        var storageRoot = job.getStorageRootPath();
        assertThat(storageRoot.resolve("0=ocfl_1.1")).exists();
        assertThat(storageRoot.resolve("ocfl_layout.json")).exists();
        assertThat(storageRoot.resolve("extensions")).isDirectory();
        var objectRoot = storageRoot.resolve(provider.getObjectRootPath(OBJECT_ID));
        assertThat(objectRoot.resolve("v1")).isDirectory();
        assertThat(objectRoot.resolve("v2")).isDirectory();
        assertThat(objectRoot.resolve("v3")).doesNotExist();
        assertThat(objectRoot.resolve("inventory.json")).content().contains("\"head\":\"v2\"");
        assertThat(storageRoot.resolve(provider.getObjectRootPath(OTHER_OBJECT_ID))).doesNotExist();
        assertThat(dao.findLayers(job.getId())).extracting(ExportJobLayer::getLayerId).containsExactly(layers.get(0), layers.get(1));
        assertThat(dao.findLayers(job.getId())).extracting(ExportJobLayer::getState).containsOnly(ExportJobLayer.State.DONE);
        assertValid(storageRoot, OBJECT_ID);
        // Nothing is left behind in the work directories
        assertThat(job.getTransferDirPath()).isEmptyDirectory();
    }

    @Test
    public void export_up_to_an_older_layer_should_leave_out_the_newer_versions() throws Exception {
        // Given
        var layers = addObjectsInThreeLayers();

        // When
        var created = handler.create(new ExportRequestDto().objectIds(List.of(OBJECT_ID)).upToLayerId(layers.get(0)));
        var job = runJob(((ExportJobDto) created.getEntity()).getId());

        // Then
        assertThat(job.getState()).as(job.getMessage()).isEqualTo(State.DONE);
        var objectRoot = job.getStorageRootPath().resolve(provider.getObjectRootPath(OBJECT_ID));
        assertThat(objectRoot.resolve("v1")).isDirectory();
        assertThat(objectRoot.resolve("v2")).doesNotExist();
        assertThat(objectRoot.resolve("inventory.json")).content().contains("\"head\":\"v1\"");
        assertThat(dao.findLayers(job.getId())).extracting(ExportJobLayer::getLayerId).containsExactly(layers.get(0));
        assertValid(job.getStorageRootPath(), OBJECT_ID);
    }

    @Test
    public void export_of_all_objects_should_contain_every_object() throws Exception {
        // Given
        addObjectsInThreeLayers();

        // When
        var created = handler.create(new ExportRequestDto().all(true));
        var job = runJob(((ExportJobDto) created.getEntity()).getId());

        // Then
        assertThat(job.getState()).as(job.getMessage()).isEqualTo(State.DONE);
        assertThat(job.getMessage()).contains("of 2 objects");
        assertValid(job.getStorageRootPath(), OBJECT_ID);
        assertValid(job.getStorageRootPath(), OTHER_OBJECT_ID);
        var status = (ExportJobDto) handler.get(job.getId()).getEntity();
        assertThat(status.getState()).isEqualTo(ExportJobDto.StateEnum.DONE);
        assertThat(status.getLayerCount()).isEqualTo(2);
        assertThat(status.getLayersDone()).isEqualTo(2);
        assertThat(status.getDirectoryExists()).isTrue();
        assertThat(status.getLayers()).hasSize(2);
        assertThat(status.getFileCount()).isEqualTo(status.getLayers().stream().mapToLong(layer -> layer.getFileCount()).sum());
    }

    @Test
    public void export_should_warn_about_an_inventory_that_differs_from_the_copy_in_the_database() throws Exception {
        // Given
        var layers = addObjectsInThreeLayers();
        var inventoryPath = provider.getObjectRootPath(OBJECT_ID) + "/inventory.json";
        db.inTransaction(() -> db.getSessionFactory().getCurrentSession()
            .createQuery("update listing_record set content = :content where path = :path and layerId = :layerId")
            .setParameter("content", new StoreInventoryDbBackedContentManager().preStore(inventoryPath, "{}".getBytes(StandardCharsets.UTF_8)))
            .setParameter("path", inventoryPath)
            .setParameter("layerId", layers.get(1))
            .executeUpdate());

        // When
        var created = handler.create(new ExportRequestDto().objectIds(List.of(OBJECT_ID)));
        var job = runJob(((ExportJobDto) created.getEntity()).getId());

        // Then
        assertThat(job.getState()).as(job.getMessage()).isEqualTo(State.DONE);
        assertThat(job.getWarningList()).containsExactly(inventoryPath + " (layer " + layers.get(1) + ") differs from the copy in the database");
    }

    @Test
    public void export_should_fail_if_a_file_is_not_in_the_archive_of_its_layer() throws Exception {
        // Given
        var layers = addObjectsInThreeLayers();
        var missing = provider.getObjectRootPath(OBJECT_ID) + "/missing.txt";
        db.inTransaction(() -> {
            db.getSessionFactory().getCurrentSession()
                .persist(ItemRecord.builder().layerId(layers.get(0)).path(missing).type(Item.Type.File).build());
        });

        // When
        var created = handler.create(new ExportRequestDto().objectIds(List.of(OBJECT_ID)));
        var job = runJob(((ExportJobDto) created.getEntity()).getId());

        // Then
        assertThat(job.getState()).isEqualTo(State.FAILED);
        assertThat(job.getMessage()).contains("Layer " + layers.get(0) + " failed").contains("missing.txt");
        var failedLayer = dao.findLayers(job.getId()).stream().filter(layer -> layer.getLayerId() == layers.get(0)).findFirst().orElseThrow();
        assertThat(failedLayer.getState()).isEqualTo(ExportJobLayer.State.FAILED);
        // A failed job is kept with its directory, for inspection, until it is deleted
        assertThat(job.getDirectoryPath()).isDirectory();
        assertThat(handler.delete(job.getId()).getStatus()).isEqualTo(204);
        assertThat(job.getDirectoryPath()).doesNotExist();
        assertThat(dao.find(job.getId())).isEmpty();
    }

    @Test
    public void a_cancelled_job_should_delete_its_directory_and_become_cancelled() throws Exception {
        // Given
        addObjectsInThreeLayers();
        var created = handler.create(new ExportRequestDto().objectIds(List.of(OBJECT_ID)));
        var jobId = ((ExportJobDto) created.getEntity()).getId();
        var job = dao.find(jobId).orElseThrow();
        Files.createDirectories(job.getStorageRootPath());

        // When
        var cancelled = handler.cancel(jobId);
        var finished = runJob(jobId);

        // Then
        assertThat(cancelled.getStatus()).isEqualTo(202);
        assertThat(((ExportJobDto) cancelled.getEntity()).getState()).isEqualTo(ExportJobDto.StateEnum.CANCELLING);
        assertThat(finished.getState()).isEqualTo(State.CANCELLED);
        assertThat(job.getDirectoryPath()).doesNotExist();
        assertThat(handler.cancel(jobId).getStatus()).isEqualTo(409);
        assertThat(((ExportJobDto) handler.get(jobId).getEntity()).getDirectoryExists()).isFalse();
    }

    @Test
    public void a_request_should_be_refused_while_another_export_is_unfinished_and_vice_versa_for_deletion() throws Exception {
        // Given
        addObjectsInThreeLayers();
        var first = (ExportJobDto) handler.create(new ExportRequestDto().all(true)).getEntity();

        // When
        var second = handler.create(new ExportRequestDto().all(true));

        // Then
        assertThat(second.getStatus()).isEqualTo(409);
        assertThat(((ExportConflictDto) second.getEntity()).getUnfinishedExport().getId()).isEqualTo(first.getId());
        assertThat(handler.delete(first.getId()).getStatus()).isEqualTo(409);
    }

    @Test
    public void a_request_should_be_refused_if_a_layer_up_to_the_boundary_is_not_archived() throws Exception {
        // Given
        var layers = addObjectsInThreeLayers();
        db.inTransaction(() -> {
            itemStore.reopenLayer(layers.get(0));
            return null;
        });

        // When
        var response = handler.create(new ExportRequestDto().objectIds(List.of(OBJECT_ID)));

        // Then
        assertThat(response.getStatus()).isEqualTo(409);
        assertThat(((ExportConflictDto) response.getEntity()).getLayersNotArchived()).containsExactly(layers.get(0));
        assertThat(dao.list()).isEmpty();
    }

    @Test
    public void a_request_should_be_refused_for_unknown_objects_and_objects_created_after_the_boundary() throws Exception {
        // Given
        var layers = addObjectsInThreeLayers();

        // When
        var response = handler.create(
            new ExportRequestDto().objectIds(List.of(OBJECT_ID, OTHER_OBJECT_ID, "urn:nbn:unknown")).upToLayerId(layers.get(0)));
        db.inTransaction(() -> itemStore.newTopLayer());
        addObjectVersion("urn:nbn:new", 1);
        var newObject = handler.create(new ExportRequestDto().objectIds(List.of("urn:nbn:new")).upToLayerId(layers.get(1)));

        // Then
        assertThat(response.getStatus()).isEqualTo(400);
        assertThat(((ExportBadRequestDto) response.getEntity()).getUnknownObjects()).containsExactly("urn:nbn:unknown");
        assertThat(((ExportBadRequestDto) newObject.getEntity()).getObjectsWithoutFiles()).containsExactly("urn:nbn:new");
    }

    @Test
    public void a_request_should_be_refused_with_400_for_invalid_input() throws Exception {
        var layers = addObjectsInThreeLayers();

        assertBadRequest(handler.create(null), "request body is required");
        assertBadRequest(handler.create(new ExportRequestDto()), "either objectIds or all");
        assertBadRequest(handler.create(new ExportRequestDto().all(true).objectIds(List.of(OBJECT_ID))), "not both");
        assertBadRequest(handler.create(new ExportRequestDto().all(true).upToLayerId(layers.get(2))), "is the top layer");
        assertBadRequest(handler.create(new ExportRequestDto().all(true).upToLayerId(123L)), "does not exist");
        config.setRoot(testDir.resolve("no-such-dir"));
        assertBadRequest(handler.create(new ExportRequestDto().all(true)), "does not exist or is not writable");
    }

    @Test
    public void a_request_should_be_refused_with_400_if_there_is_no_layer_below_the_top_layer() throws Exception {
        assertBadRequest(handler.create(new ExportRequestDto().all(true)), "no layer below the top layer");
    }

    @Test
    public void a_request_should_be_refused_with_403_if_exporting_is_disabled_or_has_no_root() throws Exception {
        config.setEnabled(false);
        var disabled = handler.create(new ExportRequestDto().all(true));
        config.setEnabled(true);
        config.setRoot(null);
        var noRoot = handler.create(new ExportRequestDto().all(true));

        assertThat(disabled.getStatus()).isEqualTo(403);
        assertThat(disabled.getEntity()).asString().contains("dataVault.export.enabled");
        assertThat(noRoot.getStatus()).isEqualTo(403);
        assertThat(noRoot.getEntity()).asString().contains("dataVault.export.root");
    }

    private static void assertBadRequest(Response response, String message) {
        assertThat(response.getStatus()).isEqualTo(400);
        assertThat(((ExportBadRequestDto) response.getEntity()).getMessage()).contains(message);
    }

    private ExportJob runJob(UUID jobId) {
        new ExportJobTaskFactory(dao, selector, itemStore, config, Clock.systemDefaultZone()).create(dao.find(jobId).orElseThrow()).run();
        return dao.find(jobId).orElseThrow();
    }

    private void assertValid(Path storageRoot, String objectId) throws IOException {
        var repository = new OcflRepositoryBuilder()
            .storage(storage -> storage.fileSystem(storageRoot))
            .unsupportedExtensionBehavior(UnsupportedExtensionBehavior.WARN)
            .workDir(Files.createDirectories(testDir.resolve("validation-work")))
            .build();
        try {
            var results = repository.validateObject(objectId, true);
            assertThat(results.getErrors()).isEmpty();
        }
        finally {
            repository.close();
        }
    }

    private void addObjectVersion(String objectId, int version) throws Exception {
        var objectDir = testDir.resolve("input").resolve(objectId.replace(':', '_'));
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
        assertThat(provider.importObject(objectId, p -> p.addVersion(objectId, version, versionDir))).isEmpty();
    }

    /*
     * Calls every method of the object in a unit of work of its own, as UnitOfWorkAwareProxyFactory does in the service. Threads other than the test
     * thread get a session of their own.
     */
    private <T> T inUnitsOfWork(T target, Class<T> type) {
        return mock(type,
            withSettings().spiedInstance(target).defaultAnswer(invocation -> inUnitOfWork(db.getSessionFactory(), invocation::callRealMethod)));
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

    private interface Call<T> {
        T call() throws Throwable;
    }

    private static <T> T inUnitOfWork(SessionFactory sessionFactory, Call<T> call) throws Throwable {
        var bound = ManagedSessionContext.hasBind(sessionFactory);
        if (bound && sessionFactory.getCurrentSession().getTransaction().isActive()) {
            // A call from within the unit of work, e.g. to a protected method of AbstractDAO, which the spy also intercepts
            return call.call();
        }
        var session = bound ? sessionFactory.getCurrentSession() : sessionFactory.openSession();
        if (bound) {
            // The test thread keeps its session; clearing it makes it see the changes of other threads, as a new session in the service would
            session.clear();
        }
        else {
            ManagedSessionContext.bind(session);
        }
        try {
            var transaction = session.beginTransaction();
            try {
                var result = call.call();
                transaction.commit();
                return result;
            }
            catch (Throwable e) {
                transaction.rollback();
                throw e;
            }
        }
        finally {
            if (!bound) {
                ManagedSessionContext.unbind(sessionFactory);
                session.close();
            }
        }
    }
}
