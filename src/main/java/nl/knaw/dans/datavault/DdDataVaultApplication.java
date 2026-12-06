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

package nl.knaw.dans.datavault;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import io.dropwizard.core.Application;
import io.dropwizard.core.setup.Bootstrap;
import io.dropwizard.core.setup.Environment;
import io.dropwizard.hibernate.HibernateBundle;
import io.dropwizard.hibernate.UnitOfWorkAwareProxyFactory;
import lombok.extern.slf4j.Slf4j;
import nl.knaw.dans.datavault.api.LayerJobDto;
import nl.knaw.dans.datavault.api.LayerStatusDto;
import nl.knaw.dans.datavault.config.DdDataVaultConfig;
import nl.knaw.dans.datavault.core.ConsistencyCheckTaskFactory;
import nl.knaw.dans.datavault.core.DbBackedLayerArchiver;
import nl.knaw.dans.datavault.core.ExportJobTaskFactory;
import nl.knaw.dans.datavault.core.ExportReopenLock;
import nl.knaw.dans.datavault.core.ExportSelector;
import nl.knaw.dans.datavault.core.ImportJob;
import nl.knaw.dans.datavault.core.ImportJobTaskFactory;
import nl.knaw.dans.datavault.core.ImportPurgeGate;
import nl.knaw.dans.datavault.core.LayerArchiveJob;
import nl.knaw.dans.datavault.core.LayerArchiveJobTaskFactory;
import nl.knaw.dans.datavault.core.LayerReopenJobTaskFactory;
import nl.knaw.dans.datavault.core.LayerThresholdHandler;
import nl.knaw.dans.datavault.core.OcflRepositoryProvider;
import nl.knaw.dans.datavault.core.PausableTaskSource;
import nl.knaw.dans.datavault.core.PurgeJobTaskFactory;
import nl.knaw.dans.datavault.core.RepositoryProvider;
import nl.knaw.dans.datavault.core.RsyncedDmfTarArchiveProvider;
import nl.knaw.dans.datavault.core.UnitOfWorkDeclaringItemStore;
import nl.knaw.dans.datavault.core.UnitOfWorkDeclaringLayerConsistencyChecker;
import nl.knaw.dans.datavault.core.UnitOfWorkDeclaringRepositoryProviderAdapter;
import nl.knaw.dans.datavault.db.ConsistencyCheckDao;
import nl.knaw.dans.datavault.db.ExportJobDao;
import nl.knaw.dans.datavault.db.ImportJobDao;
import nl.knaw.dans.datavault.db.LayerArchiveJobDao;
import nl.knaw.dans.datavault.db.PurgeJobDao;
import nl.knaw.dans.datavault.db.VaultObjectDao;
import nl.knaw.dans.datavault.db.VaultObjectSchemaMigration;
import nl.knaw.dans.datavault.resources.ConsistencyChecksApiResource;
import nl.knaw.dans.datavault.resources.DefaultApiResource;
import nl.knaw.dans.datavault.resources.ExportJobsHandler;
import nl.knaw.dans.datavault.resources.ImportsApiResource;
import nl.knaw.dans.datavault.resources.ItemstoreApiResource;
import nl.knaw.dans.datavault.resources.LayersApiResource;
import nl.knaw.dans.datavault.resources.MoratoriumExceptionMapper;
import nl.knaw.dans.datavault.resources.ObjectVersionPropertiesApiResource;
import nl.knaw.dans.datavault.resources.ObjectsApiResource;
import nl.knaw.dans.datavault.resources.OcflApiResource;
import nl.knaw.dans.layerstore.DatabaseBackedContentManager;
import nl.knaw.dans.layerstore.ItemRecord;
import nl.knaw.dans.layerstore.ItemStore;
import nl.knaw.dans.layerstore.LayerConsistencyChecker;
import nl.knaw.dans.layerstore.LayerDatabaseImpl;
import nl.knaw.dans.layerstore.LayeredItemStore;
import nl.knaw.dans.lib.ocflext.StoreInventoryDbBackedContentManager;
import nl.knaw.dans.lib.util.PersistenceProviderImpl;
import nl.knaw.dans.lib.util.pollingtaskexec.ExecutorServiceTaskScheduler;
import nl.knaw.dans.lib.util.pollingtaskexec.PollingTaskExecutor;
import nl.knaw.dans.lib.util.pollingtaskexec.TaskFactory;
import org.hibernate.SessionFactory;

import java.io.IOException;
import java.util.regex.Pattern;

@Slf4j
public class DdDataVaultApplication extends Application<DdDataVaultConfig> {

    private final HibernateBundle<DdDataVaultConfig> hibernateBundle = new DdDataVautHibernateBundle();

    public static void main(final String[] args) throws Exception {
        new DdDataVaultApplication().run(args);
    }

    @Override
    public String getName() {
        return "DD Data Vault";
    }

    @Override
    public void initialize(final Bootstrap<DdDataVaultConfig> bootstrap) {
        bootstrap.addBundle(hibernateBundle);
    }

    @Override
    public void run(final DdDataVaultConfig configuration, final Environment environment) {
        VaultObjectSchemaMigration.migrate(hibernateBundle.getSessionFactory());
        configureObjectMapper(environment.getObjectMapper());
        var uowFactory = new UnitOfWorkAwareProxyFactory(hibernateBundle);

        var layerDatabaseDao = new LayerDatabaseImpl(new PersistenceProviderImpl<>(hibernateBundle.getSessionFactory(), ItemRecord.class));
        var layerStoreConfig = configuration.getDataVault().getLayerStore();
        var archiveProvider = layerStoreConfig.getArchiveProvider().build();
        var archiveJobDao = uowFactory.create(LayerArchiveJobDao.class, new Class<?>[] { SessionFactory.class, int.class },
            new Object[] { hibernateBundle.getSessionFactory(), layerStoreConfig.getLayerArchiver().getMaxParallelArchiveJobs() });
        var databaseBackedContentManager = new StoreInventoryDbBackedContentManager();
        LayeredItemStore layeredItemStore;
        try {
            layeredItemStore = new LayeredItemStore.Builder()
                .database(layerDatabaseDao)
                .stagingRoot(configuration.getDataVault().getLayerStore().getStagingRoot())
                .archiveProvider(archiveProvider)
                .layerConsistencyCheckerProxy(checker -> createUnitOfWorkAwareProxy(uowFactory, checker))
                .layerArchiver(new DbBackedLayerArchiver(archiveJobDao))
                .databaseBackedContentManager(databaseBackedContentManager)
                .validateArchiveRoot(configuration.getDataVault().getLayerStore().getInitChecks().isArchiveRoot())
                .build();
        }
        catch (IOException e) {
            log.error("Error creating LayeredItemStore", e);
            throw new RuntimeException(e);
        }
        layeredItemStore.setAllowReadingContentFromArchives(false);
        archiveJobDao.resetInterruptedJobs();
        var maxParallelArchiveJobs = layerStoreConfig.getLayerArchiver().getMaxParallelArchiveJobs();
        var archiveJobSource = new PausableTaskSource<>(archiveJobDao,
            () -> archiveProvider instanceof RsyncedDmfTarArchiveProvider provider && provider.isUnderMoratorium());
        environment.lifecycle().manage(new PollingTaskExecutor<>(
            "layer-archiver-task-executor",
            environment.lifecycle().scheduledExecutorService("layer-archiver").build(),
            layerStoreConfig.getLayerArchiver().getPollingInterval().toJavaDuration(),
            archiveJobSource,
            new LayerArchiveJobTaskFactory(archiveJobDao, layeredItemStore, layeredItemStore.getLayerConsistencyChecker()),
            new ExecutorServiceTaskScheduler(environment.lifecycle().executorService("archiver-worker")
                .minThreads(maxParallelArchiveJobs).maxThreads(maxParallelArchiveJobs).build())));
        var reopenerConfig = layerStoreConfig.getLayerReopener();
        var maxParallelReopenJobs = reopenerConfig.getMaxParallelReopenJobs();
        var reopenJobDao = uowFactory.create(LayerArchiveJobDao.class, new Class<?>[] { SessionFactory.class, LayerArchiveJob.Type.class, int.class },
            new Object[] { hibernateBundle.getSessionFactory(), LayerArchiveJob.Type.REOPEN, maxParallelReopenJobs });
        reopenJobDao.resetInterruptedJobs();
        var reopenJobSource = new PausableTaskSource<>(reopenJobDao,
            () -> archiveProvider instanceof RsyncedDmfTarArchiveProvider provider && provider.isUnderMoratorium());
        environment.lifecycle().manage(new PollingTaskExecutor<>(
            "layer-reopener-task-executor",
            environment.lifecycle().scheduledExecutorService("layer-reopener").build(),
            reopenerConfig.getPollingInterval().toJavaDuration(),
            reopenJobSource,
            new LayerReopenJobTaskFactory(reopenJobDao, layeredItemStore, reopenerConfig),
            new ExecutorServiceTaskScheduler(environment.lifecycle().executorService("reopener-worker")
                .minThreads(maxParallelReopenJobs).maxThreads(maxParallelReopenJobs).build())));
        var layerConsistencyChecker = layeredItemStore.getLayerConsistencyChecker();
        var vaultObjectDao = new VaultObjectDao(hibernateBundle.getSessionFactory());
        var purgeJobDao = uowFactory.create(PurgeJobDao.class, SessionFactory.class, hibernateBundle.getSessionFactory());
        RepositoryProvider ocflRepositoryProvider = createUnitOfWorkAwareProxy(uowFactory, OcflRepositoryProvider.create(
            layeredItemStore,
            configuration.getDataVault().getOcflRepository().getWorkDir(),
            layerConsistencyChecker,
            configuration.getDataVault().getOcflRepository().getRootExtensionsSourcePath(),
            configuration.getDataVault().getOcflRepository().getRootDocsSourcePath(),
            configuration.getDataVault().getOcflRepository().getRootExtensionsInit(),
            configuration.getDataVault().getLayerStore().getInitChecks(),
            configuration.getDataVault().getOcflRepository().getRootExtensionsInitChecks(),
            vaultObjectDao,
            purgeJobDao
        ));
        environment.lifecycle().manage(ocflRepositoryProvider);
        var importBatchDao = new ImportJobDao(hibernateBundle.getSessionFactory());
        environment.jersey().register(new ImportsApiResource(
            importBatchDao,
            configuration.getDataVault().getIngest().getInbox(),
            configuration.getDataVault().getIngest().getOutbox()
        ));
        var importPurgeGate = new ImportPurgeGate();
        var exportConfig = configuration.getDataVault().getExport();
        if (exportConfig.isEnabled() && !exportConfig.isAvailable()) {
            log.warn("Exporting is enabled, but no export directory is configured (dataVault.export.root); export requests will be refused");
        }
        var exportJobDao = uowFactory.create(ExportJobDao.class, SessionFactory.class, hibernateBundle.getSessionFactory());
        var exportSelector = uowFactory.create(ExportSelector.class,
            new Class<?>[] { LayeredItemStore.class, DatabaseBackedContentManager.class, SessionFactory.class },
            new Object[] { layeredItemStore, databaseBackedContentManager, hibernateBundle.getSessionFactory() });
        var exportReopenLock = new ExportReopenLock();
        environment.jersey().register(
            new LayersApiResource(layeredItemStore, archiveJobDao, reopenJobDao, importPurgeGate, exportJobDao, exportReopenLock));
        environment.jersey().register(new MoratoriumExceptionMapper());
        environment.jersey().register(
            new ItemstoreApiResource(createUnitOfWorkAwareProxy(uowFactory, layeredItemStore), configuration.getDataVault().getItemstore()));
        environment.jersey().register(new ObjectsApiResource(ocflRepositoryProvider));
        var purgeConfig = configuration.getDataVault().getPurge();
        environment.jersey().register(new OcflApiResource(ocflRepositoryProvider, purgeJobDao, purgeConfig.isEnabled(),
            new ExportJobsHandler(exportConfig, exportJobDao, exportSelector, layeredItemStore, ocflRepositoryProvider, exportReopenLock)));
        // One export job at a time, run in the thread of the executor; a job that was running or being cancelled when the service stopped is resumed
        environment.lifecycle().manage(new PollingTaskExecutor<>(
            "export-task-executor",
            environment.lifecycle().scheduledExecutorService("export-executor").build(),
            exportConfig.getPollingInterval().toJavaDuration(),
            exportJobDao,
            new ExportJobTaskFactory(exportJobDao, exportSelector, layeredItemStore, exportConfig)));
        environment.lifecycle().manage(new PollingTaskExecutor<>(
            "purge-task-executor",
            environment.lifecycle().scheduledExecutorService("purge-executor").build(),
            purgeConfig.getPollingInterval().toJavaDuration(),
            purgeJobDao,
            new PurgeJobTaskFactory(purgeJobDao, ocflRepositoryProvider, importPurgeGate)));
        environment.jersey().register(new ObjectVersionPropertiesApiResource(ocflRepositoryProvider));
        environment.jersey().register(new DefaultApiResource());

        var consistencyCheckDao = new ConsistencyCheckDao(hibernateBundle.getSessionFactory());
        environment.jersey().register(new ConsistencyChecksApiResource(consistencyCheckDao));
        environment.lifecycle().manage(createUnitOfWorkAwareProxy(uowFactory,
            new PollingTaskExecutor<>(
                "consistency-checker-task-executor",
                environment.lifecycle().scheduledExecutorService("consistency-checker").build(),
                configuration.getDataVault().getLayerStore().getConsistencyCheckExecutor().getPollingInterval().toJavaDuration(),
                consistencyCheckDao,
                new ConsistencyCheckTaskFactory(uowFactory, consistencyCheckDao, layeredItemStore))));
        // While a purge job runs or waits to run, no new import jobs are started; running imports hold the read lock of the gate
        var importJobSource = new PausableTaskSource<>(importBatchDao, importPurgeGate::isImportPaused);
        environment.lifecycle().manage(createUnitOfWorkAwareProxy(uowFactory,
            new PollingTaskExecutor<>(
                "import-executor-task-executor",
                environment.lifecycle().scheduledExecutorService("import-executor").build(),
                configuration.getDataVault().getIngest().getPollingInterval().toJavaDuration(),
                importJobSource,
                guardImports(importPurgeGate, new ImportJobTaskFactory(
                    uowFactory,
                    configuration.getDataVault().getIngest().getInbox(),
                    configuration.getDataVault().getIngest().getOutbox(),
                    importBatchDao,
                    environment.lifecycle().executorService("import-worker").build(),
                    ocflRepositoryProvider,
                    Pattern.compile(configuration.getDataVault().getValidObjectIdentifierPattern()),
                    createUnitOfWorkAwareProxy(uowFactory, layeredItemStore,
                        configuration.getDataVault().getLayerStore().getLayerArchivingThreshold().toBytes()),
                    configuration.getDataVault().getIngest().isAutoclean()
                ))
            )
        ));

    }

    private static TaskFactory<ImportJob> guardImports(ImportPurgeGate importPurgeGate, TaskFactory<ImportJob> taskFactory) {
        return record -> importPurgeGate.guardImport(taskFactory.create(record));
    }

    public static void configureObjectMapper(ObjectMapper mapper) {
        mapper.registerModule(new JavaTimeModule());
        mapper.addMixIn(LayerStatusDto.class, LayerStatusJsonMixin.class);
        mapper.addMixIn(LayerJobDto.class, LayerJobJsonMixin.class);
        mapper.disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);
    }

    private RepositoryProvider createUnitOfWorkAwareProxy(UnitOfWorkAwareProxyFactory uowFactory, RepositoryProvider repositoryProvider) {
        return uowFactory
            .create(UnitOfWorkDeclaringRepositoryProviderAdapter.class, new Class<?>[] { RepositoryProvider.class },
                new Object[] { repositoryProvider });
    }

    private <R> PollingTaskExecutor<R> createUnitOfWorkAwareProxy(UnitOfWorkAwareProxyFactory uowFactory, PollingTaskExecutor<R> executor) {
        return uowFactory
            .create(PollingTaskExecutor.class, new Class<?>[] { PollingTaskExecutor.class }, new Object[] { executor });
    }

    private UnitOfWorkDeclaringLayerConsistencyChecker createUnitOfWorkAwareProxy(UnitOfWorkAwareProxyFactory uowFactory,
        LayerConsistencyChecker delegate) {
        return uowFactory
            .create(UnitOfWorkDeclaringLayerConsistencyChecker.class, new Class<?>[] { LayerConsistencyChecker.class },
                new Object[] { delegate });
    }

    private LayerThresholdHandler createUnitOfWorkAwareProxy(UnitOfWorkAwareProxyFactory uowFactory, LayeredItemStore layeredItemStore,
        long threshold) {
        return uowFactory
            .create(LayerThresholdHandler.class, new Class<?>[] { LayeredItemStore.class, long.class },
                new Object[] { layeredItemStore, threshold });
    }

    private ItemStore createUnitOfWorkAwareProxy(UnitOfWorkAwareProxyFactory uowFactory, LayeredItemStore layeredItemStore) {
        return uowFactory
            .create(UnitOfWorkDeclaringItemStore.class, new Class<?>[] { ItemStore.class }, new Object[] { layeredItemStore });
    }

}