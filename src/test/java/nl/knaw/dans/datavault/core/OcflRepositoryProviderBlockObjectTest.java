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
import nl.knaw.dans.datavault.db.VaultObjectDao;
import nl.knaw.dans.layerstore.ItemRecord;
import nl.knaw.dans.layerstore.LayerDatabaseImpl;
import nl.knaw.dans.layerstore.LayeredItemStore;
import nl.knaw.dans.layerstore.ZipArchiveProvider;
import nl.knaw.dans.lib.ocflext.StoreInventoryDbBackedContentManager;
import nl.knaw.dans.lib.util.PersistenceProviderImpl;
import org.apache.commons.io.FileUtils;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;

import java.nio.file.Files;
import java.nio.file.Path;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;

@ExtendWith(DropwizardExtensionsSupport.class)
public class OcflRepositoryProviderBlockObjectTest extends AbstractTestFixture {
    private static final String OBJECT_ID = "urn:nbn:o1";

    private final DAOTestExtension db = DAOTestExtension.newBuilder()
        .addEntityClass(ItemRecord.class)
        .addEntityClass(VaultObject.class)
        .build();
    private VaultObjectDao vaultObjectDao;
    private LayeredItemStore itemStore;
    private OcflRepositoryProvider provider;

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
        vaultObjectDao = spy(new VaultObjectDao(db.getSessionFactory()));
        doNothing().when(vaultObjectDao).lockObject(anyString());

        provider = OcflRepositoryProvider.builder()
            .itemStore(itemStore)
            .layerConsistencyChecker(itemStore.getLayerConsistencyChecker())
            .rootExtensionsSourcePath(Path.of("src/main/assembly/dist/cfg/ocfl-root-extensions"))
            .rootDocsSourcePath(rootDocsPath)
            .workDir(testDir.resolve("work-dir"))
            .initChecks(new InitChecksConfig())
            .rootExtensionsInitChecks(new RootExtensionsInitChecksConfig())
            .vaultObjectDao(vaultObjectDao)
            .build();
        provider.start();
    }

    private void addFirstVersion() throws Exception {
        copyToTestDir("simple-object/v1", "test-input");
        Files.writeString(testDir.resolve("test-input/v1.json"), """
            {
              "version-info": {
                "user": {"name": "Test User", "email": "test.user@mail.com"},
                "message": "Version 1"
              },
              "object-version-properties": {
                "packaging-format": "DANS RDA BagPack Profile/0.1.0"
              }
            }
            """);
        db.inTransaction(() -> provider.addVersion(OBJECT_ID, 1, testDir.resolve("test-input/v1")));
    }

    @Test
    public void block_should_block_an_ingested_object_and_keep_it_ingested() throws Exception {
        // Given
        addFirstVersion();

        // When
        var result = db.inTransaction(() -> provider.blockObject(OBJECT_ID));

        // Then
        assertThat(result).contains(true);
        var object = db.inTransaction(() -> vaultObjectDao.findByObjectId(OBJECT_ID)).orElseThrow();
        assertThat(object.isBlocked()).isTrue();
        assertThat(object.isIngested()).isTrue();
        verify(vaultObjectDao).lockObject(OBJECT_ID);
    }

    @Test
    public void block_should_succeed_for_an_object_that_is_already_blocked() throws Exception {
        // Given
        addFirstVersion();
        db.inTransaction(() -> provider.blockObject(OBJECT_ID));

        // When
        var result = db.inTransaction(() -> provider.blockObject(OBJECT_ID));

        // Then
        assertThat(result).contains(true);
        assertThat(db.inTransaction(() -> provider.isObjectBlocked(OBJECT_ID))).contains(true);
    }

    @Test
    public void block_should_return_empty_and_create_no_record_for_an_unknown_object() {
        // When
        var result = db.inTransaction(() -> provider.blockObject("urn:nbn:unknown"));

        // Then
        assertThat(result).isEmpty();
        assertThat(db.inTransaction(() -> vaultObjectDao.findByObjectId("urn:nbn:unknown"))).isEmpty();
    }

    @Test
    public void import_of_a_blocked_object_should_be_refused() throws Exception {
        // Given
        addFirstVersion();
        db.inTransaction(() -> provider.blockObject(OBJECT_ID));

        // When
        var result = db.inTransaction(() -> provider.importObject(OBJECT_ID, p -> {
            throw new AssertionError("must not run");
        }));

        // Then
        assertThat(result).hasValueSatisfying(e -> assertThat(e)
            .isInstanceOf(IllegalStateException.class)
            .hasMessageContaining("blocked"));
    }

    @Test
    public void describe_should_return_the_object_root_path_under_which_the_item_store_has_the_object() throws Exception {
        // Given
        addFirstVersion();

        // When
        var details = db.inTransaction(() -> provider.describeObject(OBJECT_ID)).orElseThrow();

        // Then
        assertThat(details.getRootPath()).isEqualTo("000/000/0o1/o1");
        assertThat(db.inTransaction(() -> itemStore.findLayersWithRecordsUnder(details.getRootPath())))
            .containsExactly(itemStore.getTopLayerId());
        assertThat(db.inTransaction(() -> itemStore.existsPath(details.getRootPath() + "/inventory.json"))).isTrue();
    }
}
