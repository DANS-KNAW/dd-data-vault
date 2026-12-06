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

import io.dropwizard.util.Duration;
import nl.knaw.dans.datavault.config.ExportConfig;
import nl.knaw.dans.datavault.core.ExportJob.Phase;
import nl.knaw.dans.datavault.core.ExportJob.State;
import nl.knaw.dans.datavault.db.ExportJobDao;
import nl.knaw.dans.layerstore.ExtractionListener;
import nl.knaw.dans.layerstore.LayeredItemStore;
import nl.knaw.dans.layerstore.PathList;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Tests the control flow of {@link ExportJobTask} with mocks: waiting for recalls, the moratorium, cancelling and resuming. The end-to-end behavior
 * is tested in {@link ExportObjectTest}.
 */
public class ExportJobTaskTest extends AbstractTestFixture {
    private static final long LAYER_1 = 1000L;
    private static final long LAYER_2 = 2000L;
    private static final Instant NOW = Instant.parse("2026-12-06T12:00:00Z");

    private final ExportJobDao dao = mock(ExportJobDao.class);
    private final ExportSelector selector = mock(ExportSelector.class);
    private final LayeredItemStore store = mock(LayeredItemStore.class);
    private final ExportConfig config = new ExportConfig();
    private ExportJob job;

    @BeforeEach
    public void setUp() throws Exception {
        super.setUp();
        config.setRecallCheckInterval(Duration.milliseconds(10));
        job = new ExportJob();
        job.setId(UUID.randomUUID());
        job.setState(State.RUNNING);
        job.setPhase(Phase.FETCHING);
        job.setUpToLayerId(LAYER_2);
        job.setDirectory(testDir.resolve(job.getId().toString()).toString());
        when(dao.start(job.getId())).thenReturn(job);
        when(dao.getState(job.getId())).thenReturn(State.RUNNING);
        when(dao.finish(any(), any(), any())).thenAnswer(invocation -> invocation.getArgument(1));
        when(store.isLayerRecalled(anyLong())).thenReturn(true);
    }

    /*
     * Prepares the job directory as the selection would: a path list per layer, the object roots and (as the extraction would) the files.
     */
    private void selected(ExportJobLayer... layers) throws Exception {
        var workDir = Files.createDirectories(job.getWorkDirPath());
        for (var layer : layers) {
            var path = "obj/file-" + layer.getLayerId();
            PathList.write(ExportSelector.pathList(workDir, layer.getLayerId()), List.of(path));
            Files.createDirectories(job.getStorageRootPath().resolve("obj"));
            Files.writeString(job.getStorageRootPath().resolve(path), "content");
        }
        PathList.write(workDir.resolve(ExportSelector.OBJECT_ROOTS_FILE), List.of("obj"));
        when(dao.findLayers(job.getId())).thenReturn(List.of(layers));
    }

    private ExportJobLayer layer(long layerId, ExportJobLayer.State state, OffsetDateTime recallRequested) {
        var layer = new ExportJobLayer(job.getId(), layerId, 1);
        layer.setState(state);
        layer.setRecallRequested(recallRequested);
        return layer;
    }

    private void run() {
        new ExportJobTask(job.getId(), dao, selector, store, config, Clock.fixed(NOW, ZoneOffset.UTC)).run();
    }

    @Test
    public void a_resumed_job_should_skip_the_selection_and_the_layers_that_are_done() throws Exception {
        selected(layer(LAYER_1, ExportJobLayer.State.DONE, null), layer(LAYER_2, ExportJobLayer.State.EXTRACTING, null));

        run();

        verify(selector, never()).select(anyLong(), any(), any(), any());
        verify(store, never()).extractFiles(eq(LAYER_1), any(), any(), any(), any());
        verify(store).extractFiles(eq(LAYER_2), eq(ExportSelector.pathList(job.getWorkDirPath(), LAYER_2)), eq(job.getStorageRootPath()),
            eq(job.getTransferDirPath()), any());
        verify(dao).setLayerState(job.getId(), LAYER_2, ExportJobLayer.State.DONE, null);
        verify(dao).finish(eq(job.getId()), eq(State.DONE), argThat(message -> message.contains("Exported 2 files of 1 objects; 0 warnings")));
    }

    @Test
    public void the_layer_state_should_show_the_step_that_the_extraction_has_reached() throws Exception {
        selected(layer(LAYER_1, ExportJobLayer.State.PENDING, null));
        doAnswer(invocation -> {
            ExtractionListener listener = invocation.getArgument(4);
            listener.downloading();
            listener.extracting();
            return null;
        }).when(store).extractFiles(eq(LAYER_1), any(), any(), any(), any());

        run();

        var inOrder = inOrder(dao);
        inOrder.verify(dao).setLayerState(job.getId(), LAYER_1, ExportJobLayer.State.DOWNLOADING, null);
        inOrder.verify(dao).setLayerState(job.getId(), LAYER_1, ExportJobLayer.State.EXTRACTING, null);
        inOrder.verify(dao).setLayerState(job.getId(), LAYER_1, ExportJobLayer.State.DONE, null);
    }

    @Test
    public void a_job_should_request_the_recall_of_an_archive_once_and_wait_for_it() throws Exception {
        selected(layer(LAYER_1, ExportJobLayer.State.PENDING, null));
        // Checked by the up-front pass, then twice by the thread of the layer before it is recalled
        when(store.isLayerRecalled(LAYER_1)).thenReturn(false, false, false, true);
        doAnswer(invocation -> {
            when(dao.findLayers(job.getId())).thenReturn(List.of(layer(LAYER_1, ExportJobLayer.State.RECALLING, invocation.getArgument(2))));
            return null;
        }).when(dao).layerRecallRequested(eq(job.getId()), eq(LAYER_1), any());

        run();

        verify(store, times(1)).requestLayerRecall(LAYER_1);
        verify(dao).layerRecallRequested(job.getId(), LAYER_1, OffsetDateTime.ofInstant(NOW, ZoneOffset.UTC));
        verify(dao, atLeastOnce()).setLayerState(job.getId(), LAYER_1, ExportJobLayer.State.RECALLING, "Waiting for the recall of the archive");
        verify(store).extractFiles(eq(LAYER_1), any(), any(), any(), any());
        verify(dao).finish(eq(job.getId()), eq(State.DONE), anyString());
    }

    @Test
    public void a_job_should_fail_if_a_recall_takes_too_long() throws Exception {
        config.setMaxRecallWait(Duration.days(3));
        var requested = OffsetDateTime.ofInstant(NOW, ZoneOffset.UTC).minusDays(4);
        selected(layer(LAYER_1, ExportJobLayer.State.RECALLING, requested));
        when(store.isLayerRecalled(LAYER_1)).thenReturn(false);

        run();

        verify(store, never()).requestLayerRecall(anyLong());
        verify(store, never()).extractFiles(anyLong(), any(), any(), any(), any());
        verify(dao).setLayerState(eq(job.getId()), eq(LAYER_1), eq(ExportJobLayer.State.FAILED),
            argThat(message -> message.contains("did not complete within")));
        verify(dao).finish(eq(job.getId()), eq(State.FAILED), argThat(message -> message.contains("Layer " + LAYER_1 + " failed")));
    }

    @Test
    public void a_layer_should_be_postponed_under_a_moratorium() throws Exception {
        selected(layer(LAYER_1, ExportJobLayer.State.PENDING, null));
        doThrow(new MoratoriumException(NOW.plusSeconds(60))).doNothing().when(store).extractFiles(eq(LAYER_1), any(), any(), any(), any());

        run();

        verify(dao).setLayerState(eq(job.getId()), eq(LAYER_1), eq(ExportJobLayer.State.PENDING),
            argThat(message -> message.startsWith("Postponed")));
        verify(store, times(2)).extractFiles(eq(LAYER_1), any(), any(), any(), any());
        verify(dao).finish(eq(job.getId()), eq(State.DONE), anyString());
    }

    @Test
    public void a_job_cancelled_during_extraction_should_stop_the_extraction_and_delete_its_directory() throws Exception {
        selected(layer(LAYER_1, ExportJobLayer.State.PENDING, null));
        var interrupted = new AtomicBoolean();
        doAnswer(invocation -> {
            when(dao.getState(job.getId())).thenReturn(State.CANCELLING);
            try {
                Thread.sleep(60_000);
            }
            catch (InterruptedException e) {
                interrupted.set(true);
                throw e;
            }
            return null;
        }).when(store).extractFiles(eq(LAYER_1), any(), any(), any(), any());
        var start = System.nanoTime();

        run();

        assertThat(interrupted).isTrue();
        assertThat(TimeUnit.NANOSECONDS.toSeconds(System.nanoTime() - start)).isLessThan(20);
        verify(dao).finish(eq(job.getId()), eq(State.CANCELLED), anyString());
        verify(dao, never()).finish(eq(job.getId()), eq(State.FAILED), any());
        assertThat(job.getDirectoryPath()).doesNotExist();
    }

    @Test
    public void a_job_that_is_cancelling_at_startup_should_only_clean_up() throws Exception {
        job.setState(State.CANCELLING);
        Files.createDirectories(job.getStorageRootPath());

        run();

        verify(dao).finish(eq(job.getId()), eq(State.CANCELLED), anyString());
        verify(dao, never()).findLayers(any());
        assertThat(job.getDirectoryPath()).doesNotExist();
    }

    @Test
    public void a_new_job_should_select_and_save_the_selection_before_fetching() throws Exception {
        job.setPhase(null);
        var objects = List.of(new ExportJobObject(job.getId(), "o1", "root/o1", false));
        when(dao.findObjects(job.getId())).thenReturn(objects);
        selected(layer(LAYER_1, ExportJobLayer.State.PENDING, null));
        var counts = new TreeMap<Long, Long>(Map.of(LAYER_1, 1L));
        when(selector.select(eq(LAYER_2), eq(List.of("root/o1")), any(Path.class), any(Path.class))).thenReturn(
            new ExportSelector.Selection(counts, 1));

        run();

        verify(dao).setPhase(job.getId(), Phase.SELECTING);
        verify(dao).saveSelection(job.getId(), counts);
        verify(dao).setPhase(job.getId(), Phase.FETCHING);
        verify(dao).setPhase(job.getId(), Phase.CHECKING);
        verify(selector).compareInventories(LAYER_2, List.of("obj"), job.getStorageRootPath());
        verify(dao).finish(eq(job.getId()), eq(State.DONE), anyString());
    }

    @Test
    public void a_job_should_fail_if_a_listed_file_is_missing_after_extraction() throws Exception {
        selected(layer(LAYER_1, ExportJobLayer.State.DONE, null));
        Files.delete(job.getStorageRootPath().resolve("obj/file-" + LAYER_1));

        run();

        verify(dao).finish(eq(job.getId()), eq(State.FAILED), argThat(message -> message.contains("1 of 1 listed files are missing")));
    }
}
