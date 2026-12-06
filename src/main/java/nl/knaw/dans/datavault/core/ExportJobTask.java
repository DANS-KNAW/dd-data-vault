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

import lombok.extern.slf4j.Slf4j;
import nl.knaw.dans.datavault.config.ExportConfig;
import nl.knaw.dans.datavault.core.ExportJob.Phase;
import nl.knaw.dans.datavault.core.ExportJob.State;
import nl.knaw.dans.datavault.db.ExportJobDao;
import nl.knaw.dans.layerstore.ExtractionListener;
import nl.knaw.dans.layerstore.LayeredItemStore;
import nl.knaw.dans.layerstore.PathList;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.time.Clock;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorCompletionService;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Runs an {@link ExportJob}, or resumes it after a restart of the service:
 * <ol>
 *     <li>SELECTING: selects the files to export from the layer database and writes their paths to a path list per layer (see
 *     {@link ExportSelector#select}); redone completely when resumed;</li>
 *     <li>FETCHING: requests the recall of the archives of all layers that need one, then extracts the listed files from each layer into the storage
 *     root, at most <code>maxParallelDownloads</code> layers at a time, each in a thread of its own; layers that are DONE are skipped when
 *     resumed;</li>
 *     <li>CHECKING: checks that every listed file exists and compares the inventories in the object roots with the copies in the database (a difference
 *     is a warning);</li>
 *     <li>DONE.</li>
 * </ol>
 * The job runs in the thread of the polling task executor, so only one export runs at a time. It checks every few seconds whether it has been
 * cancelled (state CANCELLING, see {@link ExportJobDao#cancel(UUID)}); it then interrupts its threads, which stops running downloads and extractions,
 * deletes the directory of the job and becomes CANCELLED. If anything fails, the job becomes FAILED; it cannot be resumed.
 * <p>
 * Each status update has a unit of work of its own (see {@link ExportJobDao}), as has each query of the layer database (see {@link ExportSelector}).
 */
@Slf4j
public class ExportJobTask implements Runnable {
    private static final long CANCEL_CHECK_INTERVAL_MILLIS = 2000;
    private static final int MAX_MISSING_FILES_REPORTED = 10;
    private static final int MAX_WARNINGS_RECORDED = 1000;
    private static final int INVENTORY_BATCH_SIZE = 100;

    private final UUID jobId;
    private final ExportJobDao dao;
    private final ExportSelector selector;
    private final LayeredItemStore layeredItemStore;
    private final ExportConfig config;
    private final Clock clock;

    public ExportJobTask(UUID jobId, ExportJobDao dao, ExportSelector selector, LayeredItemStore layeredItemStore, ExportConfig config, Clock clock) {
        this.jobId = jobId;
        this.dao = dao;
        this.selector = selector;
        this.layeredItemStore = layeredItemStore;
        this.config = config;
        this.clock = clock;
    }

    private static class CancelledException extends Exception {
    }

    @Override
    public void run() {
        ExportJob job = null;
        try {
            job = dao.start(jobId);
            if (job.getState() == State.CANCELLING) {
                cancel(job);
                return;
            }
            if (job.getState() != State.RUNNING) {
                return;
            }
            log.info("Export job {} running (phase {}), up to layer {}", jobId, job.getPhase(), job.getUpToLayerId());
            var message = export(job);
            if (dao.finish(jobId, State.DONE, message) == State.CANCELLING) {
                cancel(job);
                return;
            }
            log.info("Export job {} DONE: {}", jobId, message);
        }
        catch (CancelledException e) {
            cancel(job);
        }
        catch (Exception e) {
            log.error("Export job {} failed", jobId, e);
            try {
                if (dao.finish(jobId, State.FAILED, describe(e)) == State.CANCELLING && job != null) {
                    cancel(job);
                }
            }
            catch (Exception e2) {
                log.error("Could not record the failure of export job {}", jobId, e2);
            }
        }
    }

    private void cancel(ExportJob job) {
        try {
            ExportJobDirectory.delete(job);
            dao.finish(jobId, State.CANCELLED, "Cancelled; the directory of the job has been deleted");
            log.info("Export job {} CANCELLED", jobId);
        }
        catch (Exception e) {
            // Stays CANCELLING, so that the cleanup is tried again at the next poll
            log.error("Could not complete the cancellation of export job {}; trying again later", jobId, e);
        }
    }

    private String export(ExportJob job) throws Exception {
        var storageRoot = Files.createDirectories(job.getStorageRootPath());
        var workDir = Files.createDirectories(job.getWorkDirPath());
        Files.createDirectories(job.getTransferDirPath());
        if (job.getPhase() == null || job.getPhase() == Phase.SELECTING) {
            dao.setPhase(jobId, Phase.SELECTING);
            var objectRoots = job.isAllObjects() ? null : dao.findObjects(jobId).stream().map(ExportJobObject::getObjectRootPath).toList();
            var selection = selector.select(job.getUpToLayerId(), objectRoots, storageRoot, workDir);
            dao.saveSelection(jobId, selection.fileCountsByLayer());
            log.info("Export job {}: selected {} files of {} objects from {} layers", jobId,
                selection.fileCountsByLayer().values().stream().mapToLong(Long::longValue).sum(), selection.objectRootCount(),
                selection.fileCountsByLayer().size());
            checkCancelled();
        }
        if (job.getPhase() != Phase.CHECKING) {
            dao.setPhase(jobId, Phase.FETCHING);
            fetch(job);
            checkCancelled();
        }
        dao.setPhase(jobId, Phase.CHECKING);
        return check(job);
    }

    private void checkCancelled() throws CancelledException {
        if (dao.getState(jobId) == State.CANCELLING) {
            throw new CancelledException();
        }
    }

    private void fetch(ExportJob job) throws Exception {
        var layers = dao.findLayers(jobId).stream().filter(layer -> layer.getState() != ExportJobLayer.State.DONE).toList();
        if (layers.isEmpty()) {
            return;
        }
        // Requested for all layers first, so that the recalls proceed in parallel, also for layers that wait for a free thread
        for (var layer : layers) {
            checkCancelled();
            requestRecallIfNeeded(layer);
        }
        var recallRequested = new HashMap<Long, OffsetDateTime>();
        dao.findLayers(jobId).forEach(layer -> recallRequested.put(layer.getLayerId(), layer.getRecallRequested()));
        var executor = createExecutor();
        try {
            var completionService = new ExecutorCompletionService<Long>(executor);
            var futures = new ArrayList<Future<Long>>();
            for (var layer : layers) {
                futures.add(completionService.submit(() -> fetchLayer(job, layer.getLayerId(), recallRequested.get(layer.getLayerId()))));
            }
            for (var done = 0; done < futures.size(); ) {
                var future = completionService.poll(CANCEL_CHECK_INTERVAL_MILLIS, TimeUnit.MILLISECONDS);
                if (future == null) {
                    checkCancelled();
                    continue;
                }
                try {
                    var layerId = future.get();
                    log.info("Export job {}: files of layer {} extracted", jobId, layerId);
                    done++;
                }
                catch (ExecutionException e) {
                    throw e.getCause() instanceof Exception cause ? cause : e;
                }
            }
        }
        finally {
            executor.shutdownNow();
            if (!executor.awaitTermination(1, TimeUnit.MINUTES)) {
                log.warn("Export job {}: not all threads stopped within a minute", jobId);
            }
        }
    }

    private ExecutorService createExecutor() {
        var count = new AtomicInteger();
        return Executors.newFixedThreadPool(config.getMaxParallelDownloads(), runnable -> {
            var thread = new Thread(runnable, "export-" + jobId + "-" + count.incrementAndGet());
            thread.setDaemon(true);
            return thread;
        });
    }

    private void requestRecallIfNeeded(ExportJobLayer layer) {
        if (layer.getRecallRequested() != null) {
            return;
        }
        try {
            if (!layeredItemStore.isLayerRecalled(layer.getLayerId())) {
                log.info("Export job {}: requesting recall of the archive of layer {}", jobId, layer.getLayerId());
                layeredItemStore.requestLayerRecall(layer.getLayerId());
                dao.layerRecallRequested(jobId, layer.getLayerId(), OffsetDateTime.now(clock));
            }
        }
        catch (MoratoriumException e) {
            // The thread for the layer tries again
            log.warn("Export job {}: recall of the archive of layer {} postponed: {}", jobId, layer.getLayerId(), e.getMessage());
        }
    }

    /*
     * Runs in a thread of its own. Returns the layer id when the files have been extracted.
     */
    private Long fetchLayer(ExportJob job, long layerId, OffsetDateTime recallRequested) throws Exception {
        var pathList = ExportSelector.pathList(job.getWorkDirPath(), layerId);
        while (true) {
            if (Thread.currentThread().isInterrupted()) {
                throw new InterruptedException();
            }
            try {
                if (!layeredItemStore.isLayerRecalled(layerId)) {
                    var now = OffsetDateTime.now(clock);
                    if (recallRequested == null) {
                        layeredItemStore.requestLayerRecall(layerId);
                        recallRequested = now;
                        dao.layerRecallRequested(jobId, layerId, now);
                    }
                    else if (now.isAfter(recallRequested.plus(config.getMaxRecallWait().toJavaDuration()))) {
                        throw new IllegalStateException("Recall of the archive of layer %d, requested at %s, did not complete within %s"
                            .formatted(layerId, recallRequested, config.getMaxRecallWait()));
                    }
                    else {
                        dao.setLayerState(jobId, layerId, ExportJobLayer.State.RECALLING, "Waiting for the recall of the archive");
                    }
                    Thread.sleep(config.getRecallCheckInterval().toMilliseconds());
                    continue;
                }
                layeredItemStore.extractFiles(layerId, pathList, job.getStorageRootPath(), job.getTransferDirPath(), new LayerStateUpdater(layerId));
                dao.setLayerState(jobId, layerId, ExportJobLayer.State.DONE, null);
                return layerId;
            }
            catch (MoratoriumException e) {
                log.warn("Export job {}: layer {} postponed: {}", jobId, layerId, e.getMessage());
                dao.setLayerState(jobId, layerId, ExportJobLayer.State.PENDING, "Postponed: " + e.getMessage());
                Thread.sleep(config.getRecallCheckInterval().toMilliseconds());
            }
            catch (InterruptedException | CommandInterruptedException e) {
                throw e;
            }
            catch (Exception e) {
                if (Thread.currentThread().isInterrupted()) {
                    throw e;
                }
                dao.setLayerState(jobId, layerId, ExportJobLayer.State.FAILED, describe(e));
                throw new IllegalStateException("Layer %d failed: %s".formatted(layerId, describe(e)), e);
            }
        }
    }

    /*
     * Shows in the state of the layer which step its extraction has reached.
     */
    private class LayerStateUpdater implements ExtractionListener {
        private final long layerId;

        LayerStateUpdater(long layerId) {
            this.layerId = layerId;
        }

        @Override
        public void downloading() {
            dao.setLayerState(jobId, layerId, ExportJobLayer.State.DOWNLOADING, null);
        }

        @Override
        public void extracting() {
            dao.setLayerState(jobId, layerId, ExportJobLayer.State.EXTRACTING, null);
        }
    }

    private String check(ExportJob job) throws Exception {
        var storageRoot = job.getStorageRootPath();
        var missing = new ArrayList<String>();
        var missingCount = 0L;
        var fileCount = 0L;
        for (var layer : dao.findLayers(jobId)) {
            checkCancelled();
            try (var paths = PathList.read(ExportSelector.pathList(job.getWorkDirPath(), layer.getLayerId()))) {
                for (var path : (Iterable<String>) paths::iterator) {
                    fileCount++;
                    if (!Files.isRegularFile(storageRoot.resolve(path))) {
                        missingCount++;
                        if (missing.size() < MAX_MISSING_FILES_REPORTED) {
                            missing.add(path + " (layer " + layer.getLayerId() + ")");
                        }
                    }
                }
            }
            catch (UncheckedIOException e) {
                throw e.getCause();
            }
        }
        if (missingCount > 0) {
            throw new IllegalStateException(
                "%d of %d listed files are missing after extraction, e.g. %s".formatted(missingCount, fileCount, missing));
        }
        List<String> objectRoots;
        try (var paths = PathList.read(job.getWorkDirPath().resolve(ExportSelector.OBJECT_ROOTS_FILE))) {
            objectRoots = paths.toList();
        }
        catch (UncheckedIOException e) {
            throw e.getCause();
        }
        var warnings = new ArrayList<String>();
        var warningCount = 0L;
        for (var start = 0; start < objectRoots.size(); start += INVENTORY_BATCH_SIZE) {
            checkCancelled();
            var batch = objectRoots.subList(start, Math.min(start + INVENTORY_BATCH_SIZE, objectRoots.size()));
            for (var warning : selector.compareInventories(job.getUpToLayerId(), batch, storageRoot)) {
                warningCount++;
                if (warnings.size() < MAX_WARNINGS_RECORDED) {
                    warnings.add(warning);
                }
            }
        }
        if (warningCount > warnings.size()) {
            warnings.add("... and %d more warnings (see the log)".formatted(warningCount - warnings.size()));
        }
        warnings.forEach(warning -> log.warn("Export job {}: {}", jobId, warning));
        dao.addWarnings(jobId, warnings);
        return "Exported %d files of %d objects; %d warnings. Validate the storage root %s with an external tool.".formatted(fileCount,
            objectRoots.size(), warningCount, storageRoot);
    }

    private static String describe(Throwable e) {
        return e.getClass().getSimpleName() + ": " + e.getMessage();
    }
}
