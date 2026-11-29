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
import nl.knaw.dans.datavault.config.LayerReopenerConfig;
import nl.knaw.dans.datavault.core.LayerArchiveJob.Phase;
import nl.knaw.dans.datavault.core.LayerArchiveJob.Status;
import nl.knaw.dans.datavault.core.LayerArchiveJob.Type;
import nl.knaw.dans.datavault.db.LayerArchiveJobDao;
import nl.knaw.dans.datavault.db.UuidAsCharH2Dialect;
import nl.knaw.dans.layerstore.LayerState;
import nl.knaw.dans.layerstore.LayeredItemStore;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;

import java.io.IOException;
import java.time.Clock;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(DropwizardExtensionsSupport.class)
public class LayerReopenJobTaskTest {
    private static final long LAYER_ID = 1L;
    // Close to the real time, as the DAO uses the system clock to decide whether a parked job is due
    private static final Instant NOW = Instant.now().truncatedTo(ChronoUnit.SECONDS);

    public final DAOTestExtension daoTestRule = DAOTestExtension.newBuilder()
        .addEntityClass(LayerArchiveJob.class)
        .setProperty("hibernate.dialect", UuidAsCharH2Dialect.class.getName())
        .build();

    private LayerArchiveJobDao dao;
    private LayeredItemStore store;
    private LayerReopenerConfig config;
    private Clock clock;

    @BeforeEach
    public void setUp() {
        daoTestRule.getSessionFactory().getCurrentSession().beginTransaction();
        dao = new LayerArchiveJobDao(daoTestRule.getSessionFactory(), Type.REOPEN, 2);
        store = mock(LayeredItemStore.class);
        config = new LayerReopenerConfig();
        config.setRecallCheckInterval(Duration.minutes(10));
        config.setMaxRecallWait(Duration.days(3));
        clock = Clock.fixed(NOW, ZoneOffset.UTC);
    }

    private void runOnce() {
        var job = dao.nextInputs().get(0);
        new LayerReopenJobTaskFactory(dao, store, config, clock).create(job).run();
    }

    private void registerAndRun() {
        dao.registerReopen(LAYER_ID);
        runOnce();
    }

    private LayerArchiveJob theJob() {
        return dao.list().get(0);
    }

    private void archivedAndRecalled(boolean recalled) {
        when(store.getLayerState(LAYER_ID)).thenReturn(LayerState.ARCHIVED);
        when(store.isLayerRecalled(LAYER_ID)).thenReturn(recalled);
    }

    @Test
    public void open_layer_ends_in_success_without_reopening() throws Exception {
        when(store.getLayerState(LAYER_ID)).thenReturn(LayerState.OPEN);
        when(store.isLayerRecalled(LAYER_ID)).thenReturn(true);

        registerAndRun();

        verify(store, never()).reopenLayer(anyLong());
        assertThat(theJob().getStatus()).isEqualTo(Status.SUCCESS);
        assertThat(theJob().getMessage()).isEqualTo("Layer was already open");
        assertThat(theJob().getActiveLayerId()).isNull();
    }

    @Test
    public void closed_layer_is_reopened_without_recall() throws Exception {
        when(store.getLayerState(LAYER_ID)).thenReturn(LayerState.CLOSED);
        when(store.isLayerRecalled(LAYER_ID)).thenReturn(true);

        registerAndRun();

        verify(store).reopenLayer(LAYER_ID);
        verify(store, never()).requestLayerRecall(anyLong());
        assertThat(theJob().getStatus()).isEqualTo(Status.SUCCESS);
        assertThat(theJob().getPhase()).isNull();
    }

    @Test
    public void archived_layer_that_needs_no_recall_is_reopened_at_once() throws Exception {
        archivedAndRecalled(true);

        registerAndRun();

        verify(store, never()).requestLayerRecall(anyLong());
        verify(store).reopenLayer(LAYER_ID);
        assertThat(theJob().getStatus()).isEqualTo(Status.SUCCESS);
        assertThat(theJob().getRecallRequested()).isNull();
    }

    @Test
    public void recall_is_requested_and_job_is_parked_until_next_check() throws Exception {
        archivedAndRecalled(false);

        registerAndRun();

        verify(store).requestLayerRecall(LAYER_ID);
        verify(store, never()).reopenLayer(anyLong());
        var job = theJob();
        assertThat(job.getStatus()).isEqualTo(Status.PENDING);
        assertThat(job.getPhase()).isEqualTo(Phase.RECALLING);
        assertThat(job.getRecallRequested().toInstant()).isEqualTo(NOW);
        assertThat(job.getNotBefore().toInstant()).isEqualTo(NOW.plusSeconds(600));
        assertThat(job.getAttempts()).isZero();
        assertThat(job.getActiveLayerId()).isEqualTo(LAYER_ID);
        assertThat(dao.nextInputs()).isEmpty();
    }

    @Test
    public void recall_is_not_requested_again_while_waiting() throws Exception {
        archivedAndRecalled(false);
        var job = dao.registerReopen(LAYER_ID);
        job.setRecallRequested(OffsetDateTime.ofInstant(NOW.minusSeconds(3600), ZoneOffset.UTC));
        job.setPhase(Phase.RECALLING);

        runOnce();

        verify(store, never()).requestLayerRecall(anyLong());
        verify(store, never()).reopenLayer(anyLong());
        verify(store, never()).getLayerState(anyLong());
        assertThat(theJob().getStatus()).isEqualTo(Status.PENDING);
        assertThat(theJob().getRecallRequested().toInstant()).isEqualTo(NOW.minusSeconds(3600));
        assertThat(theJob().getNotBefore().toInstant()).isEqualTo(NOW.plusSeconds(600));
    }

    @Test
    public void layer_is_reopened_once_recall_has_completed() throws Exception {
        archivedAndRecalled(false);
        var job = dao.registerReopen(LAYER_ID);
        runOnce();
        when(store.isLayerRecalled(LAYER_ID)).thenReturn(true);
        job.setNotBefore(null);

        runOnce();

        verify(store).requestLayerRecall(LAYER_ID);
        verify(store).reopenLayer(LAYER_ID);
        assertThat(theJob().getStatus()).isEqualTo(Status.SUCCESS);
        assertThat(theJob().getPhase()).isEqualTo(Phase.UNARCHIVING);
        assertThat(theJob().getActiveLayerId()).isNull();
    }

    @Test
    public void job_fails_when_recall_takes_longer_than_max_recall_wait() throws Exception {
        archivedAndRecalled(false);
        var job = dao.registerReopen(LAYER_ID);
        job.setRecallRequested(OffsetDateTime.ofInstant(NOW.minusSeconds(3 * 24 * 3600 + 1), ZoneOffset.UTC));

        runOnce();

        verify(store, never()).reopenLayer(anyLong());
        assertThat(theJob().getStatus()).isEqualTo(Status.FAILED);
        assertThat(theJob().getMessage()).contains("did not complete within");
        assertThat(theJob().getActiveLayerId()).isNull();
    }

    @Test
    public void job_is_requeued_when_moratorium_is_in_effect() {
        when(store.getLayerState(LAYER_ID)).thenReturn(LayerState.ARCHIVED);
        when(store.isLayerRecalled(LAYER_ID)).thenThrow(new MoratoriumException(NOW));

        registerAndRun();

        assertThat(theJob().getStatus()).isEqualTo(Status.PENDING);
        assertThat(theJob().getNotBefore()).isNull();
        assertThat(theJob().getAttempts()).isZero();
    }

    @Test
    public void job_fails_when_reopening_throws() throws Exception {
        when(store.getLayerState(LAYER_ID)).thenReturn(LayerState.CLOSED);
        when(store.isLayerRecalled(LAYER_ID)).thenReturn(true);
        doThrow(new IOException("disk full")).when(store).reopenLayer(LAYER_ID);

        registerAndRun();

        assertThat(theJob().getStatus()).isEqualTo(Status.FAILED);
        assertThat(theJob().getMessage()).contains("disk full");
    }

    @Test
    public void job_fails_when_recall_status_cannot_be_determined() {
        when(store.getLayerState(LAYER_ID)).thenReturn(LayerState.ARCHIVED);
        when(store.isLayerRecalled(LAYER_ID)).thenThrow(new CommandFailedException("Checking recall status", 127, "dafind: command not found"));

        registerAndRun();

        assertThat(theJob().getStatus()).isEqualTo(Status.FAILED);
        assertThat(theJob().getMessage()).contains("command not found");
    }

    @AfterEach
    public void tearDown() {
        daoTestRule.getSessionFactory().getCurrentSession().getTransaction().rollback();
    }
}
