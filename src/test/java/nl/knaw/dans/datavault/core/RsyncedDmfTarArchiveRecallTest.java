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
import nl.knaw.dans.datavault.config.DmfTarArchiveProviderFactory;
import nl.knaw.dans.datavault.config.RecallConfig;
import nl.knaw.dans.layerstore.Archive;
import org.apache.commons.io.FileUtils;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInfo;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.Semaphore;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;

/**
 * Tests the recall of a dmftar from tape, with fake ssh, daget and dafind commands that act on the local file system. A file of the fake dmftar is in
 * state OFL (on tape) when it contains the word "offline", in state QUE (queued to be restaged) when it contains the word "queued", in state MIG when
 * it contains the word "migrating", and in state DUL (on disk) otherwise.
 */
public class RsyncedDmfTarArchiveRecallTest {
    private static final long LAYER_ID = 1700000000000L;
    private static final String NAME = LAYER_ID + ".dmftar";

    private Path binDir;
    private Path remoteDmfTar;
    private DmfTarArchiveProviderFactory config;
    private MoratoriumManager moratoriumManager;

    @BeforeEach
    public void setUp(TestInfo testInfo) throws IOException {
        var testDir = Path.of("target/test/RsyncedDmfTarArchiveRecallTest").resolve(testInfo.getTestMethod().orElseThrow().getName())
            .toAbsolutePath();
        FileUtils.deleteDirectory(testDir.toFile());
        binDir = Files.createDirectories(testDir.resolve("bin"));
        var remoteRoot = Files.createDirectories(testDir.resolve("remote"));
        remoteDmfTar = Files.createDirectories(remoteRoot.resolve(NAME).resolve("0000"));
        Files.writeString(remoteDmfTar.resolve("0000.tar"), "offline");
        Files.writeString(remoteDmfTar.resolve("0001.tar"), "online");

        var ssh = script("ssh", """
            for a in "$@"; do last=$a; done
            exec sh -c "$last"
            """);
        script("daget", """
            for f in "$@"; do echo online > "$f"; done
            """);
        // Like the dafind of the SURF Data Archive, this does not support negation with '!'. Supports only: dafind <dir> -type f -print-state
        script("dafind", """
            if [ "$#" -ne 4 ] || [ "$2 $3 $4" != "-type f -print-state" ]; then echo "dafind: error: unrecognized arguments: $*" >&2; exit 2; fi
            find "$1" -type f | while read -r f; do
              if grep -q offline "$f"; then s=OFL; elif grep -q queued "$f"; then s=QUE; elif grep -q migrating "$f"; then s=MIG; else s=DUL; fi
              echo "$f ($s)"
            done
            """);

        config = new DmfTarArchiveProviderFactory();
        config.setDmfTarExecutable(binDir.resolve("dmftar"));
        config.setSshExecutable(ssh);
        config.setUser("vault");
        config.setHost("localhost");
        config.setArchiveRoot(remoteRoot);
        config.setLocalTransferRoot(testDir.resolve("local-transfer"));
        // Use the default commands, but find the fake daget and dafind first
        var defaults = new RecallConfig();
        var path = "PATH=" + binDir + ":$PATH; ";
        config.getRecall().setRequestCommand(path + defaults.getRequestCommand());
        config.getRecall().setStatusCommand(path + defaults.getStatusCommand());
        config.getRetry().setMaxAttempts(3);
        config.getRetry().setBackoff(Duration.milliseconds(1));
        config.getMoratorium().setDuration(Duration.milliseconds(300));
        moratoriumManager = new MoratoriumManager(config.getMoratorium());
    }

    private Path script(String name, String body) throws IOException {
        var file = binDir.resolve(name);
        Files.writeString(file, "#!/bin/sh\n" + body);
        assertThat(file.toFile().setExecutable(true)).isTrue();
        return file;
    }

    private RsyncedDmfTarArchive createArchive() {
        return new RsyncedDmfTarArchive(LAYER_ID, mock(Archive.class), config, new ExternalCommandRunner(moratoriumManager, config.getRetry()),
            new LocalDmfTarRunner(config.getDmfTarExecutable()), moratoriumManager, new Semaphore(1));
    }

    @Test
    public void isRecalled_is_false_while_a_file_of_the_dmftar_is_on_tape() {
        assertThat(createArchive().isRecalled()).isFalse();
    }

    @Test
    public void isRecalled_is_true_when_all_files_of_the_dmftar_are_on_disk() throws Exception {
        Files.writeString(remoteDmfTar.resolve("0000.tar"), "online");

        assertThat(createArchive().isRecalled()).isTrue();
    }

    @Test
    public void isRecalled_is_false_for_a_file_in_a_state_other_than_REG_DUL_or_MIG() throws Exception {
        Files.writeString(remoteDmfTar.resolve("0000.tar"), "queued");

        assertThat(createArchive().isRecalled()).isFalse();
    }

    @Test
    public void isRecalled_is_true_for_a_file_that_is_being_migrated() throws Exception {
        Files.writeString(remoteDmfTar.resolve("0000.tar"), "migrating");

        assertThat(createArchive().isRecalled()).isTrue();
    }

    @Test
    public void isRecalled_is_false_if_no_files_are_listed() throws Exception {
        FileUtils.cleanDirectory(remoteDmfTar.toFile());

        assertThat(createArchive().isRecalled()).isFalse();
    }

    @Test
    public void isRecalled_handles_the_output_of_dafind_on_the_SURF_Data_Archive() {
        var output = "./1795620216725.dmftar/0000/1795620216725.dmftar.tar (%s)\n"
            + "./1795620216725.dmftar/0000/1795620216725.dmftar.tar.chksum (DUL)\n"
            + "./1795620216725.dmftar/0000/1795620216725.dmftar.tar.idx (DUL)\n";
        config.getRecall().setStatusCommand("printf '" + output.formatted("OFL").replace("\n", "\\n") + "'");
        assertThat(createArchive().isRecalled()).isFalse();

        config.getRecall().setStatusCommand("printf '" + output.formatted("DUL").replace("\n", "\\n") + "'");
        assertThat(createArchive().isRecalled()).isTrue();
    }

    @Test
    public void isRecalled_ignores_output_that_is_not_a_path_in_the_dmftar() throws Exception {
        Files.writeString(remoteDmfTar.resolve("0000.tar"), "online");
        config.getRecall().setStatusCommand(
            "echo 'Warning: Permanently added localhost (ED25519) to the list of known hosts.'; " + config.getRecall().getStatusCommand());

        assertThat(createArchive().isRecalled()).isTrue();
    }

    @Test
    public void requestRecall_recalls_all_files_of_the_dmftar() throws Exception {
        var archive = createArchive();

        archive.requestRecall();

        assertThat(archive.isRecalled()).isTrue();
        assertThat(remoteDmfTar.resolve("0000.tar")).hasContent("online");
    }

    @Test
    public void requestRecall_fails_if_the_recall_command_keeps_failing() {
        config.getRecall().setRequestCommand("echo 'daget: no such file'; exit 1");

        assertThatThrownBy(() -> createArchive().requestRecall())
            .isInstanceOf(CommandFailedException.class)
            .hasMessageContaining("no such file");
    }

    @Test
    public void requestRecall_can_be_repeated() throws Exception {
        var archive = createArchive();

        archive.requestRecall();
        archive.requestRecall();

        assertThat(archive.isRecalled()).isTrue();
    }

    @Test
    public void isRecalled_uses_the_configured_patterns() throws Exception {
        config.getRecall().setNotRecalledOn(List.of("matches-nothing"));

        // The file on tape is still listed, but no longer counts as "not recalled"
        assertThat(createArchive().isRecalled()).isTrue();
    }

    @Test
    public void isRecalled_fails_if_the_status_command_keeps_failing() {
        config.getRecall().setStatusCommand("echo 'dafind: command not found'; exit 127");

        assertThatThrownBy(() -> createArchive().isRecalled())
            .isInstanceOf(CommandFailedException.class)
            .hasMessageContaining("command not found");
    }

    @Test
    public void isRecalled_fails_if_the_dmftar_does_not_exist() throws Exception {
        FileUtils.deleteDirectory(remoteDmfTar.getParent().toFile());

        assertThatThrownBy(() -> createArchive().isRecalled()).isInstanceOf(CommandFailedException.class);
    }

    @Test
    public void isRecalled_starts_moratorium_when_the_connection_is_refused() {
        config.getRecall().setStatusCommand("echo 'ssh: connect to host localhost port 22: Connection refused'; exit 255");

        assertThatThrownBy(() -> createArchive().isRecalled()).isInstanceOf(MoratoriumException.class);
        assertThat(moratoriumManager.isUnderMoratorium()).isTrue();
    }

    @Test
    public void requestRecall_fails_under_moratorium() {
        config.getRecall().setStatusCommand("echo 'Connection refused'; exit 255");
        var archive = createArchive();
        assertThatThrownBy(archive::isRecalled).isInstanceOf(MoratoriumException.class);

        assertThatThrownBy(archive::requestRecall).isInstanceOf(MoratoriumException.class);
    }
}
