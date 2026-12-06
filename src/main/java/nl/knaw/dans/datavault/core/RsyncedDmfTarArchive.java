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
import nl.knaw.dans.datavault.config.DmfTarArchiveProviderFactory;
import nl.knaw.dans.layerstore.ExtractionListener;
import nl.knaw.dans.layerstore.Archive;
import nl.knaw.dans.layerstore.Item;
import nl.knaw.dans.layerstore.PathList;
import nl.knaw.dans.layerstore.ReservedEntries;
import org.apache.commons.codec.binary.Hex;
import org.apache.commons.io.FileUtils;

import java.io.BufferedOutputStream;
import java.io.FilterInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.BasicFileAttributes;
import java.nio.file.attribute.PosixFilePermission;
import java.nio.file.attribute.PosixFilePermissions;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Semaphore;
import java.util.regex.Pattern;

/**
 * An {@link Archive} that is a dmftar directory on a remote host, which is not written to the remote host directly by dmftar, but created locally
 * first and then transferred with rsync, so that interrupted connections can be resumed.
 * <p>
 * Archiving a layer takes these steps, each of which can be repeated after a failure or a restart of the service:
 * <ol>
 *     <li>create the dmftar directory in the local transfer root (a leftover complete one from an earlier attempt is reused);</li>
 *     <li>rsync it into the directory <code>&lt;name&gt;.partial</code> under the remote archive root, retrying until it is complete;</li>
 *     <li>run dmftar's verify on the remote copy;</li>
 *     <li>move the verified copy to its final place in the remote archive root, replacing an existing one;</li>
 *     <li>remove the local dmftar directory.</li>
 * </ol>
 * The dmftar directory itself cannot be renamed after the transfer, because the names of the volumes inside it are derived from its name; therefore the <code>.partial</code>
 * directory is a wrapper around it. The archive only becomes visible in the remote archive root at step 4, so a partial transfer is never mistaken for an archive. The caller removes the staging directory after
 * {@link #archiveFrom(Path)} returns normally.
 * <p>
 * Reading from the archive is delegated to the given remote archive.
 */
@Slf4j
public class RsyncedDmfTarArchive implements Archive {
    public static final String PARTIAL_SUFFIX = ".partial";
    private static final String COMPLETE_MARKER_SUFFIX = ".complete";
    private static final Set<PosixFilePermission> DELETE_PERMISSIONS = PosixFilePermissions.fromString("rwxr-xr-x");
    static final String PADDING_MESSAGE = """
        This file exists only to pad this DANS Data Vault layer archive to the minimal archive size of the
        tape storage (at least %s). It is not part of the OCFL storage root and contains no data.
        After extracting the layer archives, this file can be removed.
        """;

    private final Archive remoteArchive;
    private final MoratoriumManager moratoriumManager;
    private final ExternalCommandRunner commandRunner;
    private final LocalDmfTarRunner localDmfTarRunner;
    private final Semaphore unarchiveSlots;
    private final DmfTarArchiveProviderFactory config;
    private final String name;
    private final Path remoteDir;
    private final Path remoteTransferDir;
    private final Path localDmfTar;
    private final Path completeMarker;
    private final Map<String, String> placeholders;
    private final List<Pattern> notRecalledOn;

    public RsyncedDmfTarArchive(long layerId, Archive remoteArchive, DmfTarArchiveProviderFactory config, ExternalCommandRunner commandRunner,
        LocalDmfTarRunner localDmfTarRunner, MoratoriumManager moratoriumManager, Semaphore unarchiveSlots) {
        this.remoteArchive = remoteArchive;
        this.config = config;
        this.commandRunner = commandRunner;
        this.localDmfTarRunner = localDmfTarRunner;
        this.moratoriumManager = moratoriumManager;
        this.unarchiveSlots = unarchiveSlots;
        this.name = layerId + ".dmftar";
        this.remoteDir = config.getArchiveRoot();
        this.remoteTransferDir = remoteDir.resolve(name + PARTIAL_SUFFIX);
        var localTransferRoot = config.getLocalTransferRoot().toAbsolutePath();
        this.localDmfTar = localTransferRoot.resolve(name);
        this.completeMarker = localTransferRoot.resolve(name + COMPLETE_MARKER_SUFFIX);
        this.placeholders = Map.of(
            "user", config.getUser(),
            "host", config.getHost(),
            "remoteDir", remoteDir.toString(),
            "remoteTransferDir", remoteTransferDir.toString(),
            "localDir", localTransferRoot.toString(),
            "name", name);
        this.notRecalledOn = config.getRecall().getNotRecalledOnPatterns();
    }

    static String quote(Path path) {
        return "'" + path.toString().replace("'", "'\\''") + "'";
    }

    @Override
    public InputStream readFile(String filePath) throws IOException {
        moratoriumManager.failIfUnderMoratorium();
        try {
            var in = remoteArchive.readFile(filePath);
            return new FilterInputStream(in) {

                @Override
                public int read() throws IOException {
                    moratoriumManager.failIfUnderMoratorium();
                    try {
                        return super.read();
                    }
                    catch (Exception e) {
                        checkMoratorium(e);
                        moratoriumManager.failIfUnderMoratorium();
                        throw e;
                    }
                }

                @Override
                public int read(byte[] b, int off, int len) throws IOException {
                    moratoriumManager.failIfUnderMoratorium();
                    try {
                        return super.read(b, off, len);
                    }
                    catch (Exception e) {
                        checkMoratorium(e);
                        moratoriumManager.failIfUnderMoratorium();
                        throw e;
                    }
                }

                @Override
                public int available() throws IOException {
                    moratoriumManager.failIfUnderMoratorium();
                    try {
                        return super.available();
                    }
                    catch (Exception e) {
                        checkMoratorium(e);
                        moratoriumManager.failIfUnderMoratorium();
                        throw e;
                    }
                }

                @Override
                public long skip(long n) throws IOException {
                    moratoriumManager.failIfUnderMoratorium();
                    try {
                        return super.skip(n);
                    }
                    catch (Exception e) {
                        checkMoratorium(e);
                        moratoriumManager.failIfUnderMoratorium();
                        throw e;
                    }
                }

                @Override
                public void close() throws IOException {
                    try {
                        super.close();
                    }
                    catch (Exception e) {
                        checkMoratorium(e);
                        moratoriumManager.failIfUnderMoratorium();
                        throw e;
                    }
                }
            };
        }
        catch (Exception e) {
            checkMoratorium(e);
            moratoriumManager.failIfUnderMoratorium();
            throw e;
        }
    }

    /**
     * Downloads the dmftar directory with rsync (retrying and resuming as needed), optionally verifies it, unpacks it into the staging directory and
     * removes the local copy. At most the configured number of layers is unarchived at the same time.
     */
    @Override
    public void unarchiveTo(Path stagingDir) {
        moratoriumManager.failIfUnderMoratorium();
        try {
            unarchiveSlots.acquire();
        }
        catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while waiting to unarchive " + name, e);
        }
        try {
            if (Files.exists(completeMarker)) {
                // Leftover of archiving the layer; it may differ from what is in the archive
                deleteLocalDmfTar();
            }
            Files.createDirectories(localDmfTar.getParent());
            commandRunner.runWithRetry(config.getRsyncDownload(), placeholders, "Downloading " + name, null);
            if (config.isVerifyDownloadedCopy() && !localDmfTarRunner.verify(localDmfTar)) {
                // Download again next time
                deleteLocalDmfTar();
                throw new IllegalStateException("Verification of downloaded " + name + " failed");
            }
            localDmfTarRunner.untarArchive(localDmfTar, stagingDir);
            Files.deleteIfExists(stagingDir.resolve(ReservedEntries.PADDING_FILE));
            deleteLocalDmfTar();
        }
        catch (IOException e) {
            throw new UncheckedIOException("Could not unarchive " + name + " to " + stagingDir, e);
        }
        finally {
            unarchiveSlots.release();
        }
    }

    /**
     * Extracts the listed files: downloads the dmftar into <code>workDir</code> with the configured <code>rsyncDownload</code> command (with
     * <code>${localDir}</code> set to <code>workDir</code>, so that the local transfer root, which the archiving of layers uses, is not touched),
     * extracts the files with dmftar into <code>targetDir</code> and deletes the download, also if extracting fails or is interrupted. The archive
     * must have been recalled (see {@link #isRecalled()}). Unlike {@link #unarchiveTo(Path)}, this does not take one of the slots for unarchiving:
     * the caller limits the number of parallel extractions. A verification of the download is not needed: dmftar checks the checksums of all volumes
     * when it extracts. The listener is told when the download starts and when the extraction starts.
     *
     * @throws MoratoriumException      if a moratorium is (or becomes) in effect
     * @throws CommandFailedException   if the download keeps failing
     * @throws IOException              if dmftar fails, e.g. because a listed file is not in the archive
     * @throws InterruptedException     if the thread is interrupted; a running download or extraction is then stopped
     * @throws IllegalArgumentException if a listed path is absolute or contains a <code>..</code> segment
     */
    @Override
    public void extractFiles(Path pathList, Path targetDir, Path workDir, ExtractionListener listener) throws IOException, InterruptedException {
        moratoriumManager.failIfUnderMoratorium();
        var localDir = workDir.toAbsolutePath();
        var download = localDir.resolve(name);
        var memberList = localDir.resolve(name + ".members");
        var downloadPlaceholders = new HashMap<>(placeholders);
        downloadPlaceholders.put("localDir", localDir.toString());
        try {
            writeMemberList(pathList, memberList);
            listener.downloading();
            commandRunner.runWithRetry(config.getRsyncDownload(), downloadPlaceholders, "Downloading " + name + " to extract files", null);
            log.info("Extracting files listed in {} from {}", pathList, download);
            listener.extracting();
            localDmfTarRunner.extractFiles(download, memberList, targetDir);
        }
        catch (CommandInterruptedException e) {
            // The exception set the interrupted status again; an InterruptedException is thrown instead
            Thread.interrupted();
            var interrupted = new InterruptedException("Interrupted while downloading " + name);
            interrupted.initCause(e);
            throw interrupted;
        }
        finally {
            Files.deleteIfExists(memberList);
            deleteDmfTarDirectory(download);
        }
    }

    /*
     * dmftar's member names start with ./ because the vault archives a layer with . as root.
     */
    private static void writeMemberList(Path pathList, Path memberList) throws IOException {
        try (var paths = PathList.read(pathList); var writer = Files.newBufferedWriter(memberList, StandardCharsets.UTF_8)) {
            for (var path : (Iterable<String>) paths::iterator) {
                if (path.startsWith("/") || List.of(path.split("/")).contains("..")) {
                    throw new IllegalArgumentException("Path is absolute or points outside the archive: '" + path + "'");
                }
                PathList.append(writer, "./" + path);
            }
        }
        catch (UncheckedIOException e) {
            throw e.getCause();
        }
    }

    /**
     * Starts the recall of the dmftar from tape on the DMF host. The recall command is expected to return as soon as the recall has been requested,
     * without waiting for it to complete; use {@link #isRecalled()} to find out when it has. Requesting a recall again is harmless.
     *
     * @throws MoratoriumException    if a moratorium is (or becomes) in effect
     * @throws CommandFailedException if the recall command keeps failing
     */
    @Override
    public void requestRecall() {
        runRemote(config.getRecall().getRequestCommand(), "Requesting recall of " + name);
        log.info("Recall of {} requested", name);
    }

    /**
     * Runs the configured status command on the DMF host and concludes that the dmftar is recalled if none of the configured patterns matches its
     * output.
     *
     * @throws MoratoriumException    if a moratorium is (or becomes) in effect
     * @throws CommandFailedException if the status command keeps failing
     */
    @Override
    public boolean isRecalled() {
        var result = commandRunner.runWithRetry(config.sshCommand(config.getRecall().getStatusCommand()), placeholders,
            "Checking recall status of " + name, null);
        var output = result.output();
        var recalled = notRecalledOn.stream().noneMatch(pattern -> pattern.matcher(output).find());
        log.debug("{} recalled: {}", name, recalled);
        return recalled;
    }

    @Override
    public void archiveFrom(Path stagingDir) {
        try {
            prepareLocalDmfTar(stagingDir);
            commandRunner.runWithRetry(config.getRsyncUpload(), placeholders, "Uploading " + name, null);
            verifyRemoteCopy();
            moveRemoteCopyIntoPlace();
            deleteLocalDmfTar();
        }
        catch (IOException e) {
            throw new UncheckedIOException("Could not archive " + stagingDir + " as " + name, e);
        }
    }

    private void prepareLocalDmfTar(Path stagingDir) throws IOException {
        // Left over from an interrupted attempt; padding is only added just before taring
        var padding = stagingDir.resolve(ReservedEntries.PADDING_FILE);
        Files.deleteIfExists(padding);
        if (isCachedTarValid(stagingDir)) {
            log.info("Reusing complete local dmftar {} from an earlier attempt", localDmfTar);
            return;
        }
        deleteLocalDmfTar();
        // A copy from an earlier attempt may be based on different content, which rsync does not clean up
        runRemote("if [ -e %1$s ]; then chmod -R u+w %1$s 2>/dev/null || true; rm -rf %1$s; fi".formatted(quote(remoteTransferDir)),
            "Removing stale upload of " + name);
        Files.createDirectories(localDmfTar.getParent());
        log.info("Creating local dmftar {}", localDmfTar);
        try {
            writePaddingIfNeeded(stagingDir, padding);
            localDmfTarRunner.tarDirectory(stagingDir, localDmfTar);
        }
        finally {
            Files.deleteIfExists(padding);
        }
        Files.writeString(completeMarker, computeFingerprint(stagingDir));
    }

    /*
     * The tape storage requires a minimal file size. A layer whose content is smaller gets a file __PADDING__ in its root, consisting of a message
     * followed by NUL bytes, so that the archive reaches that size. The file is not an item of the item store (see ReservedEntries), so it is not in the
     * database, and it is removed again after taring and after unarchiving.
     */
    private void writePaddingIfNeeded(Path stagingDir, Path padding) throws IOException {
        var minimalSize = config.getMinimalArchiveSize().toBytes();
        var contentSize = FileUtils.sizeOfDirectory(stagingDir.toFile());
        if (contentSize >= minimalSize) {
            return;
        }
        var message = PADDING_MESSAGE.formatted(config.getMinimalArchiveSize()).getBytes(StandardCharsets.UTF_8);
        var nulBytes = Math.max(0, minimalSize - contentSize - message.length);
        log.info("Layer content of {} is {} bytes, less than the minimal archive size {}; adding {} with {} bytes", name, contentSize,
            config.getMinimalArchiveSize(), ReservedEntries.PADDING_FILE, message.length + nulBytes);
        try (var out = new BufferedOutputStream(Files.newOutputStream(padding))) {
            out.write(message);
            var buffer = new byte[1024 * 1024];
            for (var remaining = nulBytes; remaining > 0; ) {
                var count = (int) Math.min(buffer.length, remaining);
                out.write(buffer, 0, count);
                remaining -= count;
            }
        }
    }

    private boolean isCachedTarValid(Path stagingDir) {
        if (!Files.exists(completeMarker) || !Files.isDirectory(localDmfTar)) {
            return false;
        }
        try {
            var expectedFingerprint = Files.readString(completeMarker).trim();
            if (expectedFingerprint.isEmpty()) {
                return false;
            }
            return expectedFingerprint.equals(computeFingerprint(stagingDir));
        }
        catch (IOException e) {
            log.warn("Could not verify cached dmftar for {}: {}", name, e.getMessage());
            return false;
        }
    }

    private String computeFingerprint(Path stagingDir) throws IOException {
        try {
            var digest = MessageDigest.getInstance("SHA-256");
            try (var stream = Files.walk(stagingDir)) {
                var sortedPaths = stream.sorted().toList();
                for (var path : sortedPaths) {
                    var relative = stagingDir.relativize(path).toString();
                    if (ReservedEntries.isReserved(relative)) {
                        continue;
                    }
                    digest.update(relative.getBytes(StandardCharsets.UTF_8));
                    if (Files.isDirectory(path)) {
                        digest.update((byte) 1);
                    }
                    else {
                        digest.update((byte) 0);
                        var attrs = Files.readAttributes(path, BasicFileAttributes.class);
                        var buffer = ByteBuffer.allocate(Long.BYTES * 2 + Integer.BYTES);
                        var mtime = attrs.lastModifiedTime().toInstant();
                        buffer.putLong(attrs.size());
                        buffer.putLong(mtime.getEpochSecond());
                        buffer.putInt(mtime.getNano());
                        digest.update(buffer.array());
                    }
                }
            }
            return Hex.encodeHexString(digest.digest());
        }
        catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 not available", e);
        }
    }

    private void verifyRemoteCopy() throws IOException {
        var verify = config.getVerify();
        var result = commandRunner.runWithRetry(verify.getCommand(), placeholders, "Verifying " + name, verify.getInvalidOn());
        if (!result.succeeded() || (!verify.getInvalidOn().isEmpty() && result.output().contains(verify.getInvalidOn()))) {
            // Start from scratch on the next attempt
            try {
                deleteLocalDmfTar();
            }
            finally {
                runRemote("if [ -e %1$s ]; then chmod -R u+w %1$s 2>/dev/null || true; rm -rf %1$s; fi".formatted(quote(remoteTransferDir)),
                    "Removing invalid upload of " + name);
            }
            throw new IllegalStateException("Verification of uploaded " + name + " failed: " + result.output());
        }
    }

    /*
     * Can be repeated safely: if the verified copy has been moved already, it only removes the wrapper directory. An existing archive is moved aside while the new one is moved
     * into place, and only removed after that.
     */
    private void moveRemoteCopyIntoPlace() {
        var uploaded = quote(remoteTransferDir.resolve(name));
        var existing = quote(remoteDir.resolve(name));
        var backup = quote(remoteTransferDir.resolve(name + ".bak"));
        var transferDir = quote(remoteTransferDir);
        runRemote(
            "if [ -e %1$s ]; then { if [ -e %2$s ]; then if [ -e %3$s ]; then chmod -R u+w %3$s 2>/dev/null || true; rm -rf %3$s; fi && mv %2$s %3$s; fi; } && mv %1$s %2$s; fi && if [ -e %4$s ]; then chmod -R u+w %4$s 2>/dev/null || true; rm -rf %4$s; fi"
                .formatted(uploaded, existing, backup, transferDir),
            "Moving " + name + " into place");
    }

    /*
     * Removes the archive on the remote host and any leftover upload, then the local copy of the last upload. Can be repeated safely. dmftar makes the
     * directories read-only, hence the chmod.
     */
    @Override
    public void delete() throws IOException {
        runRemote("for d in %s %s; do if [ -e \"$d\" ]; then chmod -R u+w \"$d\" 2>/dev/null || true; rm -rf \"$d\"; fi; done"
            .formatted(quote(remoteDir.resolve(name)), quote(remoteTransferDir)), "Deleting " + name);
        deleteLocalDmfTar();
    }

    private void deleteLocalDmfTar() throws IOException {
        Files.deleteIfExists(completeMarker);
        deleteDmfTarDirectory(localDmfTar);
    }

    private static void deleteDmfTarDirectory(Path dmfTar) throws IOException {
        if (Files.exists(dmfTar)) {
            // dmftar makes everything readonly, even the directories, so we need to set write-permissions to be able to delete the files in them.
            try (var stream = Files.walk(dmfTar)) {
                stream.filter(Files::isDirectory).forEach(path -> {
                    try {
                        Files.setPosixFilePermissions(path, DELETE_PERMISSIONS);
                    }
                    catch (IOException | UnsupportedOperationException e) {
                        log.warn("Failed to set delete permissions for {}: {}", path, e.getMessage());
                    }
                });
            }
        }
        FileUtils.deleteDirectory(dmfTar.toFile());
    }

    private void runRemote(String script, String description) {
        commandRunner.runWithRetry(config.sshCommand(script), placeholders, description, null);
    }

    @Override
    public boolean fileExists(String filePath) {
        moratoriumManager.failIfUnderMoratorium();
        try {
            return remoteArchive.fileExists(filePath);
        }
        catch (Exception e) {
            checkMoratorium(e);
            moratoriumManager.failIfUnderMoratorium();
            throw e;
        }
    }

    @Override
    public Iterator<Item> listAllItems() throws IOException {
        moratoriumManager.failIfUnderMoratorium();
        try {
            var it = remoteArchive.listAllItems();
            return new Iterator<>() {

                @Override
                public boolean hasNext() {
                    moratoriumManager.failIfUnderMoratorium();
                    try {
                        return it.hasNext();
                    }
                    catch (Exception e) {
                        checkMoratorium(e);
                        moratoriumManager.failIfUnderMoratorium();
                        throw e;
                    }
                }

                @Override
                public Item next() {
                    moratoriumManager.failIfUnderMoratorium();
                    try {
                        return it.next();
                    }
                    catch (Exception e) {
                        checkMoratorium(e);
                        moratoriumManager.failIfUnderMoratorium();
                        throw e;
                    }
                }
            };
        }
        catch (Exception e) {
            checkMoratorium(e);
            moratoriumManager.failIfUnderMoratorium();
            throw e;
        }
    }

    private void checkMoratorium(Throwable t) {
        for (var current = t; current != null; current = current.getCause()) {
            if (moratoriumManager.checkOutput(current.getMessage())) {
                break;
            }
        }
    }
}
