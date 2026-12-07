/*
 * restless-alfresco - Alfresco repository services over gRPC
 * Copyright (C) 2026 Saidone
 * SPDX-License-Identifier: GPL-3.0-only
 *
 * This program is free software: you can redistribute it and/or modify
 * it under the terms of the GNU General Public License, version 3,
 * as published by the Free Software Foundation.
 *
 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the
 * GNU General Public License for more details.
 *
 * You should have received a copy of the GNU General Public License
 * along with this program. If not, see <https://www.gnu.org/licenses/>.
 */

package org.saidone.restless.platform;

import com.google.protobuf.ByteString;
import io.grpc.Status;
import lombok.extern.slf4j.Slf4j;
import lombok.val;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;

/** Owns bounded, repeatable upload sources. Quotas cover staging only, not the repository content store. */
@Slf4j
final class UploadStaging implements AutoCloseable {

    private final long threshold, memoryLimit, temporaryLimit;
    private final int concurrency;
    private final Path directory;
    private final Set<Stage> active = new HashSet<>();
    private final Map<Path, Long> residual = new LinkedHashMap<>();
    private long memoryBytes, temporaryBytes, residualBytes;
    private UploadSpool spool;
    private boolean closed;

    /**
     * Uses the default staging threshold and shared memory, disk and admission limits.
     */
    UploadStaging() {
        this(1048576, 16777216, 8589934592L, 8, "");
    }

    /**
     * Configures shared budgets for in-flight uploads.
     *
     * @param threshold per-upload payload bytes retained before spilling
     * @param memoryLimit aggregate retained payload bytes
     * @param temporaryLimit aggregate bytes reserved for temporary files
     * @param concurrency maximum active uploads
     * @param directory staging directory, or blank for the JVM temporary directory
     */
    UploadStaging(long threshold, long memoryLimit, long temporaryLimit, int concurrency, String directory) {
        if (threshold < 0 || memoryLimit < 0 || temporaryLimit < 1 || concurrency < 1)
            throw new IllegalArgumentException("Upload limits must be non-negative, with positive temporary capacity and concurrency");
        this.threshold = threshold;
        this.memoryLimit = memoryLimit;
        this.temporaryLimit = temporaryLimit;
        this.concurrency = concurrency;
        this.directory = Path.of(directory.isBlank() ? System.getProperty("java.io.tmpdir") : directory);
    }

    /**
     * Reserves an active upload slot.
     *
     * @return a writable stage owned by the caller
     * @throws io.grpc.StatusRuntimeException if staging is closed or all slots are occupied
     */
    synchronized Stage create() {
        if (closed)
            throw Status.UNAVAILABLE.withDescription("Upload service is stopping").asRuntimeException();
        retryResidual();
        if (active.size() + residual.size() >= concurrency)
            throw Status.RESOURCE_EXHAUSTED.withDescription("Too many active uploads").asRuntimeException();
        val stage = new Stage();
        active.add(stage);
        return stage;
    }

    private synchronized boolean reserveMemory(int bytes) {
        if (bytes > memoryLimit - memoryBytes)
            return false;
        memoryBytes += bytes;
        return true;
    }

    private synchronized void reserveTemporary(long bytes) {
        retryResidual();
        if (bytes > temporaryLimit - temporaryBytes)
            throw Status.RESOURCE_EXHAUSTED.withDescription("Upload temporary storage limit exceeded").asRuntimeException();
        temporaryBytes += bytes;
    }

    private synchronized void releaseMemory(long bytes) {
        memoryBytes -= bytes;
    }

    /**
     * Stops admitting new uploads and disposes the stages still owned by this manager.
     */
    @Override public void close() {
        List<Stage> stages;
        synchronized (this) {
            closed = true;
            stages = new ArrayList<>(active);
        }
        stages.forEach(Stage::close);
        synchronized (this) {
            retryResidual();
            if (spool != null) {
                spool.close();
                spool = null;
            }
        }
    }

    private synchronized Path createSpool() throws IOException {
        if (closed)
            throw new IOException("Upload service is stopping");
        if (spool == null)
            spool = UploadSpool.open(directory);
        return spool.createFile();
    }

    /** Returns the files and reserved bytes awaiting deletion in this instance. */
    synchronized long residualFiles() {
        return residual.size();
    }

    synchronized long residualBytes() {
        return residualBytes;
    }

    private void retryResidual() {
        if (residual.isEmpty())
            return;
        val entries = residual.entrySet().iterator();
        while (entries.hasNext()) {
            val entry = entries.next();
            if (delete(entry.getKey())) {
                temporaryBytes -= entry.getValue();
                residualBytes -= entry.getValue();
                entries.remove();
            }
        }
    }

    private static boolean delete(Path file) {
        try {
            Files.deleteIfExists(file);
            return true;
        } catch (IOException | SecurityException e) {
            log.debug("Cannot delete upload staging file {}", file, e);
            return false;
        }
    }

    /** Holds either immutable Protobuf chunks or a private spool, retained through all transaction attempts. */
    final class Stage implements NodeWriter.InputSource, AutoCloseable {

        private final List<ByteString> chunks = new ArrayList<>();
        private ByteString content;
        private Path file;
        private OutputStream output;
        private long size, reservedMemory, reservedTemporary;
        private boolean sealed, disposed;

        /**
         * Appends a chunk, switching to disk when the in-memory thresholds are reached.
         *
         * @param data immutable payload chunk
         * @throws IOException if the stage is no longer writable or spooling fails
         */
        synchronized void write(ByteString data) throws IOException {
            if (disposed || sealed)
                throw new IOException("Upload staging is not writable");
            if (data.isEmpty())
                return;
            val length = data.size();
            if (file == null && chunks.size() < 1024 && length <= threshold - size && reserveMemory(length)) {
                reservedMemory += length;
                chunks.add(data);
                size += length;
                return;
            }
            // Reserve the entire spilled prefix plus this chunk before touching the filesystem.
            val additional = file == null ? size + length : length;
            reserveTemporary(additional);
            reservedTemporary += additional;
            if (file == null) {
                file = createSpool();
                output = Files.newOutputStream(file);
                for (val chunk : chunks) chunk.writeTo(output);
                chunks.clear();
                releaseMemory(reservedMemory);
                reservedMemory = 0;
            }
            data.writeTo(output);
            size += length;
        }

        /** Closes disk output or forms a repeatably readable immutable snapshot. */
        synchronized void seal() throws IOException {
            if (disposed)
                throw new IOException("Upload staging is closed");
            if (sealed)
                return;
            if (output != null) {
                output.close();
                output = null;
            } else {
                content = ByteString.copyFrom(chunks);
                chunks.clear();
            }
            sealed = true;
        }

        /**
         * Opens a fresh input stream from the sealed stage for one repository transaction attempt.
         *
         * @return a stream the caller must close
         * @throws IOException if the stage is unavailable or the input cannot be opened
         */
        @Override public synchronized InputStream open() throws IOException {
            if (!sealed || disposed)
                throw new IOException("Upload staging must be sealed and open");
            return file == null ? content.newInput() : Files.newInputStream(file);
        }

        /**
         * Releases the stage and its reserved resources. Repeated calls leave it disposed.
         */
        @Override public synchronized void close() {
            if (disposed)
                return;
            disposed = true;
            if (output != null) {
                try {
                    output.close();
                } catch (IOException e) {
                    log.warn("Cannot close upload staging output", e);
                }
                output = null;
            }
            val deleted = file == null || delete(file);
            chunks.clear();
            content = null;
            synchronized (UploadStaging.this) {
                memoryBytes -= reservedMemory;
                if (deleted) {
                    temporaryBytes -= reservedTemporary;
                } else {
                    residual.put(file, reservedTemporary);
                    residualBytes += reservedTemporary;
                    log.warn("Upload spool cleanup pending: files={}, reservedBytes={}", residual.size(), residualBytes);
                }
                active.remove(this);
            }
        }
    }
}
