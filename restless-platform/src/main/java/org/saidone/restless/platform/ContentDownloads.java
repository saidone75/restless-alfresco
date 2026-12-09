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
import io.grpc.Context;
import io.grpc.Status;
import io.grpc.stub.ServerCallStreamObserver;
import io.grpc.stub.StreamObserver;
import lombok.extern.slf4j.Slf4j;
import lombok.val;
import org.saidone.restless.api.DownloadContentResponse;
import org.saidone.restless.api.DownloadRange;
import org.saidone.restless.api.ContentInfo;

import java.io.IOException;
import java.io.EOFException;
import java.nio.channels.Channels;
import java.nio.channels.SeekableByteChannel;
import java.io.InputStream;
import java.util.Set;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.Semaphore;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.saidone.restless.platform.DownloadProfilingBuild.ENABLED;

/** Bounded, readiness-driven downloads. Repository lookup has already finished before a transfer starts. */
@Slf4j
final class ContentDownloads implements AutoCloseable {

    /** Empty or unknown metadata still needs an EOF read; never trust metadata as a transfer limit. */
    private static final int FALLBACK_BUFFER_SIZE = 8192;

    private final Semaphore slots;
    private final ThreadPoolExecutor executor;
    private final Set<Download> active = ConcurrentHashMap.newKeySet();
    private volatile boolean closed;

    /**
     * Creates the bounded executor for the download pump.
     *
     * @param concurrency number of download workers
     */
    ContentDownloads(int concurrency) {
        if (concurrency < 1) throw new IllegalArgumentException("Download concurrency must be positive");
        slots = new Semaphore(concurrency);
        executor = new ThreadPoolExecutor(concurrency, concurrency, 0, TimeUnit.MILLISECONDS,
                new ArrayBlockingQueue<>(concurrency), task -> {
                    val thread = new Thread(task, "alfresco-download");
                    thread.setDaemon(true);
                    return thread;
                });
    }

    /**
     * Starts streaming the entire content.
     *
     * @param content repository reader and metadata
     * @param response receives the header and payload frames
     */
    void start(ContentFetcher.ContentStream content, StreamObserver<DownloadContentResponse> response) {
        start(content, null, response);
    }

    /**
     * Starts streaming content with optional byte-range selection.
     *
     * @param content repository reader and metadata
     * @param range optional requested range
     * @param response receives the header and payload frames, or a mapped error
     */
    void start(ContentFetcher.ContentStream content, DownloadRange range, StreamObserver<DownloadContentResponse> response) {
        if (closed) {
            response.onError(Status.UNAVAILABLE.withDescription("Content service is stopping").asRuntimeException());
            return;
        }
        if (!(response instanceof ServerCallStreamObserver<?>)) {
            response.onError(Status.INTERNAL.withDescription("Download requires a server call observer").asRuntimeException());
            return;
        }
        if (!slots.tryAcquire()) {
            response.onError(Status.RESOURCE_EXHAUSTED.withDescription("Too many active content downloads").asRuntimeException());
            return;
        }
        @SuppressWarnings("unchecked")
        val observer = (ServerCallStreamObserver<DownloadContentResponse>) response;
        val download = new Download(content, observer, range);
        if (ENABLED)
            DownloadProfiling.start(download, content.info.getSize(), range != null);
        active.add(download);
        try {
            observer.setOnCancelHandler(download::cancel);
            observer.setOnReadyHandler(download::schedule);
            if (closed || observer.isCancelled()) download.cancel();
            else download.schedule();
        } catch (RuntimeException e) {
            download.fail(e);
        }
    }

    private static ContentInfo selectRange(ContentInfo info, DownloadRange range) {
        val result = info.toBuilder().setRangeLength(0);
        val size = info.getSize();
        if (size <= 0)
            return result.build();
        long start;
        long end = size - 1;
        switch (range.getOriginCase()) {
            case START:
                start = range.getStart();
                if (range.hasEnd())
                    end = Math.min(end, range.getEnd());
                break;
            case SUFFIX:
                if (range.getSuffix() <= 0 || range.hasEnd())
                    return result.build();
                start = size - Math.min(size, range.getSuffix());
                break;
            default:
                return result.build();
        }
        if (start < 0 || start > end)
            return result.build();
        return result.setRangeOffset(start).setRangeLength(end - start + 1).build();
    }

    /**
     * Stops the worker executor and cancels outstanding downloads.
     */
    @Override public void close() {
        closed = true;
        active.forEach(Download::cancel);
        executor.shutdownNow();
    }

    private final class Download {
        private final ContentFetcher.ContentStream content;
        private final ServerCallStreamObserver<DownloadContentResponse> observer;
        private final Context context = Context.current();
        private final AtomicBoolean finished = new AtomicBoolean();
        private final AtomicBoolean scheduled = new AtomicBoolean();
        private final AtomicReference<InputStream> input = new AtomicReference<>();
        // The pump alone owns these fields. At most one task runs for a transfer at a time.
        private final ContentInfo info;
        private long remaining;
        private boolean headerSent;
        private byte[] buffer;
        private ByteString pending;

        Download(ContentFetcher.ContentStream content, ServerCallStreamObserver<DownloadContentResponse> observer, DownloadRange range) {
            this.content = content;
            this.observer = observer;
            this.info = range == null ? content.info : selectRange(content.info, range);
            this.remaining = info.hasRangeLength() ? info.getRangeLength() : -1;
        }

        /**
         * Queues the transfer pump when no worker is already processing this download.
         */
        void schedule() {
            if (finished.get()) return;
            if (!observer.isReady()) {
                if (ENABLED && !scheduled.get())
                    DownloadProfiling.waitingForReady(this);
                return;
            }
            if (!scheduled.compareAndSet(false, true)) return;
            try {
                if (ENABLED)
                    DownloadProfiling.queued(this);
                executor.execute(context.wrap(this::pump));
            } catch (RejectedExecutionException e) {
                scheduled.set(false);
                fail(e);
            }
        }

        private void pump() {
            try {
                if (ENABLED)
                    DownloadProfiling.running(this);
                while (!finished.get() && observer.isReady()) {
                    if (observer.isCancelled()) {
                        cancel();
                        return;
                    }
                    if (!headerSent) {
                        observer.onNext(DownloadContentResponse.newBuilder().setInfo(info).build());
                        headerSent = true;
                        if (content.reader == null || remaining == 0) {
                            complete();
                            return;
                        }
                        continue;
                    }
                    if (pending == null) {
                        InputStream stream = input.get();
                        if (stream == null) {
                            if (ENABLED)
                                DownloadProfiling.beginWork(this);
                            val offset = info.getRangeOffset();
                            val channel = offset > 0 ? content.reader.getReadableChannel() : null;
                            stream = channel == null ? content.reader.getContentInputStream() : Channels.newInputStream(channel);
                            input.set(stream);
                            // Register the stream before positioning so cancellation can interrupt I/O.
                            if (finished.get()) {
                                closeInput();
                                return;
                            }
                            if (channel instanceof SeekableByteChannel)
                                ((SeekableByteChannel) channel).position(offset);
                            else if (offset > 0)
                                ContentFetcher.skipFully(stream, offset);
                            if (ENABLED)
                                DownloadProfiling.storageRead(this);
                        }
                        if (buffer == null) {
                            val size = remaining >= 0 ? remaining : info.getSize();
                            buffer = new byte[size > 0 ? (int) Math.min(size, GrpcContentService.DOWNLOAD_CHUNK_SIZE) : FALLBACK_BUFFER_SIZE];
                        }
                        if (ENABLED)
                            DownloadProfiling.beginWork(this);
                        val count = remaining < 0 ? stream.read(buffer) : stream.read(buffer, 0, (int) Math.min(buffer.length, remaining));
                        if (ENABLED)
                            DownloadProfiling.storageRead(this);
                        if (finished.get()) return;
                        if (count == -1) {
                            if (remaining > 0)
                                throw new EOFException("Content ended before the requested range");
                            complete();
                            return;
                        }
                        if (count == 0) continue;
                        if (remaining > 0)
                            remaining -= count;
                        if (ENABLED)
                            DownloadProfiling.beginCopy(this);
                        pending = ByteString.copyFrom(buffer, 0, count);
                        if (ENABLED)
                            DownloadProfiling.copied(this, count);
                    }
                    // Readiness may change while disk I/O is in progress. Retain at most one unsent chunk.
                    if (!finished.get() && observer.isReady()) {
                        observer.onNext(DownloadContentResponse.newBuilder().setData(pending).build());
                        pending = null;
                        if (remaining == 0) {
                            complete();
                            return;
                        }
                    }
                }
            } catch (IOException | RuntimeException e) {
                fail(e);
            } finally {
                scheduled.set(false);
                // Covers a readiness notification delivered while this pump was still scheduled.
                if (!finished.get()) {
                    if (observer.isReady()) schedule();
                    else if (ENABLED)
                        DownloadProfiling.waitingForReady(this);
                }
            }
        }

        /**
         * Marks the transfer complete and releases its stream and admission slot.
         */
        void cancel() {
            if (finish()) {
                if (ENABLED)
                    DownloadProfiling.finish(this, "cancelled");
                log.debug("Download cancelled");
            }
        }

        private void complete() {
            if (!finish()) return;
            val cancelled = observer.isCancelled();
            if (ENABLED)
                DownloadProfiling.finish(this, cancelled ? "cancelled" : "completed");
            if (!cancelled) observer.onCompleted();
        }

        /**
         * Terminates the transfer and reports a mapped error when the observer can still receive it.
         *
         * @param failure transfer or executor failure
         */
        void fail(Throwable failure) {
            if (!finish()) return;
            val cancelled = observer.isCancelled();
            if (ENABLED)
                DownloadProfiling.finish(this, cancelled ? "cancelled" : "failed");
            if (cancelled) return;
            log.warn("Content download failed", failure);
            val status = failure instanceof RejectedExecutionException
                    ? Status.UNAVAILABLE.withDescription("Content download executor unavailable")
                    : Status.INTERNAL.withDescription("Content download failed");
            observer.onError(status.asRuntimeException());
        }

        private boolean finish() {
            if (!finished.compareAndSet(false, true)) return false;
            closeInput();
            active.remove(this);
            slots.release();
            return true;
        }

        private void closeInput() {
            val stream = input.getAndSet(null);
            if (stream == null) return;
            try {
                stream.close();
            } catch (IOException e) {
                log.debug("Cannot close content download stream", e);
            }
        }
    }
}
