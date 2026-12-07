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

import io.grpc.Status;
import io.grpc.Context;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.StreamObserver;
import io.grpc.stub.ServerCallStreamObserver;
import lombok.AccessLevel;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import lombok.val;
import org.alfresco.repo.rendition2.SynchronousTransformClient;
import org.alfresco.service.ServiceRegistry;
import org.alfresco.service.cmr.repository.ContentService;
import org.saidone.restless.api.*;

import java.io.IOException;
import java.nio.file.DirectoryIteratorException;

/**
 * Exposes document content access and streaming transfers through gRPC.
 *
 * <p>{@link #getReader} returns a byte slice or extracted UTF-8 text, and {@link #getWriter} replaces document
 * content. Unlike local Alfresco readers and writers, these RPCs exchange bytes rather than live Java handles.
 * The streaming extensions download stored bytes and upload new documents larger than a unary message can hold.
 *
 * <p>Downloads resolve the reader in a read-only transaction, then stream outside that transaction to avoid
 * duplicate output on transaction retries. Uploads stage bytes in bounded memory or a temporary file and create the document in a
 * retryable read-write transaction only after the client completes. Repository work always runs as the
 * authenticated caller. Downloads respect transport readiness and use a dedicated bounded executor. The
 * owner must call {@link #close()} when disposing a directly constructed adapter.
 *
 * @see ContentService
 */
@Slf4j
public final class GrpcContentService extends ContentServiceGrpc.ContentServiceImplBase implements AutoCloseable {

    private final ContentDownloads downloads;
    private final UploadStaging uploads;

    /**
     * Shared caller-context, transaction, reference-resolution and error-mapping helper.
     */
    private final GrpcServiceSupport support;

    /**
     * Converter from repository state to transport-safe node snapshots.
     */
    private final NodeMapper mapper;

    /**
     * Validated repository mutation helper used inside write transactions.
     */
    private final NodeWriter writer;

    /**
     * Stored-content reader and text-extraction helper.
     */
    private final ContentFetcher contents;

    /**
     * Creates the content adapter; non-plain-text extraction is unavailable without a transform client.
     *
     * @param services Alfresco service registry; repository work uses its secured services
     */
    public GrpcContentService(ServiceRegistry services) {
        this(services, null);
    }

    /**
     * Creates the adapter and its repository helpers without starting repository work.
     *
     * @param services Alfresco service registry; repository work uses its secured services
     * @param transforms synchronous text-transform client, or null to disable non-plain-text extraction
     */
    public GrpcContentService(ServiceRegistry services, SynchronousTransformClient transforms) {
        this(services, transforms, 8);
    }

    GrpcContentService(ServiceRegistry services, SynchronousTransformClient transforms, int downloadConcurrency) {
        this(services, transforms, downloadConcurrency, new UploadStaging());
    }

    GrpcContentService(ServiceRegistry services, SynchronousTransformClient transforms, int downloadConcurrency, UploadStaging uploads) {
        this.uploads = uploads;
        this.downloads = new ContentDownloads(downloadConcurrency);
        this.support = new GrpcServiceSupport(services);
        this.mapper = new NodeMapper(services);
        this.writer = new NodeWriter(services);
        this.contents = new ContentFetcher(services, transforms);
    }

    /**
     * Maximum total upload payload: 2 GiB, excluding header metadata and message framing.
     */
    static final long MAX_UPLOAD_BYTES = 2L * 1024 * 1024 * 1024;

    /**
     * Maximum download data chunk size: 1 MiB, excluding Protobuf framing.
     */
    static final int DOWNLOAD_CHUNK_SIZE = 1024 * 1024;

    /**
     * Returns a bounded slice of stored bytes or extracted UTF-8 text. Offsets are byte offsets in the selected
     * representation. A zero limit selects 2 MiB; explicit limits must be 1..2 MiB. Text slices avoid ending
     * inside a UTF-8 character. Text offsets inside a character and limits too small for the first character
     * yield {@code INVALID_ARGUMENT}; callers must use a character boundary and a sufficient byte limit.
     *
     * <p>A missing transform facility or unsupported input format yields {@code FAILED_PRECONDITION}; transform
     * content failures yield {@code UNAVAILABLE}. This RPC materializes bytes rather than returning an Alfresco
     * reader handle.
     *
     * @param request document reference, text-extraction flag, byte offset and slice limit
     * @param observer receives one content slice with total size and continuation flag, or a gRPC error
     */
    @Override public void getReader(GetContentRequest request, StreamObserver<GetContentResponse> observer) {
        support.execute(observer, () -> contents.read(support.ref(request.getNodeRef()), request.getText(), request.getOffset(), request.getMaxBytes()));
    }

    /**
     * Replaces the stored bytes of an existing document and returns its updated metadata. Content must be
     * supplied; empty bytes are allowed. A blank MIME type is guessed from the node name and a blank encoding
     * defaults to UTF-8.
     *
     * <p>This remote adaptation performs the write immediately rather than returning an Alfresco writer handle.
     * The request must fit the configured inbound message size.
     *
     * @param request document reference and required content bytes with optional MIME type and encoding
     * @param observer receives one updated document snapshot, or a gRPC error
     */
    @Override public void getWriter(UpdateContentRequest request, StreamObserver<Node> observer) {
        support.write(observer, () -> {
            val fields = NodeFields.writeResponse(request.hasFields() ? request.getFields() : null);
            val ref = writer.updateContent(support.ref(request.getNodeRef()), request.hasContent() ? request.getContent() : null);
            return mapper.map(ref, fields);
        });
    }

    /**
     * Streams stored document bytes without text extraction. The response starts with content metadata,
     * followed by data messages of at most 1 MiB. A document without stored content emits only metadata.
     *
     * <p>The reader is resolved transactionally as the caller; bytes are emitted afterwards so transaction
     * retries cannot duplicate output. I/O failures yield {@code INTERNAL}; client cancellation stops the
     * transfer. Excess concurrent transfers yield RESOURCE_EXHAUSTED; paused transfers retain their slot.
     *
     * @param request document or frozen-version node reference to download
     * @param observer receives metadata followed by ordered byte chunks, then completion, or a gRPC error
     */
    @Override public void downloadContent(DownloadContentRequest request, StreamObserver<DownloadContentResponse> observer) {
        val user = TicketInterceptor.USER.get();
        if (user == null) {
            observer.onError(Status.UNAUTHENTICATED.asRuntimeException());
            return;
        }
        ContentFetcher.ContentStream content;
        try {
            // Only the lookup is transactional: the bytes are streamed after it, so a retry cannot duplicate output.
            content = support.transact(user, true, () -> contents.open(support.ref(request.getNodeRef()), request.getIncludeModified()));
        } catch (StatusRuntimeException e) {
            observer.onError(e);
            return;
        }
        downloads.start(content, request.hasRange() ? request.getRange() : null, observer);
    }

    /** Cancels active transfers and releases download workers and upload staging resources. */
    @Override public void close() {
        downloads.close();
        uploads.close();
    }

    /**
     * Creates a new document from a client stream consisting of one header followed by data chunks.
     *
     * <p>Bytes are staged before repository creation; no node is created until the client completes. The
     * maximum total payload is {@link #MAX_UPLOAD_BYTES}. Protocol violations and excess size yield {@code
     * INVALID_ARGUMENT}; missing caller identity yields {@code UNAUTHENTICATED}. Exhausted concurrency or
     * temporary-storage budgets yield {@code RESOURCE_EXHAUSTED}. Memory pressure falls back to disk.
     *
     * @param observer receives one created document after commit, or a gRPC error
     * @return a request observer that consumes the header and content chunks
     */
    @Override public StreamObserver<UploadContentRequest> uploadContent(StreamObserver<Node> observer) {
        return upload(observer, MAX_UPLOAD_BYTES);
    }

    /**
     * Replaces the content of an existing document with a client-streaming upload.
     * The first message identifies the document in {@code header.parent_ref}. Data frames follow the header.
     * The staged bytes can be reopened if Alfresco retries the write transaction.
     *
     * @param observer receives the projected document after commit or a terminal error
     * @return the request observer that accepts the header and payload frames
     */
    @Override public StreamObserver<UploadContentRequest> replaceContent(StreamObserver<Node> observer) {
        return upload(observer, MAX_UPLOAD_BYTES, true);
    }

    /**
     * Creates an upload receiver with an explicit byte limit, allowing boundary cases to be tested without
     * large files.
     *
     * @param observer response observer for the created node or terminal error
     * @param maxBytes maximum total bytes accepted after the header
     * @return the upload receiver, or an inert observer after reporting missing authentication
     */
    StreamObserver<UploadContentRequest> upload(StreamObserver<Node> observer, long maxBytes) {
        return upload(observer, maxBytes, false);
    }

    private StreamObserver<UploadContentRequest> upload(StreamObserver<Node> observer, long maxBytes, boolean replace) {
        val user = TicketInterceptor.USER.get();
        if (user == null) {
            observer.onError(Status.UNAUTHENTICATED.asRuntimeException());
            return new StreamObserver<>() {

                @Override public void onNext(UploadContentRequest value) {
                }

                @Override public void onError(Throwable t) {
                }

                @Override public void onCompleted() {
                }
            };
        }
        val upload = new Upload(observer, user, maxBytes, replace);
        if (observer instanceof ServerCallStreamObserver<?>) {
            val server = (ServerCallStreamObserver<Node>) observer;
            server.setOnCancelHandler(upload::cancel);
        }
        return upload;
    }

    /**
     * Receives one document upload, staging bytes before the transactional repository write.
     *
     * <p>The first message must be a header and every later message must contain data. A terminal state
     * prevents further processing after completion, cancellation or failure. Every terminal path attempts to
     * release memory, close and delete any spool; cleanup errors do not replace the original RPC outcome.
     */
    @RequiredArgsConstructor(access = AccessLevel.PRIVATE)
    private final class Upload implements StreamObserver<UploadContentRequest> {

        /**
         * Observer receiving the created node or a terminal gRPC error.
         */
        private final StreamObserver<Node> observer;

        /**
         * Authenticated username captured when the upload starts.
         */
        private final String user;

        /**
         * Maximum cumulative size of accepted data chunks.
         */
        private final long maxBytes;
        private final boolean replace;

        /**
         * First accepted header, or null until the initial message arrives.
         */
        private CreateDocumentHeader header;

        /**
         * Repeatable staging source, or null before admission and after cleanup.
         */
        private UploadStaging.Stage stage;

        /**
         * Number of content bytes accepted after the header.
         */
        private long size;

        /**
         * Whether a terminal success, failure or cancellation has already been processed.
         */
        private boolean done;

        /**
         * Accepts a header or appends a data chunk to the spool file. Invalid order, empty messages or an
         * exceeded byte limit terminate the upload and clean up temporary resources.
         *
         * @param request next upload message; the first must contain a header
         */
        @Override public synchronized void onNext(UploadContentRequest request) {
            if (done)
                return;
            try {
                if (header == null) {
                    if (request.getPartCase() != UploadContentRequest.PartCase.HEADER) {
                        fail(Status.INVALID_ARGUMENT.withDescription("The first message must be the header"));
                        return;
                    }
                    header = request.getHeader();
                    stage = uploads.create();
                } else if (request.getPartCase() == UploadContentRequest.PartCase.HEADER) {
                    fail(Status.INVALID_ARGUMENT.withDescription("The header must be the first message only"));
                } else if (request.getPartCase() != UploadContentRequest.PartCase.DATA) {
                    fail(Status.INVALID_ARGUMENT.withDescription("Empty message: send data chunks after the header"));
                } else {
                    if (request.getData().size() > maxBytes - size) {
                        fail(Status.INVALID_ARGUMENT.withDescription(String.format("Content exceeds %d bytes", maxBytes)));
                        return;
                    }
                    size += request.getData().size();
                    stage.write(request.getData());
                }
            } catch (StatusRuntimeException e) {
                fail(e.getStatus());
            } catch (IOException | DirectoryIteratorException | SecurityException e) {
                log.error("Cannot spool the uploaded content", e);
                fail(Status.INTERNAL.withDescription("Upload failed"));
            }
        }

        /**
         * Seals the source and creates the document in a retryable write transaction. A fresh stream is opened
         * on every attempt. The response is emitted after the transaction completes; staging is cleaned up
         * even if creation fails.
         */
        @Override public synchronized void onCompleted() {
            if (done)
                return;
            if (header == null) {
                fail(Status.INVALID_ARGUMENT.withDescription("The header is required"));
                return;
            }
            done = true;
            val source = stage;
            val context = Context.current();
            Status failure = null;
            Node node = null;
            try {
                source.seal();
                node = support.transact(user, false, () -> {
                    if (context.isCancelled())
                        throw Status.CANCELLED.asRuntimeException();
                    val fields = NodeFields.writeResponse(header.hasFields() ? header.getFields() : null);
                    if (replace) {
                        val ref = writer.updateContent(support.ref(header.getParentRef()), header.getMimetype(), header.getEncoding(), source);
                        if (context.isCancelled())
                            throw Status.CANCELLED.asRuntimeException();
                        return mapper.map(ref, fields);
                    }
                    val result = mapper.map(writer.createDocument(support.ref(header.getParentRef()), header.getName(), header.getType(), header.getPropertiesMap(), header.getAspectsList(), header.getMimetype(), header.getEncoding(), source), fields);
                    if (context.isCancelled())
                        throw Status.CANCELLED.asRuntimeException();
                    return result;
                });
            } catch (IOException e) {
                log.error("Cannot close the upload spool", e);
                failure = Status.INTERNAL.withDescription("Upload failed");
            } catch (StatusRuntimeException e) {
                failure = e.getStatus();
            } finally {
                cleanup();
            }
            if (failure != null)
                observer.onError(failure.asRuntimeException());
            else {
                observer.onNext(node);
                observer.onCompleted();
            }
        }

        /**
         * Handles client cancellation or a broken input stream by entering the terminal state and deleting the
         * spool. No response is sent to a client that has already ended the call.
         *
         * @param t client-side or transport failure
         */
        @Override public synchronized void onError(Throwable t) {
            // Cancelled or broken by the client: nothing to report back.
            if (done)
                return;
            done = true;
            log.debug("Upload ended by the client", t);
            cleanup();
        }

        /**
         * Terminates the upload, releases its temporary resources and reports one gRPC error.
         *
         * @param status terminal failure status to send to the response observer
         */
        private void fail(Status status) {
            done = true;
            cleanup();
            observer.onError(status.asRuntimeException());
        }

        /**
         * Releases memory, temporary storage and admission capacity. Repeated calls are safe.
         */
        private void cleanup() {
            if (stage != null)
                stage.close();
            stage = null;
        }

        /** Cancellation before client half-close also releases staging capacity. */
        private synchronized void cancel() {
            if (done)
                return;
            done = true;
            cleanup();
        }
    }
}
