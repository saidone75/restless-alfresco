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

package org.saidone.restless.client;

import com.google.protobuf.ByteString;
import com.google.protobuf.FieldMask;
import io.grpc.*;
import io.grpc.stub.ClientCallStreamObserver;
import io.grpc.stub.ClientResponseObserver;
import io.grpc.stub.ClientCalls;
import lombok.val;
import lombok.AllArgsConstructor;
import org.saidone.restless.api.*;
import org.saidone.restless.api.ContentServiceGrpc.ContentServiceBlockingStub;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.io.UncheckedIOException;
import java.time.Duration;
import java.util.Iterator;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Client of the platform's content service: byte slices, writes, downloads and streaming document creation.
 *
 * <p>Each call sends the shared provider's Alfresco ticket and a per-call deadline. Unary calls retry once
 * after UNAUTHENTICATED if the provider supplies a different ticket. The caller owns the channel and should
 * share one TicketProvider across service clients.
 *
 * <p>Downloads retry only before any payload bytes have been written. Uploads are never replayed because the
 * supplied input stream may not be rewindable.
 */
public class ContentServiceClient {

    private final ContentServiceBlockingStub stub;
    private final ClientCallSupport support;

    /**
     * Creates this service client with shared authentication and a per-call deadline.
     *
     * <p>The caller retains ownership of the channel; closing an application should close its shared channel
     * once.
     *
     * @param channel shared gRPC channel; ownership remains with the caller
     * @param tickets shared ticket provider, normally one AuthenticationServiceClient
     * @param deadline per-call deadline applied to every RPC attempt
     */
    public ContentServiceClient(Channel channel, TicketProvider tickets, Duration deadline) {
        this(ContentServiceGrpc.newBlockingStub(channel), tickets, deadline);
    }

    /**
     * Creates this service client with shared authentication and a per-call deadline.
     *
     * <p>The caller retains ownership of the channel; closing an application should close its shared channel
     * once.
     *
     * @param stub preconfigured stub for this repository service
     * @param tickets shared ticket provider, normally one AuthenticationServiceClient
     * @param deadline per-call deadline applied to every RPC attempt
     */
    public ContentServiceClient(ContentServiceBlockingStub stub, TicketProvider tickets, Duration deadline) {
        this.stub = stub;
        this.support = new ClientCallSupport(tickets, deadline);
    }

    /**
     * Chunk size of UploadContent messages.
     */
    private static final int UPLOAD_CHUNK_SIZE = 1024 * 1024;

    /**
     * Reads a bounded slice of stored content or extracted UTF-8 text, including continuation metadata.
     *
     * @param nodeRef node reference, bare workspace ID or supported repository alias
     * @param text true for extracted UTF-8 text, false for the original stored bytes
     * @param offset non-negative byte offset in the selected stored/text representation
     * @param maxBytes maximum slice bytes; zero selects the server limit
     * @return the content slice, total representation size and continuation flag
     */
    public GetContentResponse getReader(String nodeRef, boolean text, long offset, int maxBytes) {
        return support.call(stub, s -> s.getReader(GetContentRequest.newBuilder().setNodeRef(nodeRef).setText(text).setOffset(offset).setMaxBytes(maxBytes).build()));
    }

    /**
     * Replaces an existing document's content immediately rather than returning a local writer handle.
     *
     * @param nodeRef node reference, bare workspace ID or supported repository alias
     * @param content replacement bytes and metadata; required
     * @return the resulting node snapshot
     */
    public Node getWriter(String nodeRef, Content content) {
        return support.call(stub, s -> s.getWriter(UpdateContentRequest.newBuilder().setNodeRef(nodeRef).setContent(content).build()));
    }

    /** Replaces content and returns the selected response fields. */
    public Node getWriter(String nodeRef, Content content, FieldMask fields) {
        return support.call(stub, s -> s.getWriter(UpdateContentRequest.newBuilder().setNodeRef(nodeRef)
                .setContent(content).setFields(fields).build()));
    }

    /**
     * Streams the stored bytes of a document into {@code out}, which is not closed. The deadline covers the
     * whole download. On UNAUTHENTICATED the ticket is renewed and the download retried once, but only while
     * nothing has been written to {@code out} yet; otherwise the {@link StatusRuntimeException} is rethrown.
     *
     * @param nodeRef node reference, bare workspace ID or supported repository alias
     * @param out destination stream, which remains open and owned by the caller
     * @return the stored content metadata; missing content has zero size
     */
    public ContentInfo downloadContent(String nodeRef, OutputStream out) {
        val context = Context.current().withCancellation();
        val previous = context.attach();
        try {
            return downloadContentAttempt(nodeRef, out);
        } finally {
            context.detach(previous);
            context.cancel(null);
        }
    }

    /**
     * Opens a pull-based download. The caller must close the stream, even after a partial read.
     *
     * @param nodeRef node reference, bare workspace ID or supported repository alias
     * @return metadata and the caller-owned input stream
     */
    public Download openDownload(String nodeRef) {
        return openDownload(nodeRef, null);
    }

    /**
     * Opens a pull-based download and optionally requests a server-side byte range.
     *
     * @param nodeRef node reference, bare workspace ID or supported repository alias
     * @param range requested range, or null for a full download
     * @return metadata and the caller-owned input stream
     */
    public Download openDownload(String nodeRef, DownloadRange range) {
        val builder = DownloadContentRequest.newBuilder().setNodeRef(nodeRef).setIncludeModified(true);
        if (range != null)
            builder.setRange(range);
        val request = builder.build();
        val ticket = support.ticket();
        try {
            return openDownload(request, ticket);
        } catch (StatusRuntimeException e) {
            if (e.getStatus().getCode() != Status.Code.UNAUTHENTICATED)
                throw e;
            support.invalidate(ticket);
            val renewed = support.ticket();
            if (renewed.equals(ticket))
                throw e;
            return openDownload(request, renewed);
        }
    }

    private Download openDownload(DownloadContentRequest request, String ticket) {
        val context = Context.current().withCancellation();
        val previous = context.attach();
        try {
            val parts = support.authenticated(stub, ticket).downloadContent(request);
            if (!parts.hasNext())
                throw Status.DATA_LOSS.withDescription("Missing download metadata").asRuntimeException();
            val header = parts.next();
            if (!header.hasInfo())
                throw Status.DATA_LOSS.withDescription("Expected download metadata").asRuntimeException();
            return new Download(header.getInfo(), new DownloadInputStream(parts, context, InputStream.nullInputStream(), false, false));
        } catch (RuntimeException e) {
            context.cancel(e);
            throw e;
        } finally {
            context.detach(previous);
        }
    }

    /** Metadata and a single-use content stream owned by the caller. */
    public record Download(ContentInfo info, InputStream stream) {
    }

    @AllArgsConstructor
    private static final class DownloadInputStream extends InputStream {

        private final Iterator<DownloadContentResponse> parts;
        private final Context.CancellableContext context;
        private InputStream chunk;
        private boolean closed, eof;

        @Override public int read() throws IOException {
            return ensureChunk() ? chunk.read() : -1;
        }

        @Override public int read(byte[] bytes, int offset, int length) throws IOException {
            Objects.checkFromIndexSize(offset, length, bytes.length);
            if (length == 0)
                return 0;
            return ensureChunk() ? chunk.read(bytes, offset, length) : -1;
        }

        private boolean ensureChunk() throws IOException {
            if (closed)
                throw new IOException("Download is closed");
            try {
                while (!eof && chunk.available() == 0) {
                    if (!parts.hasNext()) {
                        eof = true;
                        context.cancel(null);
                        break;
                    }
                    val part = parts.next();
                    if (!part.hasData())
                        throw new IOException("Unexpected download metadata");
                    chunk = part.getData().newInput();
                }
                return !eof;
            } catch (StatusRuntimeException e) {
                close();
                throw new IOException(String.format("Download failed: %s", e.getStatus().getCode()), e);
            } catch (IOException e) {
                close();
                throw e;
            }
        }

        @Override public void close() {
            closed = true;
            chunk = InputStream.nullInputStream();
            context.cancel(null);
        }
    }

    /** Keeps the existing renewal-before-payload policy within the operation's cancellation scope. */
    private ContentInfo downloadContentAttempt(String nodeRef, OutputStream out) {
        val request = DownloadContentRequest.newBuilder().setNodeRef(nodeRef).build();
        val written = new AtomicLong();
        val ticket = support.ticket();
        try {
            return download(support.authenticated(stub, ticket), request, out, written);
        } catch (StatusRuntimeException e) {
            if (e.getStatus().getCode() != Status.Code.UNAUTHENTICATED || written.get() > 0)
                throw e;
            support.invalidate(ticket);
            val renewed = support.ticket();
            if (renewed.equals(ticket))
                throw e;
            return download(support.authenticated(stub, renewed), request, out, written);
        }
    }

    private ContentInfo download(ContentServiceBlockingStub s, DownloadContentRequest request, OutputStream out, AtomicLong written) {
        ContentInfo info = null;
        val parts = s.downloadContent(request);
        while (parts.hasNext()) {
            val part = parts.next();
            switch(part.getPartCase()) {
                case INFO ->
                    info = part.getInfo();
                case DATA ->
                    {
                        val data = part.getData();
                        written.addAndGet(data.size());
                        try {
                            data.writeTo(out);
                        } catch (IOException e) {
                            throw new UncheckedIOException("Cannot write the downloaded content", e);
                        }
                    }
                default ->
                    {
                    }
            }
        }
        if (info == null)
            throw new IllegalStateException("The server sent no content info");
        return info;
    }

    /**
     * Creates a document: the header first, then the bytes of {@code data} in chunks of at most 1 MB. Returns
     * the created node. The stream is read but not closed. <p> The deadline covers the whole upload, so it must
     * be generous for large files. An UNAUTHENTICATED answer drops the ticket (the next call logs in again) and
     * rethrows the {@link StatusRuntimeException}: this method is never retried, because the input stream
     * cannot be rewound. Open the stream again and call it again.
     *
     * @param header parent, name, type, properties, aspects and content metadata of the new document
     * @param data source stream; it is read once and remains owned by the caller
     * @return the resulting node snapshot
     */
    public Node uploadContent(CreateDocumentHeader header, InputStream data) {
        return upload(ContentServiceGrpc.getUploadContentMethod(), header, data);
    }

    /**
     * Replaces stored content through bounded streaming. The caller owns the source stream.
     *
     * @param nodeRef target document reference
     * @param mimetype MIME type, or empty for inference from the document name
     * @param encoding character encoding, or empty for the repository default
     * @param data source read once for this call
     * @return the resulting document snapshot
     */
    public Node replaceContent(String nodeRef, String mimetype, String encoding, InputStream data) {
        return replaceContent(nodeRef, mimetype, encoding, data, null);
    }

    /** Replaces content and returns the selected response fields. */
    public Node replaceContent(String nodeRef, String mimetype, String encoding, InputStream data, FieldMask fields) {
        val header = CreateDocumentHeader.newBuilder().setParentRef(nodeRef).setMimetype(mimetype).setEncoding(encoding);
        if (fields != null)
            header.setFields(fields);
        return upload(ContentServiceGrpc.getReplaceContentMethod(), header.build(), data);
    }

    private Node upload(MethodDescriptor<UploadContentRequest, Node> method, CreateDocumentHeader header, InputStream data) {
        Objects.requireNonNull(data, "data");
        val ticket = support.ticket();
        val upload = new Upload();
        val authenticated = support.authenticated(stub, ticket);
        val call = authenticated.getChannel().newCall(method, authenticated.getCallOptions());
        try {
            val sender = ClientCalls.asyncClientStreamingCall(call, upload);
            if (!upload.response.isDone())
                sender.onNext(UploadContentRequest.newBuilder().setHeader(header).build());
            val buffer = upload.response.isDone() ? null : new byte[UPLOAD_CHUNK_SIZE];
            while (!upload.response.isDone()) {
                upload.awaitReady();
                if (upload.response.isDone())
                    break;
                val count = data.read(buffer);
                if (upload.response.isDone())
                    break;
                if (count < 0) {
                    sender.onCompleted();
                    break;
                }
                if (count > 0)
                    sender.onNext(UploadContentRequest.newBuilder().setData(ByteString.copyFrom(buffer, 0, count)).build());
            }
            return upload.response.get();
        } catch (IOException e) {
            throw new UncheckedIOException("Cannot read the content to upload", e);
        } catch (ExecutionException e) {
            if (e.getCause() instanceof StatusRuntimeException status) {
                if (status.getStatus().getCode() == Status.Code.UNAUTHENTICATED)
                    support.invalidate(ticket);
                throw status;
            }
            throw new IllegalStateException("Upload failed", e.getCause());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while uploading", e);
        } finally {
            if (!upload.response.isDone())
                call.cancel("Upload client stopped before receiving a result", null);
        }
    }

    /**
     * Receives the response of an upload and tells when the call accepts more messages (flow control).
     */
    private static final class Upload implements ClientResponseObserver<UploadContentRequest, Node> {

        final CompletableFuture<Node> response = new CompletableFuture<>();

        private final Object ready = new Object();

        private ClientCallStreamObserver<UploadContentRequest> requests;
        private Node result;

        @Override public void beforeStart(ClientCallStreamObserver<UploadContentRequest> requests) {
            this.requests = requests;
            requests.setOnReadyHandler(this::wake);
        }

        @Override public void onNext(Node value) {
            result = value;
        }

        @Override public void onError(Throwable t) {
            response.completeExceptionally(t);
            wake();
        }

        @Override public void onCompleted() {
            if (result == null)
                response.completeExceptionally(Status.DATA_LOSS.withDescription("Missing upload result").asRuntimeException());
            else
                response.complete(result);
            wake();
        }

        /**
         * Waits until the call is ready for another message, or has ended.
         */
        void awaitReady() throws InterruptedException {
            synchronized (ready) {
                while (!response.isDone() && !requests.isReady()) ready.wait();
            }
        }

        private void wake() {
            synchronized (ready) {
                ready.notifyAll();
            }
        }
    }
}
