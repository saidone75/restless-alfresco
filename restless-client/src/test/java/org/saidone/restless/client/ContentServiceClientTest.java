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
import io.grpc.CallOptions;
import io.grpc.Channel;
import io.grpc.ClientCall;
import io.grpc.ManagedChannel;
import io.grpc.Metadata;
import io.grpc.MethodDescriptor;
import io.grpc.Server;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import io.grpc.stub.StreamObserver;
import lombok.val;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.saidone.restless.api.ContentInfo;
import org.saidone.restless.api.ContentServiceGrpc;
import org.saidone.restless.api.CreateDocumentHeader;
import org.saidone.restless.api.DownloadContentRequest;
import org.saidone.restless.api.DownloadContentResponse;
import org.saidone.restless.api.Node;
import org.saidone.restless.api.UploadContentRequest;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.InputStream;
import org.junit.jupiter.api.Timeout;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ContentServiceClientTest {

    private final AtomicInteger downloads = new AtomicInteger();
    private final AtomicInteger invalidations = new AtomicInteger();
    private final List<UploadContentRequest> uploaded = new ArrayList<>();
    private boolean failBeforePayload;
    private boolean failAfterPayload;
    private boolean rejectUploadHeader;
    private final AtomicInteger uploadCancellations = new AtomicInteger();
    private Server server;
    private ManagedChannel channel;

    @BeforeEach
    void setUp() throws Exception {
        val name = InProcessServerBuilder.generateName();
        val service = new ContentServiceGrpc.ContentServiceImplBase() {
            @Override public void downloadContent(DownloadContentRequest request, StreamObserver<DownloadContentResponse> observer) {
                val attempt = downloads.incrementAndGet();
                observer.onNext(DownloadContentResponse.newBuilder().setInfo(ContentInfo.newBuilder().setSize(4)).build());
                if (failBeforePayload && attempt == 1) {
                    observer.onError(Status.UNAUTHENTICATED.asRuntimeException());
                    return;
                }
                observer.onNext(DownloadContentResponse.newBuilder().setData(ByteString.copyFromUtf8("text")).build());
                if (failAfterPayload && attempt == 1) {
                    observer.onError(Status.UNAUTHENTICATED.asRuntimeException());
                    return;
                }
                observer.onCompleted();
            }

            @Override public StreamObserver<UploadContentRequest> uploadContent(StreamObserver<Node> observer) {
                return new StreamObserver<>() {
                    @Override public void onNext(UploadContentRequest request) {
                        uploaded.add(request);
                        if (rejectUploadHeader && request.hasHeader())
                            observer.onError(Status.RESOURCE_EXHAUSTED.asRuntimeException());
                    }

                    @Override public void onError(Throwable error) {
                        uploadCancellations.incrementAndGet();
                    }

                    @Override public void onCompleted() {
                        observer.onNext(Node.newBuilder().setName(uploaded.get(0).getHeader().getName()).build());
                        observer.onCompleted();
                    }
                };
            }
        };
        server = InProcessServerBuilder.forName(name).directExecutor().addService(service).build().start();
        channel = InProcessChannelBuilder.forName(name).directExecutor().build();
    }

    @AfterEach
    void tearDown() {
        channel.shutdownNow();
        server.shutdownNow();
    }

    private TicketProvider renewableTickets() {
        return new TicketProvider() {
            @Override public String ticket() {
                return invalidations.get() == 0 ? "EXPIRED" : "RENEWED";
            }

            @Override public void invalidate(String expired) {
                invalidations.incrementAndGet();
            }
        };
    }

    @Test
    void downloadCanRetryBeforeAnyPayloadHasBeenWritten() {
        failBeforePayload = true;
        val client = new ContentServiceClient(channel, renewableTickets(), Duration.ofSeconds(5));
        val out = new ByteArrayOutputStream();
        assertThat(client.downloadContent("doc", out).getSize()).isEqualTo(4);
        assertThat(out.toString()).isEqualTo("text");
        assertThat(downloads).hasValue(2);
        assertThat(invalidations).hasValue(1);
    }

    @Test
    void downloadNeverReplaysBytesAfterAPartialResponse() {
        failAfterPayload = true;
        val client = new ContentServiceClient(channel, renewableTickets(), Duration.ofSeconds(5));
        val out = new ByteArrayOutputStream();
        assertThatThrownBy(() -> client.downloadContent("doc", out)).isInstanceOf(StatusRuntimeException.class)
                .hasMessageContaining("UNAUTHENTICATED");
        assertThat(downloads).hasValue(1);
        assertThat(out.toString()).isEqualTo("text");
    }

    @Test
    void fixedTicketDownloadIsNotRetried() {
        failBeforePayload = true;
        val client = new ContentServiceClient(channel, TicketProvider.of("FIXED"), Duration.ofSeconds(5));
        assertThatThrownBy(() -> client.downloadContent("doc", new ByteArrayOutputStream()))
                .isInstanceOf(StatusRuntimeException.class).hasMessageContaining("UNAUTHENTICATED");
        assertThat(downloads).hasValue(1);
    }

    @Test
    void uploadSendsOneHeaderAndBoundedChunksWithoutClosingTheInput() {
        val client = new ContentServiceClient(channel, TicketProvider.of("FIXED"), Duration.ofSeconds(5));
        val data = new byte[2 * 1024 * 1024 + 3];
        val input = new ByteArrayInputStream(data) {
            boolean closed;

            @Override public void close() {
                closed = true;
            }
        };
        val header = CreateDocumentHeader.newBuilder().setParentRef("folder").setName("upload.bin").putProperties("cm:title", Properties.text("Upload"))
                .putProperties("my:amounts", Properties.integers(1, 2)).build();
        assertThat(client.uploadContent(header, input).getName()).isEqualTo("upload.bin");
        assertThat(input.closed).isFalse();
        assertThat(uploaded.get(0).getHeader()).isEqualTo(header);
        assertThat(uploaded.subList(1, uploaded.size())).allSatisfy(request -> {
            assertThat(request.getPartCase()).isEqualTo(UploadContentRequest.PartCase.DATA);
            assertThat(request.getData().size()).isBetween(1, 1024 * 1024);
        });
        assertThat(uploaded.stream().mapToInt(request -> request.getData().size()).sum()).isEqualTo(data.length);
    }
    @Test
    @Timeout(5)
    void uploadFailsWhenServerClosesWithoutAResult() {
        val emptyResponseChannel = new Channel() {
            @Override public String authority() {
                return "test";
            }

            @Override public <ReqT, RespT> ClientCall<ReqT, RespT> newCall(
                    MethodDescriptor<ReqT, RespT> method, CallOptions options) {
                return new ClientCall<>() {
                    private Listener<RespT> listener;

                    @Override public void start(Listener<RespT> listener, Metadata headers) {
                        this.listener = listener;
                    }

                    @Override public void request(int count) {}
                    @Override public void sendMessage(ReqT message) {}
                    @Override public void cancel(String message, Throwable cause) {}
                    @Override public boolean isReady() { return true; }

                    @Override public void halfClose() {
                        listener.onClose(Status.OK, new Metadata());
                    }
                };
            }
        };
        val client = new ContentServiceClient(emptyResponseChannel, TicketProvider.of("FIXED"), Duration.ofSeconds(30));
        assertThatThrownBy(() -> client.uploadContent(CreateDocumentHeader.getDefaultInstance(), InputStream.nullInputStream()))
                .isInstanceOfSatisfying(StatusRuntimeException.class,
                        failure -> assertThat(failure.getStatus().getCode()).isEqualTo(Status.Code.DATA_LOSS));
    }

    @Test
    void uncheckedSourceFailureCancelsTheCallAndLeavesTheSourceOpen() {
        val client = new ContentServiceClient(channel, TicketProvider.of("FIXED"), Duration.ofSeconds(30));
        val input = new InputStream() {
            @Override public int read() {
                throw new IllegalStateException("source failed");
            }

            @Override public void close() {
                throw new AssertionError("The caller owns the source");
            }
        };
        assertThatThrownBy(() -> client.uploadContent(CreateDocumentHeader.getDefaultInstance(), input))
                .isInstanceOf(IllegalStateException.class).hasMessage("source failed");
        assertThat(uploadCancellations.get()).isEqualTo(1);
    }

    @Test
    void rejectedHeaderStopsBeforeReadingTheSource() {
        rejectUploadHeader = true;
        val client = new ContentServiceClient(channel, TicketProvider.of("FIXED"), Duration.ofSeconds(30));
        val input = new InputStream() {
            @Override public int read() {
                throw new AssertionError("The source must not be read after rejection");
            }
        };
        assertThatThrownBy(() -> client.uploadContent(CreateDocumentHeader.getDefaultInstance(), input))
                .isInstanceOfSatisfying(StatusRuntimeException.class,
                        failure -> assertThat(failure.getStatus().getCode()).isEqualTo(Status.Code.RESOURCE_EXHAUSTED));
    }
}
