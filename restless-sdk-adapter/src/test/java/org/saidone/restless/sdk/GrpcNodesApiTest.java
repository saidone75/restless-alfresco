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

package org.saidone.restless.sdk;

import feign.FeignException;
import org.alfresco.core.model.AssociationBody;
import org.alfresco.core.model.NodeBodyCreate;
import feign.Request;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.grpc.ManagedChannel;
import io.grpc.Server;
import io.grpc.Status;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import io.grpc.stub.StreamObserver;
import lombok.val;
import org.alfresco.core.handler.NodesApi;
import org.alfresco.core.handler.NodesApiClient;
import org.alfresco.core.model.NodeEntry;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.saidone.restless.api.*;
import org.saidone.restless.client.FileFolderServiceClient;
import org.saidone.restless.client.ContentServiceClient;
import com.google.protobuf.ByteString;
import org.saidone.restless.client.NodeServiceClient;
import org.saidone.restless.client.TicketProvider;

import java.lang.reflect.InvocationTargetException;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.time.OffsetDateTime;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;

class GrpcNodesApiTest {

    private final AtomicInteger calls = new AtomicInteger();
    private final AtomicReference<Status> failure = new AtomicReference<>();
    private final AtomicReference<ListChildrenRequest> listing = new AtomicReference<>();
    private Server server;
    private ManagedChannel channel;
    private NodesApi api;
    private NodesApi contentApi;
    private final AtomicReference<UploadContentRequest> replacementHeader = new AtomicReference<>();
    private final AtomicReference<ByteString> replacementData = new AtomicReference<>();
    private final AtomicReference<GetNodeRequest> reading = new AtomicReference<>();
    private final AtomicReference<CreateNodeRequest> creating = new AtomicReference<>();
    private final AtomicReference<DeleteNodeRequest> deleting = new AtomicReference<>();
    private final AtomicReference<NodeAssociationRequest> association = new AtomicReference<>();
    private final AtomicReference<ListNodeAssociationsRequest> outgoing = new AtomicReference<>();
    private final AtomicReference<ListNodeAssociationsRequest> incoming = new AtomicReference<>();
    private final AtomicReference<UpdateNodeRequest> updating = new AtomicReference<>();
    private boolean legacy;
    private boolean empty;
    private long total = 21;

    @BeforeEach
    void connect() throws Exception {
        val name = InProcessServerBuilder.generateName();
        server = InProcessServerBuilder.forName(name).directExecutor()
                .addService(new NodeServiceGrpc.NodeServiceImplBase() {

                    @Override public void getNode(GetNodeRequest request, StreamObserver<Node> observer) {
                        calls.incrementAndGet();
                        reading.set(request);
                        if (failure.get() != null) {
                            observer.onError(failure.get().withDescription("private-detail").asRuntimeException());
                            return;
                        }
                        observer.onNext(snapshot().toBuilder().setRelativePathResolved(!request.getRelativePath().isEmpty()).build());
                        observer.onCompleted();
                    }

                    @Override public void updateNodeProjected(UpdateNodeRequest request, StreamObserver<Node> observer) {
                        updating.set(request);
                        observer.onNext(snapshot());
                        observer.onCompleted();
                    }

                    @Override public void deleteNode(DeleteNodeRequest request, StreamObserver<DeleteNodeResponse> observer) {
                        calls.incrementAndGet();
                        if (failure.get() != null) {
                            observer.onError(failure.get().asRuntimeException());
                            return;
                        }
                        deleting.set(request);
                        observer.onNext(DeleteNodeResponse.getDefaultInstance());
                        observer.onCompleted();
                    }

                    @Override public void createAssociation(NodeAssociationRequest request, StreamObserver<PeerAssociation> observer) {
                        association.set(request);
                        observer.onNext(PeerAssociation.getDefaultInstance());
                        observer.onCompleted();
                    }

                    @Override public void removeAssociation(NodeAssociationRequest request, StreamObserver<RemoveAssociationResponse> observer) {
                        association.set(request);
                        observer.onNext(RemoveAssociationResponse.getDefaultInstance());
                        observer.onCompleted();
                    }

                    @Override public void getTargetAssocs(ListNodeAssociationsRequest request, StreamObserver<NodeAssociationPage> observer) {
                        outgoing.set(request);
                        observer.onNext(associationPage());
                        observer.onCompleted();
                    }

                    @Override public void getSourceAssocs(ListNodeAssociationsRequest request, StreamObserver<NodeAssociationPage> observer) {
                        incoming.set(request);
                        observer.onNext(associationPage());
                        observer.onCompleted();
                    }

                    private NodeAssociationPage associationPage() {
                        return NodeAssociationPage.newBuilder().setHasMoreItems(true).setTotalItems(4)
                                .addEntries(AssociatedNode.newBuilder().setAssociationType("cm:references").setNode(snapshot())).build();
                    }
                })
                .addService(new FileFolderServiceGrpc.FileFolderServiceImplBase() {

                    @Override public void createProjected(CreateNodeRequest request, StreamObserver<Node> observer) {
                        creating.set(request);
                        assertEquals("cm:folder", request.getType());
                        assertEquals("Title", request.getPropertiesOrThrow("cm:title").getValues(0).getStringValue());
                        assertEquals(List.of("name"), request.getFields().getPathsList());
                        observer.onNext(snapshot());
                        observer.onCompleted();
                    }

                    @Override public void list(ListChildrenRequest request, StreamObserver<ListChildrenResponse> observer) {
                        calls.incrementAndGet();
                        listing.set(request);
                        val page = ListChildrenResponse.newBuilder().setTotalItems(total).setHasMoreItems(!empty);
                        if (request.hasNavigation()) {
                            page.setNavigationApplied(true);
                            if (request.getNavigation().getIncludeSource())
                                page.setSource(snapshot());
                        }
                        if (!empty)
                            page.addEntries(snapshot());
                        observer.onNext(page.build());
                        observer.onCompleted();
                    }
                }).addService(new ContentServiceGrpc.ContentServiceImplBase() {

                    @Override public void downloadContent(DownloadContentRequest request, StreamObserver<DownloadContentResponse> observer) {
                        if (request.hasRange()) {
                            val range = request.getRange();
                            val info = ContentInfo.newBuilder().setSize(4).setMimetype("text/plain").setModifiedMillis(1500);
                            String payload;
                            if (range.hasSuffix()) {
                                assertEquals(1, range.getSuffix());
                                info.setRangeOffset(3).setRangeLength(1);
                                payload = "d";
                            } else if (range.getStart() == 1) {
                                assertEquals(2, range.getEnd());
                                info.setRangeOffset(1).setRangeLength(2);
                                payload = "bc";
                            } else {
                                assertEquals(4, range.getStart());
                                info.setRangeLength(0);
                                payload = "";
                            }
                            observer.onNext(DownloadContentResponse.newBuilder().setInfo(info).build());
                            if (!payload.isEmpty())
                                observer.onNext(DownloadContentResponse.newBuilder().setData(ByteString.copyFromUtf8(payload)).build());
                            observer.onCompleted();
                            return;
                        }
                        observer.onNext(DownloadContentResponse.newBuilder().setInfo(ContentInfo.newBuilder().setSize(4).setMimetype("text/plain").setModifiedMillis(1500)).build());
                        observer.onNext(DownloadContentResponse.newBuilder().setData(ByteString.copyFromUtf8("ab")).build());
                        observer.onNext(DownloadContentResponse.newBuilder().setData(ByteString.copyFromUtf8("cd")).build());
                        observer.onCompleted();
                    }

                    @Override public StreamObserver<UploadContentRequest> replaceContent(StreamObserver<Node> observer) {
                        return new StreamObserver<>() {

                            @Override public void onNext(UploadContentRequest request) {
                                if (request.hasHeader())
                                    replacementHeader.set(request);
                                else
                                    replacementData.set(request.getData());
                            }

                            @Override public void onError(Throwable error) {
                            }

                            @Override public void onCompleted() {
                                observer.onNext(snapshot());
                                observer.onCompleted();
                            }
                        };
                    }
                }).build().start();
        channel = InProcessChannelBuilder.forName(name).directExecutor().build();
        val tickets = TicketProvider.of("ticket");
        val timeout = Duration.ofSeconds(5);
        val nodes = new NodeServiceClient(channel, tickets, timeout);
        val files = new FileFolderServiceClient(channel, tickets, timeout);
        api = new GrpcNodesApi(nodes, files);
        contentApi = new GrpcNodesApi(nodes, files, new ContentServiceClient(channel, tickets, timeout));
    }

    @Test
    void customDecoderReceivesSanitizedResponseWithoutReplayingMutation() {
        val current = new AtomicReference<>("expired");
        val tickets = new TicketProvider() {

            @Override public String ticket() {
                return current.get();
            }

            @Override public void invalidate(String expired) {
                current.compareAndSet(expired, "renewed");
            }
        };
        val timeout = Duration.ofSeconds(5);
        val custom = new IllegalStateException("Decoded repository error");
        val adapter = new GrpcNodesApi(new NodeServiceClient(channel, tickets, timeout),
                new FileFolderServiceClient(channel, tickets, timeout), null, (operation, response) -> {
                    assertEquals("NodesApi#deleteNode", operation);
                    assertEquals(401, response.status());
                    assertEquals("grpc://restless/sdk/NodesApi/deleteNode", response.request().url());
                    assertTrue(response.request().headers().isEmpty());
                    return custom;
                });
        failure.set(Status.UNAUTHENTICATED);
        assertSame(custom, assertThrows(IllegalStateException.class, () -> adapter.deleteNode("doc", false)));
        assertEquals(1, calls.get());
        assertEquals("renewed", current.get());
    }

    @Test
    void contentResourceReadsAcrossChunksAndPreservesHeaders() throws Exception {
        val response = contentApi.getNodeContent("doc", true, null, null);
        assertEquals(4, response.getHeaders().getContentLength());
        assertEquals("text/plain", response.getHeaders().getContentType().toString());
        assertTrue(response.getHeaders().getContentDisposition().isAttachment());
        try (val input = response.getBody().getInputStream()) {
            assertArrayEquals(ByteString.copyFromUtf8("abcd").toByteArray(), input.readAllBytes());
        }
        val partial = contentApi.getNodeContent("doc", false, null, "bytes=1-2");
        assertEquals(206, partial.getStatusCode().value());
        assertEquals("bytes 1-2/4", partial.getHeaders().getFirst("Content-Range"));
        assertEquals(2, partial.getHeaders().getContentLength());
        assertTrue(partial.getHeaders().getContentDisposition().isInline());
        try (val input = partial.getBody().getInputStream()) {
            assertArrayEquals(ByteString.copyFromUtf8("bc").toByteArray(), input.readAllBytes());
        }
        val suffix = contentApi.getNodeContent("doc", null, null, "bytes=-1");
        try (val input = suffix.getBody().getInputStream()) {
            assertEquals('d', input.read());
            assertEquals(-1, input.read());
        }
        val invalid = assertThrows(FeignException.class, () -> contentApi.getNodeContent("doc", null, null, "bytes=4-"));
        assertEquals(416, invalid.status());
        assertEquals(List.of("bytes */4"), List.copyOf(invalid.responseHeaders().get("content-range")));
        val unchanged = contentApi.getNodeContent("doc", null, OffsetDateTime.parse("1970-01-01T00:00:01Z"), null);
        assertEquals(304, unchanged.getStatusCode().value());
        assertEquals(1000, unchanged.getHeaders().getLastModified());
        assertNull(unchanged.getBody());
    }

    @Test
    void contentReplacementUsesTheStreamingUpdateRpc() {
        val payload = ByteString.copyFromUtf8("new bytes");
        val response = contentApi.updateNodeContent("doc", payload.toByteArray(), false, null, null, null, List.of("id"));
        assertEquals("doc", response.getBody().getEntry().getId());
        assertEquals("doc", replacementHeader.get().getHeader().getParentRef());
        assertEquals(payload, replacementData.get());
        assert501(() -> contentApi.updateNodeContent("doc", new byte[0], true, null, null, null, List.of("id")));
    }

    @AfterEach
    void close() {
        if (channel != null)
            channel.shutdownNow();
        if (server != null)
            server.shutdownNow();
    }

    private Node snapshot() {
        val builder = Node.newBuilder().setNodeRef("workspace://SpacesStore/doc").setName("file.txt")
                .setType("{uri}content").addAspects("{uri}aspect").setParentRef("workspace://SpacesStore/parent");
        if (!legacy) builder.setMetadata(NodeMetadata.newBuilder().setNodeType("custom:document").setIsFile(true)
                .setCreatedMillis(0).setModifiedMillis(1000)
                .setCreatedBy(NodeUser.newBuilder().setId("alice").setDisplayName("Alice Example"))
                .setModifiedBy(NodeUser.newBuilder().setId("bob").setDisplayName("Bob Example"))
                .setContent(ContentMetadata.newBuilder().setMimetype("text/plain").setEncoding("UTF-8").setSize(12))
                .setMimetypeName("Plain Text").addAspects("cm:titled")
                .putProperties("cm:title", org.saidone.restless.client.Properties.text("Title"))
                .putProperties("custom:count", org.saidone.restless.client.Properties.integer(5))
                .putProperties("custom:tags", org.saidone.restless.client.Properties.texts("a", "b"))
                .putProperties("custom:emptyList", org.saidone.restless.client.Properties.texts())
                .putProperties("custom:date", org.saidone.restless.client.Properties.timestamp(java.time.Instant.EPOCH))
                .putUserProperties("cm:owner", NodeUser.newBuilder().setId("alice").setDisplayName("Alice Example").build()));
        return builder.build();
    }

    @Test
    void defaultSingleReadsIncludeCompleteMetadataAndEmptyFieldsUseDefaults() throws Exception {
        val node = api.getNode("doc", null, null, null).getBody().getEntry();
        assertEquals("custom:document", node.getNodeType());
        assertTrue(node.isIsFile());
        assertFalse(node.isIsFolder());
        assertEquals(java.time.OffsetDateTime.parse("1970-01-01T00:00:00Z"), node.getCreatedAt());
        assertEquals("Alice Example", node.getCreatedByUser().getDisplayName());
        assertEquals("bob", node.getModifiedByUser().getId());
        assertEquals("parent", node.getParentId());
        assertEquals("Plain Text", node.getContent().getMimeTypeName());
        assertEquals(12L, node.getContent().getSizeInBytes());
        assertEquals(List.of("cm:titled"), node.getAspectNames());
        val properties = assertInstanceOf(Map.class, node.getProperties());
        assertEquals("Title", properties.get("cm:title"));
        assertEquals(5, properties.get("custom:count"));
        assertEquals(List.of("a", "b"), properties.get("custom:tags"));
        assertEquals(List.of(), properties.get("custom:emptyList"));
        assertEquals("1970-01-01T00:00:00.000+0000", properties.get("custom:date"));
        assertEquals(Map.of("id", "alice", "displayName", "Alice Example"), properties.get("cm:owner"));
        assertEquals(node, api.getNode("doc", List.of(), null, List.of()).getBody().getEntry());
        val json = new ObjectMapper().findAndRegisterModules().disable(com.fasterxml.jackson.databind.SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);
        assertEquals(node, json.readValue(json.writeValueAsString(node), org.alfresco.core.model.Node.class));
        assertEquals(Set.of("name", "parent_ref", "metadata"), Set.copyOf(reading.get().getFields().getPathsList()));
    }

    @Test
    void listingDefaultsAndIncludesFollowDifferentRepresentationRulesFromSingleReads() {
        val minimal = api.listNodeChildren("parent", null, null, null, null, null, null, null, null).getBody().getList().getEntries().get(0).getEntry();
        assertTrue(minimal.isIsFile());
        assertNull(minimal.getProperties());
        assertNull(minimal.getAspectNames());
        val full = api.listNodeChildren("parent", null, null, null, null, List.of("properties,aspectNames"), null, null, null).getBody().getList().getEntries().get(0).getEntry();
        assertNotNull(full.getProperties());
        assertEquals(List.of("cm:titled"), full.getAspectNames());
        val propertyOnly = api.listNodeChildren("parent", null, null, null, null, List.of("cm:title"), null, null, List.of("properties")).getBody().getList().getEntries().get(0).getEntry();
        assertEquals(Map.of("cm:title", "Title"), propertyOnly.getProperties());
        assertNull(propertyOnly.getId());
        val notIncluded = api.listNodeChildren("parent", null, null, null, null, null, null, null, List.of("properties")).getBody().getList().getEntries().get(0).getEntry();
        assertNull(notIncluded.getProperties());
        assertEquals(0, listing.get().getFields().getPathsCount());
    }

    @Test
    void explicitSelectionsCombineAndIdNameReadsUseMinimalBackendMasks() {
        val projected = api.getNode("doc", List.of("properties"), null, List.of("id,name", "createdAt,properties")).getBody().getEntry();
        assertEquals("doc", projected.getId());
        assertNotNull(projected.getCreatedAt());
        assertNotNull(projected.getProperties());
        assertNull(projected.getContent());
        assertNull(projected.getNodeType());
        api.getNode("doc", null, null, List.of("id"));
        assertTrue(reading.get().hasFields());
        assertEquals(0, reading.get().getFields().getPathsCount());
        api.getNode("doc", null, null, List.of("name"));
        assertEquals(List.of("name"), reading.get().getFields().getPathsList());
    }

    @Test
    void unknownFieldsAreIgnoredLikeTheRestBeanFilter() {
        val emptyDto = api.getNode("doc", null, null, List.of("notAField")).getBody().getEntry();
        assertEquals(new org.alfresco.core.model.Node(), emptyDto);
        assertEquals(0, reading.get().getFields().getPathsCount());
        val mixed = api.getNode("doc", List.of(), null, List.of("id", "notAField", "id")).getBody().getEntry();
        assertEquals("doc", mixed.getId());
        assertNull(mixed.getName());
        assertEquals(api.getNode("doc", null, null, null), api.getNode("doc", List.of(""), null, List.of("")));
    }

    @Test
    void olderServersCannotSilentlyReturnIncompleteDefaultSnapshots() {
        legacy = true;
        assert501(() -> api.getNode("doc", null, null, null));
        assertEquals("doc", api.getNode("doc", null, null, List.of("id")).getBody().getEntry().getId());
    }

    @Test
    void originalSdkInterfacesAndDtoTypesAreUsedForExplicitProjections() throws Exception {
        assertInstanceOf(NodesApiClient.class, api);
        val response = api.getNode("-root-", null, null, List.of("id", "name"));
        assertEquals(200, response.getStatusCode().value());
        assertEquals("doc", response.getBody().getEntry().getId());
        assertEquals("file.txt", response.getBody().getEntry().getName());
        assertNull(response.getBody().getEntry().getNodeType());
        assertNull(response.getBody().getEntry().getAspectNames());
        assertNull(response.getBody().getEntry().getParentId());
        assertNull(response.getBody().getEntry().getProperties());
        val decoded = new ObjectMapper().readValue("{\"entry\":{\"id\":\"doc\",\"name\":\"file.txt\"}}", NodeEntry.class);
        assertEquals(decoded, response.getBody());
        assertNull(api.getNode("doc", List.of(), null, List.of("name")).getBody().getEntry().getId());
        assertNull(api.getNode("doc", null, null, List.of("id")).getBody().getEntry().getName());
    }

    @Test
    void childPagesPreserveOrderCountAndSdkPaginationAndRequestMinimalFields() {
        val response = api.listNodeChildren("parent", 10, 5, List.of("name ASC"), null, null, null, false, List.of("id", "name"));
        val page = response.getBody().getList();
        assertEquals(200, response.getStatusCode().value());
        assertEquals("file.txt", page.getEntries().get(0).getEntry().getName());
        assertEquals(1L, page.getPagination().getCount());
        assertEquals(21L, page.getPagination().getTotalItems());
        assertEquals(10L, page.getPagination().getSkipCount());
        assertEquals(5L, page.getPagination().getMaxItems());
        assertTrue(page.getPagination().isHasMoreItems());
        assertTrue(listing.get().getCountTotal());
        assertEquals(List.of("name"), listing.get().getFields().getPathsList());
        api.listNodeChildren("parent", null, null, null, null, null, null, null, List.of("id"));
        assertTrue(listing.get().hasFields());
        assertEquals(0, listing.get().getFields().getPathsCount());
        assertEquals(100, listing.get().getMaxItems());
    }

    @Test
    void emptyPagesAndUnknownTotalsAreRepresentedWithoutInventingCounts() {
        empty = true;
        total = -1;
        val page = api.listNodeChildren("parent", null, null, null, null, null, null, null, List.of("id")).getBody().getList();
        assertTrue(page.getEntries().isEmpty());
        assertEquals(0L, page.getPagination().getCount());
        assertNull(page.getPagination().getTotalItems());
        assertFalse(page.getPagination().isHasMoreItems());
    }

    @Test
    void navigationAndSourceUseTheExtendedRepositoryRequest() {
        api.getNode("doc", null, "folder/child", List.of("id"));
        assertEquals("folder/child", reading.get().getRelativePath());
        val page = api.listNodeChildren("doc", 0, 10, List.of("name DESC"), "(isFile = true)", null, "folder", true, List.of("id"));
        val options = listing.get().getNavigation();
        assertEquals("folder", options.getRelativePath());
        assertEquals(ListNavigation.Kind.FILES, options.getKind());
        assertTrue(options.getDescending());
        assertEquals("doc", page.getBody().getList().getSource().getId());
    }

    @Test
    void createUsesProjectedMutationAndRejectsUnsupportedOptions() {
        val body = new NodeBodyCreate().name("folder").nodeType("cm:folder").properties(Map.of("cm:title", "Title"));
        val response = api.createNode("doc", body, false, null, null, null, List.of("name"));
        assertEquals(201, response.getStatusCode().value());
        assertEquals("file.txt", response.getBody().getEntry().getName());
        assertFalse(creating.get().getAutoRename());
        api.createNode("doc", body, true, null, null, null, List.of("name"));
        assertTrue(creating.get().getAutoRename());
        assert501(() -> api.createNode("doc", body, true, true, null, null, List.of("name")));
    }

    @Test
    void vaultOptionsReachTheRepository() {
        api.getNode("-root-", List.of("path,isLocked,permissions,definition,association"), "/Guest Home", null);
        assertEquals("/Guest Home", reading.get().getRelativePath());
        assertTrue(reading.get().getFields().getPathsList().containsAll(
                List.of("metadata.path", "metadata.is_locked", "metadata.permissions", "metadata.definition", "metadata.association")));
        api.updateNode("doc", new org.alfresco.core.model.NodeBodyUpdate().aspectNames(List.of()), null, List.of("id"));
        assertTrue(updating.get().hasAspectReplacement());
        assertEquals(0, updating.get().getAspectReplacement().getNamesCount());
        assertEquals(204, api.deleteNode("doc", true).getStatusCode().value());
        assertTrue(deleting.get().getPermanent());
    }

    @Test
    void unsupportedOptionsFailBeforeRepositoryWorkAndNeverFallBackToRest() {
        assert501(() -> api.getNode("doc", List.of("isDirectLinkEnabled"), null, List.of("id")));
        assertEquals(0, calls.get());
    }

    @Test
    void peerAssociationsUseDirectionalCallsAndRespectProjection() {
        val body = new AssociationBody().targetId("target").assocType("cm:references");
        val create = api.createAssociation("source", body, List.of("targetId"));
        assertEquals(201, create.getStatusCode().value());
        assertEquals("target", create.getBody().getEntry().getTargetId());
        assertNull(create.getBody().getEntry().getAssocType());
        assertEquals(NodeAssociationRequest.newBuilder().setSourceRef("source").setTargetRef("target")
                .setAssociationType("cm:references").build(), association.get());

        val targets = api.listTargetAssociations("source", "(assocType = 'cm:references')", null, 2, 1, null)
                .getBody().getList();
        assertEquals("cm:references", outgoing.get().getAssociationType());
        assertEquals(2, outgoing.get().getSkipCount());
        assertEquals(1, outgoing.get().getMaxItems());
        assertEquals(4L, targets.getPagination().getTotalItems());
        assertEquals(true, targets.getPagination().isHasMoreItems());
        assertEquals("cm:references", targets.getEntries().get(0).getEntry().getAssociation().getAssocType());

        val sources = api.listSourceAssociations("target", null, null, null, null, List.of("id"))
                .getBody().getList();
        assertEquals("target", incoming.get().getNodeRef());
        assertNull(sources.getEntries().get(0).getEntry().getAssociation());
        assertEquals(204, api.deleteAssociation("source", "target", null).getStatusCode().value());
        assertEquals("", association.get().getAssociationType());
        assertEquals(400, assertThrows(FeignException.class,
                () -> api.listSourceAssociations("target", "(assocType='cm:references' OR isFile=true)", null, null, null, null)).status());
    }

    @Test
    void everyOtherSdkNodesMethodExplicitlyReturns501() throws Exception {
        for (val method : NodesApi.class.getMethods()) {
            if (Set.of("lockNode", "unlockNode", "checkoutNode", "cancelCheckoutNode", "getNode", "listNodeChildren", "deleteNode",
                    "getNodeContent", "updateNodeContent", "createNode", "updateNode", "copyNode", "moveNode",
                    "createAssociation", "listTargetAssociations", "deleteAssociation", "listSourceAssociations").contains(method.getName()))
                continue;
            val failure = assertThrows(InvocationTargetException.class, () -> method.invoke(api, new Object[method.getParameterCount()]));
            assertEquals(501, assertInstanceOf(FeignException.class, failure.getCause()).status(), method.getName());
        }
        assertEquals(0, calls.get());
    }

    @Test
    void grpcStatusesBecomeFeignErrorsWithoutLeakingServerDescriptions() {
        val statuses = Map.of(Status.NOT_FOUND, 404, Status.PERMISSION_DENIED, 403, Status.UNAUTHENTICATED, 401,
                Status.UNAVAILABLE, 503, Status.DEADLINE_EXCEEDED, 504, Status.UNIMPLEMENTED, 501);
        for (val entry : statuses.entrySet()) {
            failure.set(entry.getKey());
            val error = assertThrows(FeignException.class, () -> api.getNode("doc", null, null, List.of("id")));
            assertEquals(entry.getValue(), error.status());
            assertTrue(error.contentUTF8().contains(String.format("\"statusCode\":%s", entry.getValue())));
            assertFalse(error.contentUTF8().contains("private-detail"));
            assertEquals(Request.HttpMethod.GET, error.request().httpMethod());
        }
    }

    @Test
    void deletionUses204AndInvalidRequestsAreRejectedBeforeMutation() {
        assertEquals(204, api.deleteNode("doc", null).getStatusCode().value());
        assertNull(api.deleteNode("doc", false).getBody());
        val count = calls.get();
        assertEquals(400, assertThrows(FeignException.class, () -> api.deleteNode("../bad", false)).status());
        assertEquals(400, assertThrows(FeignException.class, () -> api.getNode(null, null, null, List.of("id"))).status());
        assertEquals(400, assertThrows(FeignException.class, () -> api.listNodeChildren("doc", -1, 100, null, null, null, null, null, List.of("id"))).status());
        assertEquals(count, calls.get());
        failure.set(Status.FAILED_PRECONDITION);
        assertEquals(409, assertThrows(FeignException.class, () -> api.deleteNode("doc", false)).status());
    }

    private static void assert501(Executable operation) {
        assertEquals(501, assertThrows(FeignException.class, operation).status());
    }
}
