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

import com.google.protobuf.FieldMask;
import feign.FeignException;
import io.grpc.Status;
import lombok.val;
import org.alfresco.core.handler.TrashcanApi;
import org.alfresco.core.handler.TrashcanApiClient;
import org.alfresco.core.handler.VersionsApi;
import org.alfresco.core.handler.VersionsApiClient;
import org.alfresco.core.model.NodeBodyUpdate;
import org.alfresco.core.model.PermissionElement;
import org.alfresco.core.model.PermissionsBody;
import org.alfresco.core.model.RevertBody;
import org.alfresco.search.model.RequestFields;
import org.alfresco.search.model.RequestQuery;
import org.alfresco.search.model.SearchRequest;
import org.junit.jupiter.api.Test;
import org.aopalliance.intercept.MethodInterceptor;
import org.springframework.aop.framework.autoproxy.DefaultAdvisorAutoProxyCreator;
import org.springframework.aop.support.NameMatchMethodPointcutAdvisor;
import org.saidone.restless.api.*;
import org.saidone.restless.client.*;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.core.env.MapPropertySource;

import java.io.ByteArrayInputStream;
import java.util.ArrayList;
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class NodeProcessorSdkTest {

    @Test
    void versionAndArchiveAdaptersSupportProcessorCallsOverSharedClients() throws Exception {
        val versions = mock(VersionServiceClient.class);
        val archive = mock(NodeArchiveServiceClient.class);
        val contents = mock(ContentServiceClient.class);
        val frozen = "versionStore://version2Store/frozen";
        val document = Node.newBuilder().setNodeRef(frozen).setName("file.txt")
                .setMetadata(NodeMetadata.getDefaultInstance()).build();
        val version = VersionInfo.newBuilder().setLabel("1.0").setVersionRef(frozen).setNode(document).build();
        when(versions.listVersionPage(any())).thenReturn(VersionPage.newBuilder().addVersions(version).setTotalItems(1).build());
        when(versions.getVersion(any())).thenReturn(version);
        when(contents.openDownload(frozen, null)).thenReturn(new ContentServiceClient.Download(
                ContentInfo.newBuilder().setSize(1).build(), new ByteArrayInputStream(new byte[] {42})));
        val deleted = Node.newBuilder().setNodeRef("archive://SpacesStore/doc").build();
        when(archive.listArchivedNodes(any(ListArchivedNodesRequest.class)))
                .thenReturn(ListArchivedNodesResponse.newBuilder().addEntries(deleted).setTotalItems(1).build());
        when(archive.restoreArchivedNode(any())).thenReturn(Node.newBuilder()
                .setNodeRef("workspace://SpacesStore/doc").setMetadata(NodeMetadata.getDefaultInstance()).build());

        val advisedCalls = new AtomicInteger();
        try (val context = new AnnotationConfigApplicationContext()) {
            context.getEnvironment().getPropertySources().addFirst(
                    new MapPropertySource("test", Map.of("restless.sdk.enabled", "true")));
            context.register(RestlessSdkAutoConfiguration.class);
            context.registerBean(DefaultAdvisorAutoProxyCreator.class, () -> {
                val creator = new DefaultAdvisorAutoProxyCreator();
                creator.setProxyTargetClass(true);
                return creator;
            });
            context.registerBean(NameMatchMethodPointcutAdvisor.class, () -> {
                val advisor = new NameMatchMethodPointcutAdvisor((MethodInterceptor) invocation -> {
                    advisedCalls.incrementAndGet();
                    return invocation.proceed();
                });
                advisor.setMappedName("deleteDeletedNode");
                return advisor;
            });
            context.registerBean(VersionsApiClient.class, () -> mock(VersionsApiClient.class));
            context.registerBean(TrashcanApiClient.class, () -> mock(TrashcanApiClient.class));
            context.registerBean(VersionServiceClient.class, () -> versions);
            context.registerBean(NodeArchiveServiceClient.class, () -> archive);
            context.registerBean(ContentServiceClient.class, () -> contents);
            context.refresh();

            val versionApi = context.getBean(VersionsApi.class);
            val entry = versionApi.listVersionHistory("doc", List.of("aspectNames", "properties"), null, 0, 100)
                    .getBody().getList().getEntries().get(0).getEntry();
            assertEquals("1.0", entry.getId());
            assertInstanceOf(ArrayList.class, entry.getAspectNames());
            assertEquals(Map.of(), entry.getProperties());
            try (val bytes = versionApi.getVersionContent("doc", "1.0", null, null, null).getBody().getInputStream()) {
                assertEquals(42, bytes.read());
            }
            verify(versions).getVersion(argThat(request -> request.getNodeRef().equals("doc") && request.getVersionLabel().equals("1.0")));

            val trashcan = context.getBean(TrashcanApi.class);
            assertEquals("doc", trashcan.listDeletedNodes(0, 100, List.of("id"))
                    .getBody().getList().getEntries().get(0).getEntry().getId());
            assertEquals("doc", trashcan.restoreDeletedNode("doc", null, null).getBody().getEntry().getId());
            assertEquals(204, trashcan.deleteDeletedNode("doc").getStatusCode().value());
            verify(archive).purgeArchivedNodeOnce("doc");
            assertEquals(1, advisedCalls.get());
        }
    }

    @Test
    void versionMutationsPreserveSdkOptionsAndRejectDeletingTheLastVersion() {
        val versions = mock(VersionServiceClient.class);
        val api = new GrpcVersionsApi(versions, null, null);
        val deletion = DeleteVersionRequest.newBuilder().setNodeRef("doc").setVersionLabel("1.0").build();
        doNothing().doThrow(Status.FAILED_PRECONDITION.asRuntimeException()).when(versions).deleteVersion(deletion);
        assertEquals(204, api.deleteVersion("doc", "1.0").getStatusCode().value());
        assertEquals(422, assertThrows(FeignException.class, () -> api.deleteVersion("doc", "1.0")).status());
        verify(versions, times(2)).deleteVersion(deletion);

        val restored = VersionInfo.newBuilder().setLabel("3.0").setMajor(true).setDescription("Restore original")
                .setNode(Node.newBuilder().setName("file.txt")).build();
        when(versions.revertVersion(any())).thenReturn(restored);
        val response = api.revertVersion("doc", "1.0", new RevertBody().majorVersion(true).comment("Restore original"),
                List.of("id,name,versionComment"));
        assertEquals(200, response.getStatusCode().value());
        val entry = response.getBody().getEntry();
        assertEquals("3.0", entry.getId());
        assertEquals("file.txt", entry.getName());
        assertEquals("Restore original", entry.getVersionComment());
        verify(versions).revertVersion(RevertVersionRequest.newBuilder().setNodeRef("doc").setVersionLabel("1.0")
                .setMajorVersion(true).setComment("Restore original")
                .setFields(FieldMask.newBuilder().addPaths("name")).build());
        assertEquals(400, assertThrows(FeignException.class, () -> api.revertVersion("doc", "1.0", null, null)).status());
        verifyNoMoreInteractions(versions);
    }

    @Test
    void sdkRoutesPermissionUpdatesToAnExplicitSingleSubmissionRpc() {
        val nodes = mock(NodeServiceClient.class);
        when(nodes.updateNodePermissions(any())).thenReturn(Node.newBuilder().setNodeRef("workspace://SpacesStore/doc").build());
        val api = new GrpcNodesApi(nodes, mock(FileFolderServiceClient.class));
        val body = new NodeBodyUpdate().properties(Map.of("cm:from", new Date(123)))
                .permissions(new PermissionsBody().isInheritanceEnabled(false)
                .addLocallySetItem(new PermissionElement().authorityId("GROUP_readers").name("Consumer")
                        .accessStatus(PermissionElement.AccessStatusEnum.ALLOWED)));
        api.updateNode("doc", body, null, List.of("id"));

        verify(nodes).updateNodePermissions(argThat(request -> request.getPermissions().hasInherit()
                && !request.getPermissions().getInherit() && request.getPermissions().getReplaceLocal()
                && request.getPermissions().getEntries(0).getAuthority().equals("GROUP_readers")
                && request.getPropertiesOrThrow("cm:from").getValues(0).getTimestampMillis() == 123));
        verifyNoMoreInteractions(nodes);
    }

    @Test
    void workspaceSearchAcceptsTheProcessorFieldSelection() {
        val search = mock(SearchServiceClient.class);
        when(search.query(eq("TYPE:cm:content"), eq("afts"), eq(0), eq(100), eq(List.of()), any(FieldMask.class), eq(true)))
                .thenReturn(SearchResponse.newBuilder().addEntries(Node.newBuilder().setNodeRef("workspace://SpacesStore/doc")
                        .setMetadata(NodeMetadata.getDefaultInstance())).addScores(1).setTotalItems(1).build());
        val fields = new RequestFields();
        fields.addAll(List.of("isLink", "parentId", "isFile", "versionComment", "search", "createdByUser", "name",
                "allowableOperations", "aspectNames", "properties", "isLocked", "archivedAt", "isFolder", "content",
                "id", "nodeType", "path", "isFavorite", "modifiedByUser", "createdAt", "modifiedAt", "archivedByUser", "versionLabel"));
        val request = new SearchRequest().fields(fields).query(new RequestQuery().query("TYPE:cm:content"));
        val entry = new GrpcSearchApi(search).search(request).getBody().getList().getEntries().get(0).getEntry();
        assertEquals("doc", entry.getId());
        assertNull(entry.getArchivedAt());
        assertNull(entry.getVersionLabel());
    }
}
