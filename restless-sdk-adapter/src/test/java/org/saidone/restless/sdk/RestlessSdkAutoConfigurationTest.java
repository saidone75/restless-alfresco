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
import lombok.AccessLevel;
import lombok.Getter;
import lombok.RequiredArgsConstructor;
import lombok.val;
import org.alfresco.core.handler.NodesApi;
import org.alfresco.core.handler.NodesApiClient;
import org.alfresco.core.handler.VersionsApi;
import org.alfresco.core.handler.VersionsApiClient;
import org.junit.jupiter.api.Test;
import org.saidone.restless.api.Node;
import org.saidone.restless.client.FileFolderServiceClient;
import org.saidone.restless.client.NodeServiceClient;
import org.springframework.beans.BeansException;
import org.springframework.beans.factory.FactoryBean;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.core.env.MapPropertySource;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class RestlessSdkAutoConfigurationTest {

    @Test
    void disabledByDefaultLeavesOriginalSdkClientsUntouched() {
        val original = mock(NodesApiClient.class);
        try (val context = new AnnotationConfigApplicationContext()) {
            context.register(RestlessSdkAutoConfiguration.class);
            context.registerBean("sdkNodes", NodesApiClient.class, () -> original);
            context.refresh();
            assertSame(original, context.getBean(NodesApi.class));
            assertTrue(context.getBeansOfType(GrpcNodesApi.class).isEmpty());
        }
    }

    @Test
    void enabledReplacementPreservesBeanNameAndBothSdkInterfacesWithoutCallingRest() {
        val original = mock(NodesApiClient.class);
        val versions = mock(VersionsApiClient.class);
        val nodes = mock(NodeServiceClient.class);
        val files = mock(FileFolderServiceClient.class);
        try (val context = enabled()) {
            context.registerBean("sdkNodes", NodesApiClient.class, () -> original);
            context.registerBean("sdkVersions", VersionsApiClient.class, () -> versions);
            context.registerBean(NodeServiceClient.class, () -> nodes);
            context.registerBean(FileFolderServiceClient.class, () -> files);
            context.refresh();
            val api = context.getBean("sdkNodes", NodesApiClient.class);
            assertInstanceOf(GrpcNodesApi.class, api);
            assertSame(api, context.getBean(NodesApi.class));
            assertEquals(501, assertThrows(FeignException.class, () -> api.getNode("doc", List.of("isDirectLinkEnabled"), null, List.of("id"))).status());
            when(nodes.getNode(eq("doc"), any(com.google.protobuf.FieldMask.class))).thenReturn(Node.newBuilder().setNodeRef("workspace://SpacesStore/doc").setName("file.txt").build());
            assertEquals("file.txt", api.getNode("doc", null, null, List.of("name")).getBody().getEntry().getName());
            val versionApi = context.getBean(VersionsApi.class);
            assertInstanceOf(VersionsApiClient.class, versionApi);
            assertEquals(501, assertThrows(FeignException.class, () -> versionApi.getVersion("doc", "1.0")).status());
            assertTrue(versionApi.toString().contains("restless-alfresco"));
            assertEquals(versionApi, versionApi);
            verifyNoInteractions(original, versions);
        }
    }

    @Test
    void sdkFactoryBeanProductsAreReplacedWithoutAddingAnotherCandidate() {
        val original = mock(NodesApiClient.class);
        try (val context = enabled()) {
            context.registerBean("sdkNodes", SdkFactory.class, () -> new SdkFactory(original));
            context.registerBean(NodeServiceClient.class, () -> mock(NodeServiceClient.class));
            context.registerBean(FileFolderServiceClient.class, () -> mock(FileFolderServiceClient.class));
            context.refresh();
            assertInstanceOf(GrpcNodesApi.class, context.getBean("sdkNodes", NodesApiClient.class));
            assertEquals(1, context.getBeansOfType(NodesApi.class).size());
            verifyNoInteractions(original);
        }
    }

    @Test
    void enablingWithoutSharedGrpcClientsFailsInsteadOfFallingBack() {
        try (val context = enabled()) {
            context.registerBean("sdkNodes", NodesApiClient.class, () -> mock(NodesApiClient.class));
            assertThrows(BeansException.class, context::refresh);
        }
    }

    private static AnnotationConfigApplicationContext enabled() {
        val context = new AnnotationConfigApplicationContext();
        context.getEnvironment().getPropertySources().addFirst(new MapPropertySource("test", Map.of("restless.sdk.enabled", "true")));
        context.register(RestlessSdkAutoConfiguration.class);
        return context;
    }

    @RequiredArgsConstructor(access = AccessLevel.PRIVATE)
    private static final class SdkFactory implements FactoryBean<NodesApiClient> {

        @Getter(onMethod_ = @Override)
        private final NodesApiClient object;

        @Override public Class<?> getObjectType() {
            return NodesApiClient.class;
        }
    }
}
