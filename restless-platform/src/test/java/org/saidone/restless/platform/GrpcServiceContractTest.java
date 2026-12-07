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

import io.grpc.BindableService;
import io.grpc.MethodDescriptor;
import lombok.val;
import org.alfresco.repo.node.archive.NodeArchiveService;
import org.alfresco.rest.api.Groups;
import org.alfresco.rest.api.People;
import org.alfresco.service.ServiceRegistry;
import org.alfresco.service.cmr.security.AuthenticationService;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.Mockito.mock;

class GrpcServiceContractTest {

    @Test
    void serviceBoundariesAndMethodNamesFollowAlfresco() {
        val services = mock(ServiceRegistry.class);
        val expected = Map.of("NodeService", Set.of("LockNode", "UnlockNode", "CheckoutNode", "CancelCheckoutNode", "GetProperties", "AddProperties", "GetType", "SetType", "GetAspects", "AddAspect", "RemoveAspect", "DeleteNode", "CreateAssociation", "RemoveAssociation", "GetTargetAssocs", "GetSourceAssocs", "GetNode", "UpdateNode", "UpdateNodeProjected", "UpdateNodePermissions"), "FileFolderService", Set.of("List", "Create", "Move", "Copy", "CreateProjected", "MoveProjected", "CopyProjected"), "ContentService", Set.of("GetReader", "GetWriter", "DownloadContent", "UploadContent", "ReplaceContent"), "VersionService", Set.of("GetVersionHistory", "GetVersion", "ListVersionPage", "DeleteVersion", "RevertVersion"), "SearchService", Set.of("Query"), "DictionaryService", Set.of("GetAllModels", "GetModel"), "NodeArchiveService", Set.of("GetArchivedNode", "RestoreArchivedNode", "ListArchivedNodes", "PurgeArchivedNode", "PurgeAllArchivedNodes"), "PersonService", Set.of("GetPerson"), "GroupService", Set.of("GetGroupsByPersonId"), "AuthenticationService", Set.of("Authenticate", "ValidateTicket", "InvalidateTicket"));
        for (val service : List.<BindableService>of(new GrpcNodeService(services), new GrpcNodeArchiveService(services, mock(NodeArchiveService.class)),new GrpcFileFolderService(services), new GrpcContentService(services), new GrpcVersionService(services), new GrpcSearchService(services), new GrpcDictionaryService(services), new GrpcPersonService(services, mock(People.class)), new GrpcGroupService(services, mock(Groups.class)), new GrpcAuthenticationService(mock(AuthenticationService.class)))) {
            val descriptor = service.bindService().getServiceDescriptor();
            val name = descriptor.getName().substring("protoalf.v1.".length());
            val methods = descriptor.getMethods().stream().map(MethodDescriptor::getBareMethodName).collect(Collectors.toSet());
            assertEquals(expected.get(name), methods, name);
        }
    }
}
