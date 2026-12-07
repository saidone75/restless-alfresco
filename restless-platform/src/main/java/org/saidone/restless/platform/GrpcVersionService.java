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
import io.grpc.stub.StreamObserver;
import lombok.val;
import org.alfresco.model.ContentModel;
import org.alfresco.repo.version.VersionModel;
import org.alfresco.service.ServiceRegistry;
import org.alfresco.service.cmr.security.AccessStatus;
import org.alfresco.service.cmr.security.PermissionService;
import org.alfresco.service.cmr.version.VersionService;
import org.alfresco.service.cmr.version.Version;
import org.alfresco.service.cmr.version.VersionType;
import org.saidone.restless.api.*;

import java.io.Serializable;
import java.util.HashMap;

/**
 * Exposes Alfresco document version histories through gRPC.
 *
 * <p>Each history entry contains its version label, kind, modification metadata and frozen node snapshot. The
 * frozen node reference can be passed to {@link GrpcContentService#getReader} or {@link
 * GrpcContentService#downloadContent} to retrieve that version's content. Frozen snapshots omit a primary
 * parent because they do not belong to the live node hierarchy.
 *
 * <p>Operations use the calling user's permissions. History reads are read-only and mutations run in a
 * single write transaction.
 *
 * @see VersionService
 */
public final class GrpcVersionService extends VersionServiceGrpc.VersionServiceImplBase {

    /**
     * Repository services used under the caller's transaction and authentication context.
     */
    private final ServiceRegistry services;

    /**
     * Shared caller-context, transaction, reference-resolution and error-mapping helper.
     */
    private final GrpcServiceSupport support;

    /**
     * Converter from repository state to transport-safe node snapshots.
     */
    private final NodeMapper mapper;

    /**
     * Creates the adapter and its repository helpers without starting repository work.
     *
     * @param services Alfresco service registry; repository work uses its secured services
     */
    public GrpcVersionService(ServiceRegistry services) {
        this.services = services;
        this.support = new GrpcServiceSupport(services);
        this.mapper = new NodeMapper(services);
    }

    /**
     * Reads version history in the order returned by Alfresco, normally newest first. Nodes without a history
     * return an empty list. Each entry includes a frozen snapshot whose reference can be used by the content
     * service to read that version.
     *
     * @param request document reference whose version history is required
     * @param observer receives one list of version descriptions and frozen snapshots, or a gRPC error
     */
    @Override public void getVersionHistory(ListVersionsRequest request, StreamObserver<ListVersionsResponse> observer) {
        support.execute(observer, () -> {
            val response = ListVersionsResponse.newBuilder();
            val history = services.getVersionService().getVersionHistory(support.ref(request.getNodeRef()));
            if (history != null)
                for (val version : history.getAllVersions()) response.addVersions(version(version));
            return response.build();
        });
    }

    /**
     * Maps one repository version to its transport description, preserving optional modification metadata and
     * omitting the live primary parent.
     *
     * @param version repository version with a frozen-state node
     * @return the version label, kind, frozen snapshot and available modification metadata
     */
    private VersionInfo version(Version version) {
        return version(version, null);
    }

    /** Returns one version for the requested document and label. */
    @Override public void getVersion(GetVersionRequest request, StreamObserver<VersionInfo> observer) {
        support.execute(observer, () -> {
            val entry = findVersion(request.getNodeRef(), request.getVersionLabel());
            return version(entry, NodeFields.from(request.hasFields() ? request.getFields() : null));
        });
    }

    /** Pages the native history before reading and projecting frozen nodes. */
    @Override public void listVersionPage(ListVersionPageRequest request, StreamObserver<VersionPage> observer) {
        support.execute(observer, () -> {
            val fields = NodeFields.from(request.hasFields() ? request.getFields() : null);
            val skip = request.getSkipCount();
            val max = GrpcServiceSupport.pageSize(skip, request.getMaxItems());
            val history = services.getVersionService().getVersionHistory(support.ref(request.getNodeRef()));
            if (history == null)
                return VersionPage.getDefaultInstance();
            val versions = history.getAllVersions();
            val page = VersionPage.newBuilder().setTotalItems(versions.size()).setHasMoreItems(skip + max < versions.size());
            versions.stream().skip(skip).limit(max).forEach(entry -> page.addVersions(version(entry, fields)));
            return page.build();
        });
    }

    /** Deletes one historical version. Alfresco must retain at least one version of the node. */
    @Override public void deleteVersion(DeleteVersionRequest request, StreamObserver<DeleteVersionResponse> observer) {
        support.write(observer, () -> {
            val entry = findVersion(request.getNodeRef(), request.getVersionLabel());
            val nodeRef = entry.getVersionedNodeRef();
            if (services.getPermissionService().hasPermission(nodeRef, PermissionService.DELETE) != AccessStatus.ALLOWED)
                throw Status.PERMISSION_DENIED.asRuntimeException();
            services.getVersionService().deleteVersion(nodeRef, entry);
            if (services.getNodeService().getProperty(nodeRef, ContentModel.PROP_VERSION_LABEL) == null)
                throw Status.FAILED_PRECONDITION.withDescription("Cannot delete the last remaining version").asRuntimeException();
            return DeleteVersionResponse.getDefaultInstance();
        });
    }

    /** Promotes the selected snapshot to a new head version using Alfresco's REST checkout/checkin sequence. */
    @Override public void revertVersion(RevertVersionRequest request, StreamObserver<VersionInfo> observer) {
        support.write(observer, () -> {
            val fields = NodeFields.from(request.hasFields() ? request.getFields() : null);
            val entry = findVersion(request.getNodeRef(), request.getVersionLabel());
            val versionService = services.getVersionService();
            val checkout = services.getCheckOutCheckInService();
            val versionedNode = entry.getVersionedNodeRef();
            val nodeRef = services.getNodeService().hasAspect(versionedNode, ContentModel.ASPECT_WORKING_COPY)
                    ? checkout.cancelCheckout(versionedNode) : versionedNode;
            val properties = new HashMap<String, Serializable>();
            properties.put(VersionModel.PROP_VERSION_TYPE, request.getMajorVersion() ? VersionType.MAJOR : VersionType.MINOR);
            if (request.hasComment())
                properties.put(VersionModel.PROP_DESCRIPTION, request.getComment());
            versionService.revert(nodeRef, entry, false);
            val workingCopy = checkout.checkout(nodeRef);
            checkout.checkin(workingCopy, properties);
            return version(versionService.getVersionHistory(nodeRef).getHeadVersion(), fields);
        });
    }

    private Version findVersion(String nodeRef, String label) {
        if (label.isBlank())
            throw Status.INVALID_ARGUMENT.asRuntimeException();
        val history = services.getVersionService().getVersionHistory(support.ref(nodeRef));
        if (history != null)
            for (val entry : history.getAllVersions())
                if (label.equals(entry.getVersionLabel()))
                    return entry;
        throw Status.NOT_FOUND.asRuntimeException();
    }

    private VersionInfo version(Version version, NodeFields fields) {
        val frozen = version.getFrozenStateNodeRef();
        val info = VersionInfo.newBuilder().setLabel(version.getVersionLabel()).setVersionRef(frozen.toString()).setMajor(version.getVersionType() == VersionType.MAJOR).setNode(fields == null ? mapper.mapVersion(frozen) : mapper.mapVersion(frozen, fields));
        if (version.getDescription() != null)
            info.setDescription(version.getDescription());
        if (version.getFrozenModifiedDate() != null)
            info.setModifiedMillis(version.getFrozenModifiedDate().getTime());
        if (version.getFrozenModifier() != null)
            info.setModifier(version.getFrozenModifier());
        return info.build();
    }
}
