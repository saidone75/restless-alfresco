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

import io.grpc.StatusRuntimeException;
import feign.codec.ErrorDecoder;
import org.saidone.restless.api.ListNavigation;
import lombok.AllArgsConstructor;
import lombok.val;
import org.alfresco.core.model.Association;
import org.alfresco.core.model.AssociationBody;
import org.alfresco.core.model.AssociationEntry;
import org.alfresco.core.model.AssociationInfo;
import org.alfresco.core.model.Node;
import org.alfresco.core.model.NodeAssociation;
import org.alfresco.core.model.NodeAssociationEntry;
import org.alfresco.core.model.NodeAssociationPaging;
import org.alfresco.core.model.NodeAssociationPagingList;
import org.alfresco.core.model.NodeBodyLock;
import org.saidone.restless.api.NodeActionRequest;
import org.saidone.restless.api.LockNodeRequest;
import org.saidone.restless.api.ListNodeAssociationsRequest;
import org.saidone.restless.api.NodeAssociationRequest;
import org.alfresco.core.model.NodeBodyCreate;
import org.alfresco.core.model.NodeBodyUpdate;
import org.alfresco.core.model.NodeBodyCopy;
import org.alfresco.core.model.NodeBodyMove;
import org.saidone.restless.api.CreateNodeRequest;
import org.saidone.restless.api.UpdateNodeRequest;
import org.saidone.restless.api.PermissionUpdate;
import org.saidone.restless.api.NodePermission;
import org.saidone.restless.api.CopyNodeRequest;
import org.saidone.restless.api.MoveNodeRequest;
import org.alfresco.core.model.NodeChildAssociation;
import org.alfresco.core.model.NodeChildAssociationEntry;
import org.alfresco.core.model.NodeChildAssociationPaging;
import org.alfresco.core.model.NodeChildAssociationPagingList;
import org.alfresco.core.model.NodeEntry;
import org.alfresco.core.model.Pagination;
import org.saidone.restless.client.FileFolderServiceClient;
import org.saidone.restless.client.NodeServiceClient;
import org.springframework.http.ResponseEntity;
import org.springframework.core.io.Resource;
import org.saidone.restless.client.ContentServiceClient;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.time.OffsetDateTime;
import java.util.Locale;

import java.util.List;
import java.util.regex.Pattern;
import java.util.function.Supplier;

/**
 * SDK 7.x NodesApi backed by the shared gRPC clients.
 * The caller owns the clients, tickets and channels.
 */
@AllArgsConstructor
public class GrpcNodesApi extends UnsupportedNodesApi {

    private static final Pattern NODE_ID = Pattern.compile("[A-Za-z0-9][A-Za-z0-9_.-]{0,99}|-root-|-my-|-shared-");
    private static final Pattern ASSOCIATION_FILTER = Pattern.compile("assocType\\s*=\\s*'([^']+)'", Pattern.CASE_INSENSITIVE);

    private final NodeServiceClient nodes;
    private final FileFolderServiceClient files;
    private final ContentServiceClient contents;
    private final ErrorDecoder errorDecoder;

    /** Uses the default Feign error mapping. */
    public GrpcNodesApi(NodeServiceClient nodes, FileFolderServiceClient files, ContentServiceClient contents) {
        this(nodes, files, contents, null);
    }

    /** Creates a metadata-only adapter. Supply the content client to enable content operations. */
    public GrpcNodesApi(NodeServiceClient nodes, FileFolderServiceClient files) {
        this(nodes, files, null);
    }

    /**
     * Reads a node with default properties and aspects, or a requested projection.
     *
     * @param nodeId node ID or repository alias
     * @param include optional metadata to expand
     * @param relativePath optional path below the supplied node
     * @param fields optional response field selection
     * @return the node entry with HTTP 200
     */
    @Override public ResponseEntity<NodeEntry> getNode(String nodeId, List<String> include, String relativePath, List<String> fields) {
        val operation = "NodesApi#getNode";
        validateId(nodeId, operation);
        val selected = new SdkNodeSelection(fields, include, true, operation);
        try {
            val node = relativePath == null || relativePath.isEmpty() ? nodes.getNode(nodeId, selected.mask())
                    : nodes.getNode(nodeId, selected.mask(), relativePath);
            if (relativePath != null && !relativePath.isEmpty() && !node.getRelativePathResolved())
                throw SdkErrors.notImplemented(operation);
            return ResponseEntity.ok(new NodeEntry().entry(SdkNodeMapper.map(new Node(), node, selected, true, operation)));
        } catch (StatusRuntimeException e) {
            throw SdkErrors.from(operation, e, errorDecoder);
        }
    }

    /**
     * Lists readable children with basic metadata and optional property or aspect expansion.
     *
     * @param nodeId folder ID or repository alias
     * @param skipCount page offset, default zero
     * @param maxItems page size, default 100
     * @param orderBy optional ascending or descending name order
     * @param where optional supported file or folder predicate
     * @param include optional metadata to expand
     * @param relativePath optional path below the supplied folder
     * @param includeSource whether to include the resolved folder
     * @param fields optional response field selection
     * @return the child page with continuation and total metadata
     */
    @Override public ResponseEntity<NodeChildAssociationPaging> listNodeChildren(String nodeId, Integer skipCount,
            Integer maxItems, List<String> orderBy, String where, List<String> include, String relativePath,
            Boolean includeSource, List<String> fields) {
        val operation = "NodesApi#listNodeChildren";
        validateId(nodeId, operation);
        val selected = new SdkNodeSelection(fields, include, false, operation);
        val navigation = navigation(orderBy, where, relativePath, includeSource, operation);
        val skip = skipCount == null ? 0 : skipCount;
        val maximum = maxItems == null ? 100 : maxItems;
        if (skip < 0 || maximum < 1 || maximum > 1000 || skip > Integer.MAX_VALUE - maximum)
            throw SdkErrors.invalid(operation);
        try {
            val page = navigation == null ? files.list(nodeId, skip, maximum, true, selected.mask())
                    : files.list(nodeId, skip, maximum, true, selected.mask(), navigation);
            if (navigation != null && !page.getNavigationApplied())
                throw SdkErrors.notImplemented(operation);
            val list = new NodeChildAssociationPagingList();
            if (Boolean.TRUE.equals(includeSource)) {
                if (!page.hasSource())
                    throw SdkErrors.notImplemented(operation);
                list.setSource(SdkNodeMapper.map(new Node(), page.getSource(), selected, false, operation));
            }
            for (val node : page.getEntriesList()) {
                val projected = SdkNodeMapper.map(new NodeChildAssociation(), node, selected, false, operation);
                list.addEntriesItem(new NodeChildAssociationEntry().entry(projected));
            }
            if (page.getEntriesCount() == 0)
                list.setEntries(List.of());
            val pagination = new Pagination().count((long) page.getEntriesCount()).skipCount((long) skip)
                    .maxItems((long) maximum).hasMoreItems(page.getHasMoreItems());
            if (page.getTotalItems() >= 0)
                pagination.totalItems(page.getTotalItems());
            list.pagination(pagination);
            return ResponseEntity.ok(new NodeChildAssociationPaging()._list(list));
        } catch (StatusRuntimeException e) {
            throw SdkErrors.from(operation, e, errorDecoder);
        }
    }

    /** Creates a peer association and returns the selected association fields with HTTP 201. */
    @Override public ResponseEntity<AssociationEntry> createAssociation(String nodeId, AssociationBody body, List<String> fields) {
        val operation = "NodesApi#createAssociation";
        validateId(nodeId, operation);
        if (body == null || body.getAssocType() == null || body.getAssocType().isBlank())
            throw SdkErrors.invalid(operation);
        validateId(body.getTargetId(), operation);
        val selected = SdkNodeSelection.tokens(fields, operation);
        try {
            nodes.createAssociation(NodeAssociationRequest.newBuilder().setSourceRef(nodeId)
                    .setTargetRef(body.getTargetId()).setAssociationType(body.getAssocType()).build());
            val association = new Association();
            if (selected.isEmpty() || selected.contains("targetId"))
                association.setTargetId(body.getTargetId());
            if (selected.isEmpty() || selected.contains("assocType"))
                association.setAssocType(body.getAssocType());
            return ResponseEntity.status(201).body(new AssociationEntry().entry(association));
        } catch (StatusRuntimeException e) {
            throw SdkErrors.from(operation, e, errorDecoder);
        }
    }

    /** Deletes the matching peer associations and returns HTTP 204. */
    @Override public ResponseEntity<Void> deleteAssociation(String nodeId, String targetId, String assocType) {
        val operation = "NodesApi#deleteAssociation";
        validateId(nodeId, operation);
        validateId(targetId, operation);
        val request = NodeAssociationRequest.newBuilder().setSourceRef(nodeId).setTargetRef(targetId);
        if (assocType != null)
            request.setAssociationType(assocType);
        try {
            nodes.removeAssociation(request.build());
            return ResponseEntity.noContent().build();
        } catch (StatusRuntimeException e) {
            throw SdkErrors.from(operation, e, errorDecoder);
        }
    }

    /** Lists target nodes linked from the supplied source. */
    @Override public ResponseEntity<NodeAssociationPaging> listTargetAssociations(String nodeId, String where,
            List<String> include, Integer skipCount, Integer maxItems, List<String> fields) {
        return listPeerAssociations(nodeId, where, include, skipCount, maxItems, fields, true);
    }

    /** Lists source nodes linked to the supplied target. */
    @Override public ResponseEntity<NodeAssociationPaging> listSourceAssociations(String nodeId, String where,
            List<String> include, Integer skipCount, Integer maxItems, List<String> fields) {
        return listPeerAssociations(nodeId, where, include, skipCount, maxItems, fields, false);
    }

    private ResponseEntity<NodeAssociationPaging> listPeerAssociations(String nodeId, String where,
            List<String> include, Integer skipCount, Integer maxItems, List<String> fields, boolean outgoing) {
        val operation = outgoing ? "NodesApi#listTargetAssociations" : "NodesApi#listSourceAssociations";
        validateId(nodeId, operation);
        val skip = SdkPaging.skip(skipCount);
        val max = SdkPaging.max(maxItems);
        SdkPaging.validatePage(skip, max, operation);
        val selected = new SdkNodeSelection(fields, include, false, operation);
        val explicitFields = SdkNodeSelection.tokens(fields, operation);
        val includeAssociation = explicitFields.isEmpty() || explicitFields.contains("association");
        val request = ListNodeAssociationsRequest.newBuilder().setNodeRef(nodeId)
                .setAssociationType(associationFilter(where, operation)).setSkipCount(skip)
                .setMaxItems(max).setFields(selected.mask()).build();
        try {
            val page = outgoing ? nodes.getTargetAssocs(request) : nodes.getSourceAssocs(request);
            val entries = page.getEntriesList().stream().map(associated -> {
                val mapped = SdkNodeMapper.map(new NodeAssociation(), associated.getNode(), selected, false, operation);
                if (includeAssociation)
                    mapped.setAssociation(new AssociationInfo().assocType(associated.getAssociationType()));
                return new NodeAssociationEntry().entry(mapped);
            }).toList();
            val pagination = SdkPaging.pagination(skip, max, entries.size(), page.getTotalItems(), page.getHasMoreItems());
            return ResponseEntity.ok(new NodeAssociationPaging()._list(new NodeAssociationPagingList()
                    .entries(entries).pagination(pagination)));
        } catch (StatusRuntimeException e) {
            throw SdkErrors.from(operation, e, errorDecoder);
        }
    }

    private static String associationFilter(String where, String operation) {
        if (where == null)
            return "";
        val expression = where.strip();
        val predicate = expression.startsWith("(") && expression.endsWith(")")
                ? expression.substring(1, expression.length() - 1).strip() : expression;
        val match = ASSOCIATION_FILTER.matcher(predicate);
        if (!match.matches() || match.group(1).isBlank())
            throw SdkErrors.invalid(operation);
        return match.group(1);
    }

    /**
     * Requests deletion once under the configured caller identity.
     *
     * @param nodeId node ID or repository alias
     * @param permanent whether to bypass archiving a live node
     * @return HTTP 204 after deletion
     */
    @Override public ResponseEntity<Void> deleteNode(String nodeId, Boolean permanent) {
        val operation = "NodesApi#deleteNode";
        validateId(nodeId, operation);
        try {
            nodes.deleteNodeOnce(nodeId, Boolean.TRUE.equals(permanent));
            return ResponseEntity.noContent().build();
        } catch (StatusRuntimeException e) {
            throw SdkErrors.from(operation, e, errorDecoder);
        }
    }

    /**
     * Creates a file or folder and returns its projected representation with HTTP 201. Versioning, association and permission options yield 501.
     *
     * @param parentId target folder ID or repository alias
     * @param body node name, type, properties and aspects
     * @param autoRename whether to choose an available name on conflict
     * @param majorVersion unsupported when true
     * @param versioningEnabled reserved for versioning support; pass null
     * @param include optional response metadata
     * @param fields response field selection
     * @return the created node
     */
    @Override public ResponseEntity<NodeEntry> createNode(String parentId, NodeBodyCreate body, Boolean autoRename,
            Boolean majorVersion, Boolean versioningEnabled, List<String> include, List<String> fields) {
        val operation = "NodesApi#createNode";
        validateId(parentId, operation);
        if (body == null || body.getName() == null || body.getName().isBlank() || body.getNodeType() == null || body.getNodeType().isBlank())
            throw SdkErrors.invalid(operation);
        if (Boolean.TRUE.equals(majorVersion) || versioningEnabled != null
                || body.getPermissions() != null || body.getDefinition() != null || body.getRelativePath() != null
                || body.getAssociation() != null || present(body.getSecondaryChildren()) || present(body.getTargets()))
            throw SdkErrors.notImplemented(operation);
        val selected = new SdkNodeSelection(fields, include, true, operation);
        val request = CreateNodeRequest.newBuilder().setParentRef(parentId).setName(body.getName()).setType(body.getNodeType())
                .setAutoRename(Boolean.TRUE.equals(autoRename))
                .putAllProperties(SdkWriteProperties.encode(body.getProperties(), operation)).setFields(selected.mask());
        if (present(body.getAspectNames()))
            request.addAllAspects(body.getAspectNames());
        return mutation(() -> SdkNodeMapper.map(new Node(), files.createProjected(request.build()), selected, true, operation), operation, 201);
    }

    /**
     * Updates the name, type, properties or complete aspect list. A request without changes reads the current node.
     *
     * @param nodeId node ID or repository alias
     * @param body metadata, aspect and direct ACL changes to apply
     * @param include optional response metadata
     * @param fields response field selection
     * @return the resulting node with HTTP 200
     */
    @Override public ResponseEntity<NodeEntry> updateNode(String nodeId, NodeBodyUpdate body, List<String> include, List<String> fields) {
        val operation = "NodesApi#updateNode";
        validateId(nodeId, operation);
        if (body == null || body.getName() != null && body.getName().isBlank()
                || body.getNodeType() != null && body.getNodeType().isBlank())
            throw SdkErrors.invalid(operation);
        val selected = new SdkNodeSelection(fields, include, true, operation);
        val request = UpdateNodeRequest.newBuilder().setNodeRef(nodeId).setFields(selected.mask())
                .putAllProperties(SdkWriteProperties.encode(body.getProperties(), operation));
        if (body.getName() != null)
            request.setName(body.getName());
        if (body.getNodeType() != null)
            request.setType(body.getNodeType());
        if (body.getAspectNames() != null)
            request.setAspectReplacement(org.saidone.restless.api.AspectReplacement.newBuilder().addAllNames(body.getAspectNames()));
        if (body.getPermissions() != null) {
            val bodyPermissions = body.getPermissions();
            val permissions = PermissionUpdate.newBuilder();
            if (bodyPermissions.isIsInheritanceEnabled() != null)
                permissions.setInherit(bodyPermissions.isIsInheritanceEnabled());
            if (bodyPermissions.getLocallySet() != null) {
                permissions.setReplaceLocal(true);
                for (val entry : bodyPermissions.getLocallySet()) {
                    if (entry == null || entry.getAuthorityId() == null || entry.getName() == null)
                        throw SdkErrors.invalid(operation);
                    val status = entry.getAccessStatus() == null ? "ALLOWED" : entry.getAccessStatus().name();
                    permissions.addEntries(NodePermission.newBuilder().setAuthority(entry.getAuthorityId())
                            .setName(entry.getName()).setStatus(status));
                }
            }
            if (permissions.hasInherit() || permissions.getReplaceLocal())
                request.setPermissions(permissions);
        }
        if (request.hasPermissions())
            return mutation(() -> SdkNodeMapper.map(new Node(), nodes.updateNodePermissions(request.build()), selected, true, operation), operation, 200);
        if (request.getName().isEmpty() && request.getType().isEmpty() && request.getPropertiesCount() == 0
                && !request.hasAspectReplacement())
            return getNode(nodeId, include, null, fields);
        return mutation(() -> SdkNodeMapper.map(new Node(), nodes.updateNodeProjected(request.build()), selected, true, operation), operation, 200);
    }

    /**
     * Copies a node to another folder and returns the projected copy with HTTP 201.
     *
     * @param nodeId source node ID or repository alias
     * @param body destination folder and optional copy name
     * @param include optional response metadata
     * @param fields response field selection
     * @return the copied node
     */
    @Override public ResponseEntity<NodeEntry> copyNode(String nodeId, NodeBodyCopy body, List<String> include, List<String> fields) {
        val operation = "NodesApi#copyNode";
        validateId(nodeId, operation);
        if (body == null)
            throw SdkErrors.invalid(operation);
        validateId(body.getTargetParentId(), operation);
        val selected = new SdkNodeSelection(fields, include, true, operation);
        val request = CopyNodeRequest.newBuilder().setNodeRef(nodeId).setTargetParentRef(body.getTargetParentId()).setFields(selected.mask());
        if (body.getName() != null)
            request.setName(body.getName());
        return mutation(() -> SdkNodeMapper.map(new Node(), files.copyProjected(request.build()), selected, true, operation), operation, 201);
    }

    /**
     * Moves a node and optionally renames it in the same mutation.
     *
     * @param nodeId source node ID or repository alias
     * @param body destination folder and optional new name
     * @param include optional response metadata
     * @param fields response field selection
     * @return the moved node with HTTP 200
     */
    @Override public ResponseEntity<NodeEntry> moveNode(String nodeId, NodeBodyMove body, List<String> include, List<String> fields) {
        val operation = "NodesApi#moveNode";
        validateId(nodeId, operation);
        if (body == null)
            throw SdkErrors.invalid(operation);
        validateId(body.getTargetParentId(), operation);
        val selected = new SdkNodeSelection(fields, include, true, operation);
        val request = MoveNodeRequest.newBuilder().setNodeRef(nodeId).setTargetParentRef(body.getTargetParentId()).setFields(selected.mask());
        if (body.getName() != null)
            request.setName(body.getName());
        return mutation(() -> SdkNodeMapper.map(new Node(), files.moveProjected(request.build()), selected, true, operation), operation, 200);
    }

    /**
     * Acquires a repository lock with the requested type, lifetime and expiration.
     *
     * @param nodeId node to lock
     * @param body lock options
     * @param include optional response metadata
     * @param fields response field selection
     * @return the resulting node with HTTP 200
     */
    @Override public ResponseEntity<NodeEntry> lockNode(String nodeId, NodeBodyLock body, List<String> include, List<String> fields) {
        val operation = "NodesApi#lockNode";
        validateId(nodeId, operation);
        if (body == null || body.getTimeToExpire() != null && body.getTimeToExpire() < 0)
            throw SdkErrors.invalid(operation);
        val selection = new SdkNodeSelection(fields, include, true, operation);
        val request = LockNodeRequest.newBuilder().setNodeRef(nodeId).setFields(selection.mask())
                .setFull(body.getType() == NodeBodyLock.TypeEnum.FULL)
                .setEphemeral(body.getLifetime() == NodeBodyLock.LifetimeEnum.EPHEMERAL);
        if (body.getTimeToExpire() != null)
            request.setTimeToExpire(body.getTimeToExpire());
        return mutation(() -> SdkNodeMapper.map(new Node(), nodes.lockNode(request.build()), selection, true, operation), operation, 200);
    }

    /**
     * Releases the repository lock if the caller is allowed to unlock it.
     *
     * @param nodeId node to unlock
     * @param include optional response metadata
     * @param fields response field selection
     * @return the unlocked node with HTTP 200
     */
    @Override public ResponseEntity<NodeEntry> unlockNode(String nodeId, List<String> include, List<String> fields) {
        return nodeAction(nodeId, include, fields, "NodesApi#unlockNode", nodes::unlockNode);
    }

    /**
     * Checks out a document through Alfresco's repository checkout service.
     *
     * @param nodeId document to check out
     * @param include optional working-copy metadata
     * @param fields response field selection
     * @return the working copy with HTTP 200
     */
    @Override public ResponseEntity<NodeEntry> checkoutNode(String nodeId, List<String> include, List<String> fields) {
        return nodeAction(nodeId, include, fields, "NodesApi#checkoutNode", nodes::checkoutNode);
    }

    /**
     * Cancels a checkout without checking in working-copy changes.
     *
     * @param nodeId working-copy ID
     * @param include optional response metadata
     * @param fields response field selection
     * @return the original document with HTTP 200
     */
    @Override public ResponseEntity<NodeEntry> cancelCheckoutNode(String nodeId, List<String> include, List<String> fields) {
        return nodeAction(nodeId, include, fields, "NodesApi#cancelCheckoutNode", nodes::cancelCheckoutNode);
    }

    private ResponseEntity<NodeEntry> nodeAction(String nodeId, List<String> include, List<String> fields,
            String operation, java.util.function.Function<NodeActionRequest, org.saidone.restless.api.Node> action) {
        validateId(nodeId, operation);
        val selection = new SdkNodeSelection(fields, include, true, operation);
        val request = NodeActionRequest.newBuilder().setNodeRef(nodeId).setFields(selection.mask()).build();
        return mutation(() -> SdkNodeMapper.map(new Node(), action.apply(request), selection, true, operation), operation, 200);
    }

    private ResponseEntity<NodeEntry> mutation(Supplier<Node> call, String operation, int status) {
        try {
            return ResponseEntity.status(status).body(new NodeEntry().entry(call.get()));
        } catch (StatusRuntimeException e) {
            throw SdkErrors.from(operation, e, errorDecoder);
        }
    }

    private static boolean present(List<?> values) {
        return values != null && !values.isEmpty();
    }

    /** Returns a single-use resource. The caller must close its input stream. */
    @Override public ResponseEntity<Resource> getNodeContent(String nodeId, Boolean attachment, OffsetDateTime ifModifiedSince, String range) {
        val operation = "NodesApi#getNodeContent";
        validateId(nodeId, operation);
        if (contents == null)
            throw SdkErrors.notImplemented(operation);
        try {
            val selected = new SdkNodeSelection(List.of("name"), null, true, operation);
            val snapshot = nodes.getNode(nodeId, selected.mask());
            val download = contents.openDownload(nodeId, range == null ? null : SdkContentRange.parse(range));
            return SdkContentDownload.response(download, snapshot.getName(), attachment, ifModifiedSince, range, operation, errorDecoder);
        } catch (StatusRuntimeException e) {
            throw SdkErrors.from(operation, e, errorDecoder);
        } catch (IOException e) {
            throw new UncheckedIOException("Cannot close SDK download", e);
        }
    }

    /** Replaces content through gRPC streaming. The SDK signature supplies an existing byte array. */
    @Override public ResponseEntity<NodeEntry> updateNodeContent(String nodeId, byte[] body, Boolean majorVersion,
            String comment, String name, List<String> include, List<String> fields) {
        val operation = "NodesApi#updateNodeContent";
        validateId(nodeId, operation);
        if (contents == null || Boolean.TRUE.equals(majorVersion) || comment != null || name != null)
            throw SdkErrors.notImplemented(operation);
        if (body == null)
            throw SdkErrors.invalid(operation);
        val selected = new SdkNodeSelection(fields, include, true, operation);
        try {
            val node = contents.replaceContent(nodeId, "", "", new ByteArrayInputStream(body), selected.mask());
            return ResponseEntity.ok(new NodeEntry().entry(SdkNodeMapper.map(new Node(), node, selected, true, operation)));
        } catch (StatusRuntimeException e) {
            throw SdkErrors.from(operation, e, errorDecoder);
        }
    }


    private static void validateId(String id, String operation) {
        if (id == null || !NODE_ID.matcher(id).matches())
            throw SdkErrors.invalid(operation);
    }

    private static ListNavigation navigation(List<String> orderBy, String where, String relativePath, Boolean includeSource, String operation) {
        val options = ListNavigation.newBuilder();
        if (orderBy != null && !orderBy.isEmpty()) {
            if (orderBy.size() != 1 || orderBy.get(0) == null)
                throw SdkErrors.notImplemented(operation);
            switch (orderBy.get(0).strip().toLowerCase(Locale.ROOT)) {
                case "name", "name asc" -> {
                }
                case "name desc" -> options.setDescending(true);
                default ->
                    throw SdkErrors.notImplemented(operation);
            }
        }
        if (where != null) {
            val filter = where.replaceAll("\s+", "");
            switch (filter) {
                case "(isFile=true)", "(isFolder=false)" -> options.setKind(ListNavigation.Kind.FILES);
                case "(isFolder=true)", "(isFile=false)" -> options.setKind(ListNavigation.Kind.FOLDERS);
                default ->
                    throw SdkErrors.notImplemented(operation);
            }
        }
        if (relativePath != null)
            options.setRelativePath(relativePath);
        options.setIncludeSource(Boolean.TRUE.equals(includeSource));
        val navigation = options.build();
        return navigation.equals(ListNavigation.getDefaultInstance()) ? null : navigation;
    }
}
