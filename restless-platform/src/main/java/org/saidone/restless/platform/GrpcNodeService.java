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
import org.alfresco.repo.lock.mem.Lifetime;
import org.alfresco.service.ServiceRegistry;
import org.alfresco.service.cmr.lock.LockType;
import org.alfresco.service.cmr.repository.AssociationExistsException;
import org.alfresco.service.cmr.repository.NodeRef;
import org.alfresco.service.cmr.repository.NodeService;
import org.alfresco.service.cmr.security.AccessStatus;
import org.alfresco.service.cmr.security.PermissionService;
import org.alfresco.service.namespace.NamespaceService;
import org.alfresco.service.namespace.NamespaceException;
import org.alfresco.service.namespace.QName;
import org.alfresco.service.namespace.RegexQNamePattern;
import org.saidone.restless.api.*;

import java.util.List;
import java.util.Map;
import java.util.function.UnaryOperator;

/**
 * Exposes node metadata and aspect operations through gRPC.
 *
 * <p>Primitive operations follow Alfresco's node service. {@link #getNode} returns a complete snapshot and
 * {@link #updateNode} applies a composite update in one transaction; these two methods are remote convenience
 * extensions. Property and aspect names accept prefix notation or expanded qualified names.
 *
 * <p>Reads run in read-only transactions; mutations run in retryable read-write transactions as the user
 * established by {@link TicketInterceptor}. Successful unary calls emit one result after the transaction
 * finishes. Failures are reported through the observer using the status mappings described in the package
 * documentation.
 *
 * @see NodeService
 */
public final class GrpcNodeService extends NodeServiceGrpc.NodeServiceImplBase {

    /** Creates a typed peer association from the source node to the target node. */
    @Override public void createAssociation(NodeAssociationRequest request, StreamObserver<PeerAssociation> observer) {
        support.write(observer, () -> {
            val source = support.ref(request.getSourceRef());
            val target = support.ref(request.getTargetRef());
            val type = associationType(request.getAssociationType());
            try {
                services.getNodeService().createAssociation(source, target, type);
            } catch (AssociationExistsException e) {
                throw Status.ALREADY_EXISTS.withDescription("The peer association already exists").asRuntimeException();
            }
            return PeerAssociation.newBuilder().setTargetRef(target.toString())
                    .setAssociationType(type.toPrefixString(services.getNamespaceService())).build();
        });
    }

    /** Removes associations between the two nodes, optionally restricted to one association type. */
    @Override public void removeAssociation(NodeAssociationRequest request, StreamObserver<RemoveAssociationResponse> observer) {
        support.write(observer, () -> {
            val source = support.ref(request.getSourceRef());
            val target = support.ref(request.getTargetRef());
            val nodes = services.getNodeService();
            val type = request.getAssociationType().isEmpty() ? RegexQNamePattern.MATCH_ALL : associationType(request.getAssociationType());
            boolean found = false;
            for (val association : nodes.getTargetAssocs(source, type)) {
                if (!target.equals(association.getTargetRef()))
                    continue;
                nodes.removeAssociation(source, target, association.getTypeQName());
                found = true;
            }
            if (!found)
                throw Status.NOT_FOUND.withDescription("No matching peer association").asRuntimeException();
            return RemoveAssociationResponse.getDefaultInstance();
        });
    }

    /** Lists the readable target nodes of outgoing peer associations in repository order. */
    @Override public void getTargetAssocs(ListNodeAssociationsRequest request, StreamObserver<NodeAssociationPage> observer) {
        support.execute(observer, () -> listPeerAssociations(request, true));
    }

    /** Lists the readable source nodes of incoming peer associations in repository order. */
    @Override public void getSourceAssocs(ListNodeAssociationsRequest request, StreamObserver<NodeAssociationPage> observer) {
        support.execute(observer, () -> listPeerAssociations(request, false));
    }

    private NodeAssociationPage listPeerAssociations(ListNodeAssociationsRequest request, boolean outgoing) {
        val skip = request.getSkipCount();
        val max = GrpcServiceSupport.pageSize(skip, request.getMaxItems());
        val ref = support.ref(request.getNodeRef());
        val nodes = services.getNodeService();
        val type = request.getAssociationType().isEmpty() ? RegexQNamePattern.MATCH_ALL : associationType(request.getAssociationType());
        val associations = outgoing ? nodes.getTargetAssocs(ref, type) : nodes.getSourceAssocs(ref, type);
        val fields = NodeFields.from(request.hasFields() ? request.getFields() : null);
        val namespaces = services.getNamespaceService();
        val page = NodeAssociationPage.newBuilder();
        int total = 0;
        for (val association : associations) {
            val associationType = association.getTypeQName();
            if (NamespaceService.SYSTEM_MODEL_1_0_URI.equals(associationType.getNamespaceURI()))
                continue;
            val index = total++;
            if (index >= skip && index < skip + max) {
                val peer = outgoing ? association.getTargetRef() : association.getSourceRef();
                page.addEntries(AssociatedNode.newBuilder().setNode(mapper.map(peer, fields))
                        .setAssociationType(associationType.toPrefixString(namespaces)));
            }
        }
        return page.setTotalItems(total).setHasMoreItems(total > skip + max).build();
    }

    private QName associationType(String name) {
        if (name.isBlank())
            throw new IllegalArgumentException("Missing association type");
        val namespaces = services.getNamespaceService();
        QName type;
        try {
            type = name.startsWith("{") ? QName.createQName(name) : QName.createQName(name, namespaces);
        } catch (NamespaceException | IllegalArgumentException e) {
            throw new IllegalArgumentException("Invalid association type", e);
        }
        if (NamespaceService.SYSTEM_MODEL_1_0_URI.equals(type.getNamespaceURI())
                || services.getDictionaryService().getAssociation(type) == null)
            throw new IllegalArgumentException("Unknown or invalid association type");
        return type;
    }

    /**
     * Applies a repository lock and maps the resulting node in the write transaction.
     *
     * @param request node reference, lock type, expiration and field selection
     * @param observer receives the locked node or the mapped repository failure
     */
    @Override public void lockNode(LockNodeRequest request, StreamObserver<Node> observer) {
        support.write(observer, () -> {
            val fields = NodeFields.writeResponse(request.hasFields() ? request.getFields() : null);
            val ref = support.ref(request.getNodeRef());
            val type = services.getNodeService().getType(ref);
            if (!services.getDictionaryService().isSubClass(type, ContentModel.TYPE_CONTENT)
                    || request.getTimeToExpire() < 0)
                throw new IllegalArgumentException("Expected a content node and a non-negative lock duration");
            val lockType = request.getFull() ? LockType.READ_ONLY_LOCK : LockType.WRITE_LOCK;
            val lifetime = request.getEphemeral() ? Lifetime.EPHEMERAL : Lifetime.PERSISTENT;
            services.getLockService().lock(ref, lockType, request.getTimeToExpire(), lifetime);
            return mapper.map(ref, fields);
        });
    }

    /**
     * Releases a lock using the authenticated caller's repository permissions.
     *
     * @param request node reference and field selection
     * @param observer receives the unlocked node or the mapped repository failure
     */
    @Override public void unlockNode(NodeActionRequest request, StreamObserver<Node> observer) {
        applyNodeAction(request, observer, ref -> {
            val locks = services.getLockService();
            if (!locks.isLocked(ref))
                throw Status.FAILED_PRECONDITION.withDescription("Node is not locked").asRuntimeException();
            locks.unlock(ref);
            return ref;
        });
    }

    /**
     * Creates a working copy with the repository checkout service.
     *
     * @param request document reference and working-copy field selection
     * @param observer receives the working copy or the mapped repository failure
     */
    @Override public void checkoutNode(NodeActionRequest request, StreamObserver<Node> observer) {
        applyNodeAction(request, observer, ref -> services.getCheckOutCheckInService().checkout(ref));
    }

    /**
     * Cancels checkout and maps the original document.
     *
     * @param request working-copy reference and original-document field selection
     * @param observer receives the original node or the mapped repository failure
     */
    @Override public void cancelCheckoutNode(NodeActionRequest request, StreamObserver<Node> observer) {
        applyNodeAction(request, observer, ref -> services.getCheckOutCheckInService().cancelCheckout(ref));
    }

    private void applyNodeAction(NodeActionRequest request, StreamObserver<Node> observer, UnaryOperator<NodeRef> action) {
        support.write(observer, () -> {
            val fields = NodeFields.writeResponse(request.hasFields() ? request.getFields() : null);
            val result = action.apply(support.ref(request.getNodeRef()));
            return mapper.map(result, fields);
        });
    }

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
     * Validated repository mutation helper used inside write transactions.
     */
    private final NodeWriter writer;

    /**
     * Creates the adapter and its repository helpers without starting repository work.
     *
     * @param services Alfresco service registry; repository work uses its secured services
     */
    public GrpcNodeService(ServiceRegistry services) {
        this.services = services;
        this.support = new GrpcServiceSupport(services);
        this.mapper = new NodeMapper(services);
        this.writer = new NodeWriter(services);
    }

    /**
     * Reads the node property map, preserving scalar types, nulls and collection cardinality. Content values
     * contain metadata only.
     *
     * @param request node reference to inspect
     * @param observer receives one property map keyed by expanded qualified names, or a gRPC error
     */
    @Override public void getProperties(NodeRefRequest request, StreamObserver<NodeProperties> observer) {
        support.execute(observer, () -> {
            val response = NodeProperties.newBuilder();
            services.getNodeService().getProperties(support.ref(request.getNodeRef())).forEach((name, value) -> response.putProperties(name.toString(), NodeMapper.property(value)));
            return response.build();
        });
    }

    /**
     * Merges writable metadata into a node without replacing unrelated properties. Empty input is a no-op.
     * Property value kinds and explicit cardinality must match the repository dictionary.
     *
     * @param request node reference and scalar or list-valued properties to merge
     * @param observer receives one updated node snapshot, or a gRPC error
     */
    @Override public void addProperties(AddPropertiesRequest request, StreamObserver<Node> observer) {
        support.write(observer, () -> {
            val ref = support.ref(request.getNodeRef());
            if (!request.getPropertiesMap().isEmpty()) {
                writer.update(ref, "", "", request.getPropertiesMap(), List.of(), List.of());
            }
            return mapper.map(ref);
        });
    }

    /**
     * Reads the node type as an expanded qualified name.
     *
     * @param request node reference to inspect
     * @param observer receives one qualified type name, or a gRPC error
     */
    @Override public void getType(NodeRefRequest request, StreamObserver<NodeType> observer) {
        support.execute(observer, () -> NodeType.newBuilder().setType(services.getNodeService().getType(support.ref(request.getNodeRef())).toString()).build());
    }

    /**
     * Changes a node to a known document or folder type. The new type must remain in the same document/folder
     * category; blank type names are invalid.
     *
     * @param request node reference and required type name in prefix or expanded form
     * @param observer receives one updated node snapshot, or a gRPC error
     */
    @Override public void setType(SetTypeRequest request, StreamObserver<Node> observer) {
        support.write(observer, () -> {
            if (request.getType().isBlank())
                throw new IllegalArgumentException("type is required");
            return mapper.map(writer.update(support.ref(request.getNodeRef()), "", request.getType(), Map.of()));
        });
    }

    /**
     * Lists the aspects currently applied to the node, sorted by expanded qualified name.
     *
     * @param request node reference to inspect
     * @param observer receives one ordered list of aspect names, or a gRPC error
     */
    @Override public void getAspects(NodeRefRequest request, StreamObserver<NodeAspects> observer) {
        support.execute(observer, () -> {
            val response = NodeAspects.newBuilder();
            services.getNodeService().getAspects(support.ref(request.getNodeRef())).stream().map(Object::toString).sorted().forEach(response::addAspects);
            return response.build();
        });
    }

    /**
     * Adds a known non-system aspect and merges any supplied properties in one transaction. An already present
     * aspect is left in place and supplied properties are still applied.
     *
     * @param request node reference, aspect name and optional scalar or list-valued properties
     * @param observer receives one updated node snapshot, or a gRPC error
     */
    @Override public void addAspect(AddAspectRequest request, StreamObserver<Node> observer) {
        support.write(observer, () -> mapper.map(writer.update(support.ref(request.getNodeRef()), "", "", request.getPropertiesMap(), List.of(request.getAspect()), List.of())));
    }

    /**
     * Removes a known non-system aspect if present. An absent aspect is ignored; Alfresco enforces model
     * constraints and aspect removal effects.
     *
     * @param request node reference and aspect name to remove
     * @param observer receives one updated node snapshot, or a gRPC error
     */
    @Override public void removeAspect(RemoveAspectRequest request, StreamObserver<Node> observer) {
        support.write(observer, () -> mapper.map(writer.update(support.ref(request.getNodeRef()), "", "", Map.of(), List.of(), List.of(request.getAspect()))));
    }

    /**
     * Deletes a node through Alfresco, normally moving it to the archive store. Company Home, Shared Files and
     * the calling user's home folder are explicitly protected and rejected as invalid arguments.
     *
     * @param request node reference to delete
     * @param observer receives one empty acknowledgement after the write succeeds, or a gRPC error
     */
    @Override public void deleteNode(DeleteNodeRequest request, StreamObserver<DeleteNodeResponse> observer) {
        support.write(observer, () -> {
            writer.delete(support.ref(request.getNodeRef()), request.getPermanent());
            return DeleteNodeResponse.getDefaultInstance();
        });
    }

    /**
     * Returns a complete core snapshot by default, or an explicitly selected subset. Optional enriched
     * metadata is requested separately through the metadata field mask. Core fields combine name, type,
     * aspects, properties and a readable primary parent. This convenience extension is not a single native Alfresco node-service operation.
     *
     * @param request node reference to inspect
     * @param observer receives one snapshot; an unreadable or absent parent is omitted, or a gRPC error
     */
    @Override public void getNode(GetNodeRequest request, StreamObserver<Node> observer) {
        support.execute(observer, () -> {
            val ref = support.ref(request.getNodeRef(), request.getRelativePath());
            if (services.getPermissionService().hasPermission(ref, PermissionService.READ) != AccessStatus.ALLOWED)
                throw Status.PERMISSION_DENIED.asRuntimeException();
            val node = mapper.map(ref, request.hasFields() ? NodeFields.from(request.getFields()) : NodeFields.FULL);
            return request.getRelativePath().isEmpty() ? node : node.toBuilder().setRelativePathResolved(true).build();
        });
    }

    /**
     * Atomically renames a node, changes its type, adds/removes aspects and merges metadata. Empty name/type
     * fields preserve their current values. At least one change is required; document/folder category changes
     * are rejected.
     *
     * @param request node reference and requested name, type, property and aspect changes
     * @param observer receives one snapshot of the updated node, or a gRPC error
     */
    @Override public void updateNode(UpdateNodeRequest request, StreamObserver<Node> observer) {
        updateNodeProjected(request, observer);
    }

    /** Applies the mutation and projects its result in the same transaction. */
    @Override public void updateNodeProjected(UpdateNodeRequest request, StreamObserver<Node> observer) {
        support.write(observer, () -> {
            if (request.hasPermissions())
                throw Status.INVALID_ARGUMENT.withDescription("Use UpdateNodePermissions for ACL updates").asRuntimeException();
            val fields = NodeFields.writeResponse(request.hasFields() ? request.getFields() : null);
            return mapper.map(writer.update(support.ref(request.getNodeRef()), request.getName(), request.getType(), request.getPropertiesMap(), request.getAddAspectsList(), request.getRemoveAspectsList(),
                    request.hasAspectReplacement() ? request.getAspectReplacement().getNamesList() : null), fields);
        });
    }
    /** Updates local permissions, inheritance and any accompanying metadata changes atomically. */
    @Override public void updateNodePermissions(UpdateNodeRequest request, StreamObserver<Node> observer) {
        support.write(observer, () -> {
            if (!request.hasPermissions())
                throw Status.INVALID_ARGUMENT.asRuntimeException();
            val fields = NodeFields.writeResponse(request.hasFields() ? request.getFields() : null);
            val ref = support.ref(request.getNodeRef());
            if (!request.getName().isEmpty() || !request.getType().isEmpty() || request.getPropertiesCount() != 0
                    || request.getAddAspectsCount() != 0 || request.getRemoveAspectsCount() != 0 || request.hasAspectReplacement())
                writer.update(ref, request.getName(), request.getType(), request.getPropertiesMap(), request.getAddAspectsList(),
                        request.getRemoveAspectsList(), request.hasAspectReplacement() ? request.getAspectReplacement().getNamesList() : null);
            writer.updatePermissions(ref, request.getPermissions());
            return mapper.map(ref, fields);
        });
    }
}
