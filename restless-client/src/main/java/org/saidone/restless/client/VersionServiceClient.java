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

import io.grpc.*;
import org.saidone.restless.api.*;
import org.saidone.restless.api.VersionServiceGrpc.VersionServiceBlockingStub;

import java.time.Duration;

/**
 * Client of the platform's version service. Frozen version references can be read through ContentServiceClient.
 *
 * <p>Each call sends the shared provider's Alfresco ticket and a per-call deadline. Reads retry once
 * after UNAUTHENTICATED if the provider supplies a different ticket. The caller owns the channel and should
 * share one TicketProvider across service clients.
 */
public class VersionServiceClient {

    private final VersionServiceBlockingStub stub;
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
    public VersionServiceClient(Channel channel, TicketProvider tickets, Duration deadline) {
        this(VersionServiceGrpc.newBlockingStub(channel), tickets, deadline);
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
    public VersionServiceClient(VersionServiceBlockingStub stub, TicketProvider tickets, Duration deadline) {
        this.stub = stub;
        this.support = new ClientCallSupport(tickets, deadline);
    }

    /**
     * Version history of a document, newest first; empty when it is not versionable. Pass the version_ref of a
     * version to {@link ContentServiceClient#getReader} or {@link ContentServiceClient#downloadContent} to read
     * that version.
     *
     * @param nodeRef node reference, bare workspace ID or supported repository alias
     * @return the version history, empty when the node has no versions
     */
    public ListVersionsResponse getVersionHistory(String nodeRef) {
        return support.call(stub, s -> s.getVersionHistory(ListVersionsRequest.newBuilder().setNodeRef(nodeRef).build()));
    }
    /** Gets a version by label within the history of the specified document. */
    public VersionInfo getVersion(GetVersionRequest request) {
        return support.call(stub, authenticated -> authenticated.getVersion(request));
    }

    /** Reads one projected page of a document's version history. */
    public VersionPage listVersionPage(ListVersionPageRequest request) {
        return support.call(stub, authenticated -> authenticated.listVersionPage(request));
    }

    /** Deletes a version by label with a single submission. */
    public void deleteVersion(DeleteVersionRequest request) {
        support.callOnce(stub, authenticated -> authenticated.deleteVersion(request));
    }

    /** Promotes a version by label and returns the new head without resubmitting the mutation on failure. */
    public VersionInfo revertVersion(RevertVersionRequest request) {
        return support.callOnce(stub, authenticated -> authenticated.revertVersion(request));
    }
}
