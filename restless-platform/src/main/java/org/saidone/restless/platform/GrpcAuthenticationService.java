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
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import lombok.val;
import org.alfresco.repo.security.authentication.AuthenticationException;
import org.alfresco.repo.security.authentication.AuthenticationUtil;
import org.alfresco.service.cmr.security.AuthenticationService;
import org.saidone.restless.api.AuthenticationServiceGrpc;
import org.saidone.restless.api.LoginRequest;
import org.saidone.restless.api.LoginResponse;
import org.saidone.restless.api.InvalidateTicketResponse;
import org.saidone.restless.api.TicketRequest;

/**
 * Exchanges Alfresco credentials for a ticket and handles validation and revocation of the presented ticket.
 *
 * <p>Credential authentication is the only operation allowed without an existing {@code alfresco-ticket} header. It combines
 * Alfresco authentication and retrieval of the current ticket in one RPC. The previous thread-local
 * authentication is restored on both success and failure; authentication does not remain attached to the gRPC
 * worker thread.
 *
 * <p>Subsequent repository calls must send the returned ticket to {@link TicketInterceptor}.
 *
 * @see AuthenticationService
 */
@Slf4j
@RequiredArgsConstructor
public final class GrpcAuthenticationService extends AuthenticationServiceGrpc.AuthenticationServiceImplBase {

    /**
     * Alfresco authentication service used to validate credentials and obtain tickets.
     */
    private final AuthenticationService authentication;

    /**
     * Authenticates credentials and retrieves the current Alfresco ticket in the same call. Blank credentials
     * yield {@code INVALID_ARGUMENT}, rejected credentials yield {@code UNAUTHENTICATED}, and unexpected
     * failures yield {@code INTERNAL}.
     *
     * <p>No existing ticket is required. The previous thread authentication is restored before the successful
     * response is emitted.
     *
     * @param request required username and password
     * @param observer receives one repository ticket on success, or the corresponding gRPC error
     */
    @Override public void authenticate(LoginRequest request, StreamObserver<LoginResponse> observer) {
        val user = request.getUser();
        val password = request.getPassword();
        if (user.isBlank() || password.isBlank()) {
            observer.onError(Status.INVALID_ARGUMENT.withDescription("user and password are required").asRuntimeException());
            return;
        }
        String ticket;
        AuthenticationUtil.pushAuthentication();
        try {
            // authenticate() returns nothing: the ticket of the authenticated user is read from the current authentication.
            authentication.authenticate(user, password.toCharArray());
            ticket = authentication.getCurrentTicket();
        } catch (AuthenticationException e) {
            log.debug("Login refused for {}", user, e);
            observer.onError(Status.UNAUTHENTICATED.withDescription("Invalid user or password").asRuntimeException());
            return;
        } catch (RuntimeException e) {
            log.error("Login failed for {}", user, e);
            observer.onError(Status.INTERNAL.withDescription("Login failed").asRuntimeException());
            return;
        } finally {
            AuthenticationUtil.popAuthentication();
        }
        observer.onNext(LoginResponse.newBuilder().setTicket(ticket).build());
        observer.onCompleted();
    }

    /**
     * Echoes the ticket already validated by the interceptor for this RPC.
     *
     * @param request empty ticket lifecycle request; the ticket is in gRPC metadata
     * @param observer receives the validated ticket, or {@code UNAUTHENTICATED} if none was accepted
     */
    @Override public void validateTicket(TicketRequest request, StreamObserver<LoginResponse> observer) {
        val ticket = TicketInterceptor.CURRENT_TICKET.get();
        if (ticket == null) {
            observer.onError(Status.UNAUTHENTICATED.asRuntimeException());
            return;
        }
        observer.onNext(LoginResponse.newBuilder().setTicket(ticket).build());
        observer.onCompleted();
    }

    /**
     * Revokes the exact accepted ticket without changing other sessions for the user.
     *
     * @param request empty ticket lifecycle request; the ticket is in gRPC metadata
     * @param observer completes on revocation or receives the mapped authentication error
     */
    @Override public void invalidateTicket(TicketRequest request, StreamObserver<InvalidateTicketResponse> observer) {
        val ticket = TicketInterceptor.CURRENT_TICKET.get();
        val user = TicketInterceptor.USER.get();
        if (ticket == null || user == null) {
            observer.onError(Status.UNAUTHENTICATED.asRuntimeException());
            return;
        }
        try {
            AuthenticationUtil.runAs(() -> {
                authentication.invalidateTicket(ticket);
                return null;
            }, user);
        } catch (AuthenticationException e) {
            observer.onError(Status.NOT_FOUND.withDescription("Alfresco ticket no longer valid").asRuntimeException());
            return;
        }
        observer.onNext(InvalidateTicketResponse.getDefaultInstance());
        observer.onCompleted();
    }
}
