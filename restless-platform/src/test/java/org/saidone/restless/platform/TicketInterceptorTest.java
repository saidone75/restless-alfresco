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

import io.grpc.*;
import lombok.val;
import org.alfresco.repo.security.authentication.AuthenticationUtil;
import org.alfresco.service.cmr.security.AuthenticationService;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.saidone.restless.api.*;
import io.grpc.stub.StreamObserver;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.mockito.Mockito.*;

class TicketInterceptorTest {

    @BeforeAll
    static void initializeAlfrescoAuthentication() throws Exception {
        val auth = new AuthenticationUtil();
        auth.setDefaultAdminUserName("admin");
        auth.setDefaultGuestUserName("guest");
        auth.afterPropertiesSet();
    }

    @Test
    void missingTicketIsRejectedBeforeHandler() {
        val auth = mock(AuthenticationService.class);
        val call = mock(ServerCall.class);
        val handler = mock(ServerCallHandler.class);
        new TicketInterceptor(auth).interceptCall(call, new Metadata(), handler);
        verify(call).close(argThat(s -> s.getCode() == Status.Code.UNAUTHENTICATED), any());
        verifyNoInteractions(auth, handler);
    }

    @Test
    void authenticateIsLetThroughWithoutTicket() {
        val auth = mock(AuthenticationService.class);
        val call = mock(ServerCall.class);
        val handler = mock(ServerCallHandler.class);
        when(call.getMethodDescriptor()).thenReturn((MethodDescriptor) AuthenticationServiceGrpc.getAuthenticateMethod());
        val headers = new Metadata();
        new TicketInterceptor(auth).interceptCall(call, headers, handler);
        verify(handler).startCall(call, headers);
        verify(call, never()).close(any(), any());
        verifyNoInteractions(auth);
    }

    @Test
    void everyOtherMethodStillNeedsTheTicket() {
        val auth = mock(AuthenticationService.class);
        val call = mock(ServerCall.class);
        val handler = mock(ServerCallHandler.class);
        when(call.getMethodDescriptor()).thenReturn((MethodDescriptor) ContentServiceGrpc.getDownloadContentMethod());
        new TicketInterceptor(auth).interceptCall(call, new Metadata(), handler);
        verify(call).close(argThat(s -> s.getCode() == Status.Code.UNAUTHENTICATED), any());
        verifyNoInteractions(auth, handler);
    }

    @Test
    void invalidationUsesOnlyTheValidatedMetadataTicket() {
        val auth = mock(AuthenticationService.class);
        when(auth.getCurrentUserName()).thenReturn("caller");
        doAnswer(invocation -> {
            assertEquals("caller", AuthenticationUtil.getRunAsUser());
            return null;
        }).when(auth).invalidateTicket("presented-ticket");
        val call = mock(ServerCall.class);
        when(call.getMethodDescriptor()).thenReturn((MethodDescriptor) AuthenticationServiceGrpc.getInvalidateTicketMethod());
        val observer = mock(StreamObserver.class);
        val service = new GrpcAuthenticationService(auth);
        val handler = mock(ServerCallHandler.class);
        when(handler.startCall(any(), any())).thenAnswer(invocation -> {
            service.invalidateTicket(TicketRequest.getDefaultInstance(), observer);
            return new ServerCall.Listener<>() {
            };
        });
        val headers = new Metadata();
        headers.put(Metadata.Key.of("alfresco-ticket", Metadata.ASCII_STRING_MARSHALLER), "presented-ticket");

        new TicketInterceptor(auth).interceptCall(call, headers, handler);

        val order = inOrder(auth, observer);
        order.verify(auth).validate("presented-ticket");
        order.verify(auth).invalidateTicket("presented-ticket");
        order.verify(observer).onNext(InvalidateTicketResponse.getDefaultInstance());
        order.verify(observer).onCompleted();
        assertNull(TicketInterceptor.CURRENT_TICKET.get());
        assertNull(AuthenticationUtil.getRunAsUser());
    }

    @Test
    void everyRepositoryServiceRequiresATicket() {
        for (val method : List.of(AuthenticationServiceGrpc.getValidateTicketMethod(), AuthenticationServiceGrpc.getInvalidateTicketMethod(), NodeServiceGrpc.getGetPropertiesMethod(), FileFolderServiceGrpc.getListMethod(), ContentServiceGrpc.getGetReaderMethod(), VersionServiceGrpc.getGetVersionHistoryMethod(), SearchServiceGrpc.getQueryMethod(), DictionaryServiceGrpc.getGetModelMethod())) {
            val auth = mock(AuthenticationService.class);
            val call = mock(ServerCall.class);
            val handler = mock(ServerCallHandler.class);
            when(call.getMethodDescriptor()).thenReturn((MethodDescriptor) method);
            new TicketInterceptor(auth).interceptCall(call, new Metadata(), handler);
            verify(call).close(argThat(status -> status.getCode() == Status.Code.UNAUTHENTICATED), any());
            verifyNoInteractions(auth, handler);
        }
    }
}
