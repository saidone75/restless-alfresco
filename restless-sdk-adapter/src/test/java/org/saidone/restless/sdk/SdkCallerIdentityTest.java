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
import io.grpc.Context;
import io.grpc.Contexts;
import io.grpc.ManagedChannel;
import io.grpc.Metadata;
import io.grpc.ServerCall;
import io.grpc.ServerCallHandler;
import io.grpc.ServerInterceptor;
import io.grpc.Status;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import io.grpc.stub.StreamObserver;
import org.alfresco.core.handler.NodesApiClient;
import org.alfresco.core.handler.PeopleApiClient;
import org.alfresco.core.model.NodeBodyCreate;
import org.alfresco.core.model.NodeBodyUpdate;
import org.alfresco.core.model.PermissionsBody;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.saidone.restless.api.*;
import org.saidone.restless.client.AlfrescoGrpcChannels;
import org.saidone.restless.client.AuthenticationServiceClient;
import org.saidone.restless.client.FileFolderServiceClient;
import org.saidone.restless.client.NodeServiceClient;
import org.saidone.restless.client.PersonServiceClient;

import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

class SdkCallerIdentityTest {
    private static final Duration DEADLINE = Duration.ofSeconds(15);

    @Test
    void sdkCallersOnTheSameChannelDoNotShareTickets() throws Exception {
        var ticketOwners = new ConcurrentHashMap<String, String>();
        var ticketHeader = Metadata.Key.of("alfresco-ticket", Metadata.ASCII_STRING_MARSHALLER);
        Context.Key<String> incomingTicket = Context.key("ticket");
        var name = InProcessServerBuilder.generateName();
        var server = InProcessServerBuilder.forName(name).directExecutor().intercept(new ServerInterceptor() {
            @Override public <Q, R> ServerCall.Listener<Q> interceptCall(ServerCall<Q, R> call, Metadata headers,
                    ServerCallHandler<Q, R> next) {
                return Contexts.interceptCall(Context.current().withValue(incomingTicket, headers.get(ticketHeader) == null ? "" : headers.get(ticketHeader)), call, headers, next);
            }
        }).addService(new AuthenticationServiceGrpc.AuthenticationServiceImplBase() {
            @Override public void authenticate(LoginRequest request, StreamObserver<LoginResponse> observer) {
                String ticket = UUID.randomUUID().toString();
                ticketOwners.put(ticket, request.getUser());
                succeed(observer, LoginResponse.newBuilder().setTicket(ticket).build());
            }

            @Override public void invalidateTicket(TicketRequest request, StreamObserver<InvalidateTicketResponse> observer) {
                ticketOwners.remove(incomingTicket.get());
                succeed(observer, InvalidateTicketResponse.getDefaultInstance());
            }
        }).addService(new PersonServiceGrpc.PersonServiceImplBase() {
            @Override public void getPerson(GetPersonRequest request, StreamObserver<PersonInfo> observer) {
                String owner = ticketOwners.get(incomingTicket.get());
                if (owner == null) observer.onError(Status.UNAUTHENTICATED.asRuntimeException());
                else succeed(observer, PersonInfo.newBuilder().setId(owner).build());
            }
        }).addService(new NodeServiceGrpc.NodeServiceImplBase() {
            @Override public void getNode(GetNodeRequest request, StreamObserver<Node> observer) {
                String owner = ticketOwners.get(incomingTicket.get());
                if (owner == null) observer.onError(Status.UNAUTHENTICATED.asRuntimeException());
                else if (!request.getNodeRef().equals("private-" + owner)) observer.onError(Status.PERMISSION_DENIED.asRuntimeException());
                else succeed(observer, Node.newBuilder().setNodeRef(request.getNodeRef()).build());
            }
        }).build().start();
        var channel = InProcessChannelBuilder.forName(name).directExecutor().build();
        try {
            verifyRevocation(caller(channel, "alice", "fixture", "private-alice"),
                    caller(channel, "bob", "fixture", "private-bob"), false);
        } finally {
            channel.shutdownNow();
            server.shutdownNow();
        }
    }

    private static <T> void succeed(StreamObserver<T> observer, T response) {
        observer.onNext(response);
        observer.onCompleted();
    }

    @Test
    @EnabledIfEnvironmentVariable(named = "RESTLESS_IDENTITY_IT", matches = "true")
    void concurrentSdkCallersRetainIdentityAndPermissionsAfterTicketRevocation() throws Exception {
        String host = System.getenv().getOrDefault("RESTLESS_IDENTITY_HOST", "localhost");
        int port = Integer.parseInt(System.getenv().getOrDefault("RESTLESS_IDENTITY_PORT", "9090"));
        String ca = System.getenv("RESTLESS_IDENTITY_CA");
        ManagedChannel channel = ca == null ? AlfrescoGrpcChannels.plaintext(host, port)
                : AlfrescoGrpcChannels.create(host, port, ca, "");
        try {
            verifyRevocation(caller(channel, "A"), caller(channel, "B"), false);
        } finally {
            channel.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
        }
    }

    @Test
    @EnabledIfEnvironmentVariable(named = "RESTLESS_IDENTITY_SMOKE", matches = "true")
    void localAcsAdministratorAndRegularUserRetainDistinctPermissions() throws Exception {
        String ca = required("RESTLESS_IDENTITY_CA");
        var channel = AlfrescoGrpcChannels.create("localhost", 9090, ca, "");
        try {
            var regular = caller(channel, required("RESTLESS_IDENTITY_USER_A"), required("RESTLESS_IDENTITY_PASSWORD_A"), null);
            var admin = caller(channel, required("RESTLESS_IDENTITY_USER_B"), required("RESTLESS_IDENTITY_PASSWORD_B"), null);
            String regularNode = createFixture(regular, "-my-");
            try {
                String adminNode = createFixture(admin, "-root-");
                try {
                    admin.nodes().updateNode(adminNode, new NodeBodyUpdate()
                            .permissions(new PermissionsBody().isInheritanceEnabled(false)), null, List.of("id"));
                    verifyRevocation(regular.withNode(regularNode), admin.withNode(adminNode), true);
                } finally {
                    admin.nodes().deleteNode(adminNode, true);
                }
            } finally {
                regular.nodes().deleteNode(regularNode, true);
            }
        } finally {
            channel.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
        }
    }

    private static String createFixture(Caller caller, String parent) {
        return caller.nodes().createNode(parent,
                new NodeBodyCreate().name("identity-test-" + UUID.randomUUID()).nodeType("cm:folder"),
                null, null, null, null, List.of("id")).getBody().getEntry().getId();
    }

    private static void verifyRevocation(Caller a, Caller b, boolean adminCanReadBoth) throws Exception {
        assertNotEquals(a.user(), b.user());
        assertNotEquals(a.privateNode(), b.privateNode());
        exerciseConcurrently(a, b, adminCanReadBoth);

        String revoked = a.tickets().ticket();
        String unaffected = b.tickets().ticket();
        assertFalse(revoked.equals(unaffected), "Callers must have distinct tickets");
        a.tickets().invalidateTicket(revoked);
        exerciseConcurrently(a, b, adminCanReadBoth);
        assertFalse(revoked.equals(a.tickets().ticket()), "Caller A must renew the revoked ticket");
        assertTrue(unaffected.equals(b.tickets().ticket()), "Caller B must keep its ticket");
    }

    private static void exerciseConcurrently(Caller a, Caller b, boolean adminCanReadBoth) throws Exception {
        var pool = Executors.newFixedThreadPool(2);
        var start = new CountDownLatch(1);
        try {
            var first = pool.submit(() -> verifyCaller(start, a, b.privateNode(), false));
            var second = pool.submit(() -> verifyCaller(start, b, a.privateNode(), adminCanReadBoth));
            start.countDown();
            first.get(60, TimeUnit.SECONDS);
            second.get(60, TimeUnit.SECONDS);
        } finally {
            pool.shutdownNow();
        }
    }

    private static Void verifyCaller(CountDownLatch start, Caller caller, String otherNode, boolean canReadOther) throws InterruptedException {
        assertTrue(start.await(5, TimeUnit.SECONDS));
        for (int i = 0; i < 3; i++) {
            var person = caller.people().getPerson("-me-", List.of("id"));
            assertEquals(caller.user(), person.getBody().getEntry().getId());
            var node = caller.nodes().getNode(caller.privateNode(), null, null, List.of("id"));
            assertEquals(caller.privateNode(), node.getBody().getEntry().getId());
            if (canReadOther) {
                var other = caller.nodes().getNode(otherNode, null, null, List.of("id"));
                assertEquals(otherNode, other.getBody().getEntry().getId());
            } else {
                for (String field : List.of("id", "name")) {
                    var denied = assertThrows(FeignException.class,
                            () -> caller.nodes().getNode(otherNode, null, null, List.of(field)));
                    assertTrue(denied.status() == 403 || denied.status() == 404,
                            () -> "Expected repository permission denial, got " + denied.status());
                }
            }
        }
        return null;
    }

    private static Caller caller(ManagedChannel channel, String suffix) {
        return caller(channel, required("RESTLESS_IDENTITY_USER_" + suffix),
                required("RESTLESS_IDENTITY_PASSWORD_" + suffix), required("RESTLESS_IDENTITY_NODE_" + suffix));
    }

    private static Caller caller(ManagedChannel channel, String user, String password, String node) {
        var tickets = new AuthenticationServiceClient(channel, user, password, DEADLINE);
        var nodes = new GrpcNodesApi(new NodeServiceClient(channel, tickets, DEADLINE),
                new FileFolderServiceClient(channel, tickets, DEADLINE));
        var people = new GrpcPeopleApi(new PersonServiceClient(channel, tickets, DEADLINE));
        return new Caller(user, node, tickets, nodes, people);
    }

    private static String required(String name) {
        String value = System.getenv(name);
        assertTrue(value != null && !value.isBlank(), () -> "Missing " + name);
        return value;
    }

    private record Caller(String user, String privateNode, AuthenticationServiceClient tickets,
                          NodesApiClient nodes, PeopleApiClient people) {
        Caller withNode(String node) {
            return new Caller(user, node, tickets, nodes, people);
        }
    }
}
