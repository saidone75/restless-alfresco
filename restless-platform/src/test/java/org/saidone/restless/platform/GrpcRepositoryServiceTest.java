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

import com.google.protobuf.FieldMask;

import com.google.protobuf.ByteString;
import io.grpc.*;
import io.grpc.stub.StreamObserver;
import io.grpc.stub.ServerCallStreamObserver;
import lombok.val;
import org.alfresco.model.ContentModel;
import org.alfresco.query.PagingRequest;
import org.alfresco.query.PagingResults;
import org.alfresco.repo.nodelocator.NodeLocatorService;
import org.alfresco.repo.search.impl.parsers.FTSQueryException;
import org.alfresco.repo.security.authentication.AuthenticationUtil;
import org.alfresco.repo.security.permissions.AccessDeniedException;
import org.alfresco.repo.transaction.RetryingTransactionHelper;
import org.alfresco.service.ServiceRegistry;
import org.alfresco.service.cmr.dictionary.AspectDefinition;
import org.alfresco.service.cmr.dictionary.DataTypeDefinition;
import org.alfresco.service.cmr.dictionary.DictionaryService;
import org.alfresco.service.cmr.dictionary.PropertyDefinition;
import org.alfresco.service.cmr.dictionary.TypeDefinition;
import org.alfresco.service.cmr.lock.NodeLockedException;
import org.alfresco.service.cmr.model.FileExistsException;
import org.alfresco.service.cmr.model.FileFolderService;
import org.alfresco.service.cmr.model.FileInfo;
import org.alfresco.service.cmr.repository.AssociationRef;
import org.alfresco.service.cmr.repository.ChildAssociationRef;
import org.alfresco.service.cmr.repository.ContentData;
import org.alfresco.service.cmr.repository.ContentService;
import org.alfresco.service.cmr.repository.ContentWriter;
import org.alfresco.service.cmr.repository.NodeRef;
import org.alfresco.service.cmr.repository.NodeService;
import org.alfresco.service.cmr.search.ResultSet;
import org.alfresco.service.cmr.search.SearchParameters;
import org.alfresco.service.cmr.search.SearchService;
import org.alfresco.service.cmr.security.AccessStatus;
import org.alfresco.service.cmr.security.PermissionService;
import org.alfresco.service.namespace.NamespaceService;
import org.alfresco.service.namespace.QName;
import org.alfresco.service.namespace.RegexQNamePattern;
import org.alfresco.service.transaction.TransactionService;
import org.alfresco.util.Pair;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.saidone.restless.api.*;

import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import org.alfresco.service.cmr.search.ResultSetRow;

import java.util.ArrayList;
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class GrpcRepositoryServiceTest {

    @BeforeAll
    static void initializeAuthentication() throws Exception {
        val util = new AuthenticationUtil();
        util.setDefaultAdminUserName("admin");
        util.setDefaultGuestUserName("guest");
        util.afterPropertiesSet();
    }

    @AfterEach
    void clearAuthentication() {
        AuthenticationUtil.clearCurrentSecurityContext();
    }

    static class Result<T> implements StreamObserver<T> {

        T value;

        Throwable error;

        boolean complete;

        public void onNext(T v) {
            value = v;
        }

        public void onError(Throwable t) {
            error = t;
        }

        public void onCompleted() {
            complete = true;
        }
    }

    @Test
    void peerAssociationPagesSkipSystemTypesAndRemovalOnlyAffectsTheSpecifiedTarget() {
        val services = repository(null);
        val namespaces = mock(NamespaceService.class);
        when(services.getNamespaceService()).thenReturn(namespaces);
        when(namespaces.getPrefixes(NamespaceService.CONTENT_MODEL_1_0_URI)).thenReturn(List.of("cm"));
        val nodes = services.getNodeService();
        val source = new NodeRef("workspace://SpacesStore/source");
        val target = new NodeRef("workspace://SpacesStore/target");
        val other = new NodeRef("workspace://SpacesStore/other");
        val references = QName.createQName(NamespaceService.CONTENT_MODEL_1_0_URI, "references");
        val parts = QName.createQName(NamespaceService.CONTENT_MODEL_1_0_URI, "parts");
        val hidden = QName.createQName(NamespaceService.SYSTEM_MODEL_1_0_URI, "hidden");
        when(nodes.getTargetAssocs(source, RegexQNamePattern.MATCH_ALL)).thenReturn(List.of(
                new AssociationRef(source, hidden, other),
                new AssociationRef(source, references, target),
                new AssociationRef(source, parts, target),
                new AssociationRef(source, references, other)));
        val service = new GrpcNodeService(services);
        val context = Context.current().withValue(TicketInterceptor.USER, "writer");
        val page = new Result<NodeAssociationPage>();
        val request = ListNodeAssociationsRequest.newBuilder().setNodeRef("source").setSkipCount(1)
                .setMaxItems(1).setFields(FieldMask.getDefaultInstance()).build();
        context.run(() -> service.getTargetAssocs(request, page));
        assertNull(page.error);
        assertEquals(3L, page.value.getTotalItems());
        assertTrue(page.value.getHasMoreItems());
        assertEquals("cm:parts", page.value.getEntries(0).getAssociationType());
        assertEquals(target.toString(), page.value.getEntries(0).getNode().getNodeRef());

        val removed = new Result<RemoveAssociationResponse>();
        val removal = NodeAssociationRequest.newBuilder().setSourceRef("source").setTargetRef("target").build();
        context.run(() -> service.removeAssociation(removal, removed));
        assertNull(removed.error);
        assertTrue(removed.complete);
        verify(nodes).removeAssociation(source, target, references);
        verify(nodes).removeAssociation(source, target, parts);
        verify(nodes, never()).removeAssociation(eq(source), eq(other), any(QName.class));
    }

    @Test
    void anonymousRequestNeverTouchesRepository() {
        val services = mock(ServiceRegistry.class);
        val result = new Result<Node>();
        new GrpcNodeService(services).getNode(GetNodeRequest.getDefaultInstance(), result);
        assertEquals(Status.Code.UNAUTHENTICATED, Status.fromThrowable(result.error).getCode());
        verify(services, never()).getTransactionService();
    }

    @Test
    void permissionFailureDoesNotExposeDetailsOrSendNode() {
        val services = mock(ServiceRegistry.class);
        val tx = mock(TransactionService.class);
        val helper = mock(RetryingTransactionHelper.class);
        when(services.getTransactionService()).thenReturn(tx);
        when(tx.getRetryingTransactionHelper()).thenReturn(helper);
        when(helper.doInTransaction(any(RetryingTransactionHelper.RetryingTransactionCallback.class), eq(true))).thenAnswer(invocation -> {
            assertEquals("reader", AuthenticationUtil.getRunAsUser());
            throw new AccessDeniedException("private internal detail");
        });
        val result = new Result<Node>();
        Context.current().withValue(TicketInterceptor.USER, "reader").run(() -> new GrpcNodeService(services).getNode(GetNodeRequest.newBuilder().setNodeRef("workspace://SpacesStore/00000000-0000-0000-0000-000000000001").build(), result));
        assertEquals(Status.Code.PERMISSION_DENIED, Status.fromThrowable(result.error).getCode());
        assertNull(Status.fromThrowable(result.error).getDescription());
        assertNull(result.value);
        assertFalse(result.complete);
        assertNull(AuthenticationUtil.getFullyAuthenticatedUser());
    }

    @Test
    void contentMetadataNeverExposesContentStoreUrl() {
        val content = new ContentData("store://secret/location", "application/pdf", 42, "UTF-8");
        val value = NodeMapper.value(content);
        assertEquals(42, value.getContentValue().getSize());
        assertFalse(value.toString().contains("secret"));
    }

    @Test
    void propertyTypesArePreserved() {
        assertEquals(123L, NodeMapper.value(123L).getIntegerValue());
        assertEquals(true, NodeMapper.value(true).getBooleanValue());
        assertEquals(123L, NodeMapper.value(new Date(123)).getTimestampMillis());
        assertEquals("{urn:test}x", NodeMapper.value(QName.createQName("urn:test", "x")).getQnameValue());
    }

    private static final NodeRef COMPANY_HOME = new NodeRef("workspace://SpacesStore/company-home");

    /**
     * Repository mocks: transactions run the callback, every node exists unless listed as missing.
     */
    private static ServiceRegistry repository(NodeLocatorService locator) {
        val services = mock(ServiceRegistry.class);
        val tx = mock(TransactionService.class);
        val helper = mock(RetryingTransactionHelper.class);
        val nodes = mock(NodeService.class);
        when(services.getTransactionService()).thenReturn(tx);
        when(tx.getRetryingTransactionHelper()).thenReturn(helper);
        when(helper.doInTransaction(any(RetryingTransactionHelper.RetryingTransactionCallback.class), anyBoolean())).thenAnswer(invocation -> ((RetryingTransactionHelper.RetryingTransactionCallback<?>) invocation.getArgument(0)).execute());
        when(services.getNodeService()).thenReturn(nodes);
        when(services.getNodeLocatorService()).thenReturn(locator);
        when(nodes.exists(any(NodeRef.class))).thenReturn(true);
        when(nodes.getType(any(NodeRef.class))).thenReturn(ContentModel.TYPE_FOLDER);
        when(nodes.getProperties(any(NodeRef.class))).thenReturn(Map.of());
        when(nodes.getAspects(any(NodeRef.class))).thenReturn(Set.of());
        val permissions = mock(PermissionService.class);
        when(permissions.hasPermission(any(NodeRef.class), eq(PermissionService.READ))).thenReturn(AccessStatus.ALLOWED);
        when(services.getPermissionService()).thenReturn(permissions);
        return services;
    }

    @Test
    void identityProjectionChecksNodeReadPermissionForTheCaller() {
        val services = repository(mock(NodeLocatorService.class));
        val ref = new NodeRef("workspace://SpacesStore/private");
        when(services.getPermissionService().hasPermission(ref, PermissionService.READ)).thenAnswer(call -> {
            assertEquals("reader", AuthenticationUtil.getRunAsUser());
            return AccessStatus.DENIED;
        });
        val result = new Result<Node>();
        val request = GetNodeRequest.newBuilder().setNodeRef(ref.getId())
                .setFields(FieldMask.getDefaultInstance()).build();
        Context.current().withValue(TicketInterceptor.USER, "reader")
                .run(() -> new GrpcNodeService(services).getNode(request, result));
        assertEquals(Status.Code.PERMISSION_DENIED, Status.fromThrowable(result.error).getCode());
        assertNull(result.value);
        verify(services.getNodeService(), never()).getProperties(ref);
    }

    private static Result<Node> getNode(ServiceRegistry services, String nodeRef) {
        val result = new Result<Node>();
        Context.current().withValue(TicketInterceptor.USER, "reader").run(() -> new GrpcNodeService(services).getNode(GetNodeRequest.newBuilder().setNodeRef(nodeRef).build(), result));
        return result;
    }

    @Test
    void aliasesAreResolvedAsTheCallingUser() {
        val locator = mock(NodeLocatorService.class);
        when(locator.getNode(eq("companyhome"), isNull(), isNull())).thenAnswer(invocation -> {
            assertEquals("reader", AuthenticationUtil.getRunAsUser());
            return COMPANY_HOME;
        });
        val result = getNode(repository(locator), "-root-");
        assertNull(result.error);
        assertEquals(COMPANY_HOME.toString(), result.value.getNodeRef());
    }

    @Test
    void everyAliasMapsToANodeLocator() {
        assertEquals(Map.of("-root-", "companyhome", "-my-", "userhome", "-shared-", "sharedhome"), GrpcServiceSupport.ALIASES);
    }

    @Test
    void aliasWithoutANodeIsNotFound() {
        val locator = mock(NodeLocatorService.class);
        val result = getNode(repository(locator), "-my-");
        assertEquals(Status.Code.NOT_FOUND, Status.fromThrowable(result.error).getCode());
        assertEquals("No node for alias -my-", Status.fromThrowable(result.error).getDescription());
    }

    @Test
    void bareNodeIdDefaultsToSpacesStore() {
        val result = getNode(repository(mock(NodeLocatorService.class)), "6188c572-ca86-4827-88c5-72ca86982759");
        assertNull(result.error);
        assertEquals("workspace://SpacesStore/6188c572-ca86-4827-88c5-72ca86982759", result.value.getNodeRef());
    }

    @Test
    void unknownAliasesAndMalformedValuesAreRejected() {
        val services = repository(mock(NodeLocatorService.class));
        for (val value : new String[] { "", "-unknown-", "../etc", "a b" }) {
            val status = Status.fromThrowable(getNode(services, value).error);
            assertEquals(Status.Code.INVALID_ARGUMENT, status.getCode(), value);
            assertTrue(status.getDescription().contains("-root-, -my-, -shared-"), value);
        }
    }

    private static Result<SearchResponse> search(ServiceRegistry services, SearchRequest request) {
        val result = new Result<SearchResponse>();
        Context.current().withValue(TicketInterceptor.USER, "reader").run(() -> new GrpcSearchService(services).query(request, result));
        return result;
    }

    @Test
    void projectedSearchKeepsPagingAndDeletedNodeFilteringWithoutMappingFullNodes() {
        val services = repository(mock(NodeLocatorService.class));
        val searchService = mock(SearchService.class);
        val results = mock(ResultSet.class);
        val live = new NodeRef("workspace://SpacesStore/live");
        val deleted = new NodeRef("workspace://SpacesStore/deleted");
        when(services.getSearchService()).thenReturn(searchService);
        when(searchService.query(any(SearchParameters.class))).thenReturn(results);
        when(results.getNodeRefs()).thenReturn(List.of(live, deleted));
        when(results.hasMore()).thenReturn(true);
        when(results.getNumberFound()).thenReturn(42L);
        when(services.getNodeService().exists(deleted)).thenReturn(false);
        when(services.getNodeService().getProperties(live)).thenReturn(Map.of(ContentModel.PROP_NAME, "live.txt", ContentModel.PROP_TITLE, "Title"));
        when(services.getNodeService().getAspects(live)).thenReturn(Set.of(ContentModel.ASPECT_TITLED));
        val result = search(services, SearchRequest.newBuilder().setQuery("x").setFields(FieldMask.getDefaultInstance()).build());
        assertNull(result.error);
        assertEquals(List.of(Node.newBuilder().setNodeRef(live.toString()).build()), result.value.getEntriesList());
        assertEquals(42, result.value.getTotalItems());
        assertTrue(result.value.getHasMoreItems());
        verify(services.getNodeService(), never()).getProperties(any());
        verify(services.getNodeService(), never()).getType(any());
        verify(services.getNodeService(), never()).getAspects(any());
        verify(results).close();
        val full = getNode(services, live.toString());
        assertNull(full.error);
        assertEquals("live.txt", full.value.getName());
        assertEquals(ContentModel.TYPE_FOLDER.toString(), full.value.getType());
        assertEquals(2, full.value.getPropertiesCount());
        assertEquals(List.of(ContentModel.ASPECT_TITLED.toString()), full.value.getAspectsList());
    }

    @Test
    void searchScoresStayAlignedWhenTheIndexContainsDeletedNodes() {
        val services = repository(mock(NodeLocatorService.class));
        val searchService = mock(SearchService.class);
        val results = mock(ResultSet.class);
        val stale = mock(ResultSetRow.class);
        val live = mock(ResultSetRow.class);
        val deleted = new NodeRef("workspace://SpacesStore/deleted");
        val existing = new NodeRef("workspace://SpacesStore/live");
        when(services.getSearchService()).thenReturn(searchService);
        when(searchService.query(any(SearchParameters.class))).thenReturn(results);
        when(results.iterator()).thenReturn(List.of(stale, live).iterator());
        when(stale.getNodeRef()).thenReturn(deleted);
        when(live.getNodeRef()).thenReturn(existing);
        when(live.getScore()).thenReturn(0.75f);
        when(services.getNodeService().exists(deleted)).thenReturn(false);

        val result = search(services, SearchRequest.newBuilder().setQuery("x")
                .setFields(FieldMask.getDefaultInstance()).setIncludeScores(true).build());

        assertNull(result.error);
        assertEquals(List.of(Node.newBuilder().setNodeRef(existing.toString()).build()), result.value.getEntriesList());
        assertEquals(List.of(0.75f), result.value.getScoresList());
        verify(results).close();
    }

    @Test
    void invalidProjectionIsRejectedBeforeSearchOrListing() {
        val services = repository(mock(NodeLocatorService.class));
        val fields = FieldMask.newBuilder().addPaths("properties.cm:name").build();
        val search = search(services, SearchRequest.newBuilder().setQuery("x").setFields(fields).build());
        assertEquals(Status.Code.INVALID_ARGUMENT, Status.fromThrowable(search.error).getCode());
        val listing = new Result<ListChildrenResponse>();
        Context.current().withValue(TicketInterceptor.USER, "reader").run(() -> new GrpcFileFolderService(services).list(ListChildrenRequest.newBuilder().setNodeRef(COMPANY_HOME.toString()).setFields(fields).build(), listing));
        assertEquals(Status.Code.INVALID_ARGUMENT, Status.fromThrowable(listing.error).getCode());
        verify(services, never()).getSearchService();
        verify(services, never()).getFileFolderService();
    }

    @SuppressWarnings("unchecked")
    @Test
    void projectedListingKeepsSecuredListingAndCountSelectionIndependent() {
        val services = repository(mock(NodeLocatorService.class));
        val files = mock(FileFolderService.class);
        val page = mock(PagingResults.class);
        val file = mock(FileInfo.class);
        when(services.getFileFolderService()).thenReturn(files);
        when(files.list(any(NodeRef.class), eq(true), eq(true), isNull(), isNull(), anyList(), any(PagingRequest.class))).thenReturn(page);
        when(page.getPage()).thenReturn(List.of(file));
        when(page.hasMoreItems()).thenReturn(true);
        when(file.getNodeRef()).thenReturn(COMPANY_HOME);
        when(file.getType()).thenReturn(ContentModel.TYPE_FOLDER);
        when(file.getProperties()).thenReturn(Map.of(ContentModel.PROP_NAME, "folder"));
        val result = new Result<ListChildrenResponse>();
        val fields = FieldMask.newBuilder().addPaths("name").addPaths("type").build();
        Context.current().withValue(TicketInterceptor.USER, "reader").run(() -> new GrpcFileFolderService(services).list(ListChildrenRequest.newBuilder().setNodeRef(COMPANY_HOME.toString()).setCountTotal(false).setFields(fields).build(), result));
        assertNull(result.error);
        assertEquals(Node.newBuilder().setNodeRef(COMPANY_HOME.toString()).setName("folder").setType(ContentModel.TYPE_FOLDER.toString()).build(), result.value.getEntries(0));
        assertTrue(result.value.getHasMoreItems());
        assertEquals(-1, result.value.getTotalItems());
        verify(page, never()).getTotalResultCount();
        verify(services.getNodeService(), never()).getAspects(any());
        verify(services.getNodeService(), never()).getPrimaryParent(any());
    }

    @Test
    void searchRunsTheQueryAndSkipsNodesDeletedSinceIndexing() {
        val services = repository(mock(NodeLocatorService.class));
        val searchService = mock(SearchService.class);
        val results = mock(ResultSet.class);
        val live = new NodeRef("workspace://SpacesStore/live");
        val deleted = new NodeRef("workspace://SpacesStore/deleted");
        when(services.getSearchService()).thenReturn(searchService);
        when(searchService.query(any(SearchParameters.class))).thenReturn(results);
        when(results.getNodeRefs()).thenReturn(List.of(live, deleted));
        when(results.hasMore()).thenReturn(true);
        when(results.getNumberFound()).thenReturn(42L);
        when(services.getNodeService().exists(deleted)).thenReturn(false);
        val result = search(services, SearchRequest.newBuilder().setQuery("cm:name:budget*").setSkipCount(10).setMaxItems(5).build());
        assertNull(result.error);
        assertEquals(List.of(live.toString()), result.value.getEntriesList().stream().map(Node::getNodeRef).collect(Collectors.toList()));
        assertTrue(result.value.getHasMoreItems());
        assertEquals(42L, result.value.getTotalItems());
        val captor = ArgumentCaptor.forClass(SearchParameters.class);
        verify(searchService).query(captor.capture());
        assertEquals("fts-alfresco", captor.getValue().getLanguage());
        assertEquals("cm:name:budget*", captor.getValue().getQuery());
        assertEquals(10, captor.getValue().getSkipCount());
        assertEquals(5, captor.getValue().getMaxItems());
        verify(results).close();
    }

    @Test
    void invalidSearchRequestsAreRejectedBeforeQuerying() {
        val services = repository(mock(NodeLocatorService.class));
        val searchService = mock(SearchService.class);
        when(services.getSearchService()).thenReturn(searchService);
        for (val request : List.of(SearchRequest.newBuilder().setQuery(" ").build(), SearchRequest.newBuilder().setQuery("x".repeat(GrpcSearchService.MAX_QUERY_LENGTH + 1)).build(), SearchRequest.newBuilder().setQuery("x").setLanguage("lucene").build(), SearchRequest.newBuilder().setQuery("x").setMaxItems(1001).build())) {
            assertEquals(Status.Code.INVALID_ARGUMENT, Status.fromThrowable(search(services, request).error).getCode(), request.toString());
        }
        verifyNoInteractions(searchService);
    }

    @Test
    void queryParseErrorsAreReportedAsInvalidArgument() {
        val services = repository(mock(NodeLocatorService.class));
        val searchService = mock(SearchService.class);
        when(services.getSearchService()).thenReturn(searchService);
        when(searchService.query(any(SearchParameters.class))).thenThrow(new FTSQueryException("bad token"));
        val status = Status.fromThrowable(search(services, SearchRequest.newBuilder().setQuery("cm:name:(").build()).error);
        assertEquals(Status.Code.INVALID_ARGUMENT, status.getCode());
        assertTrue(status.getDescription().startsWith("Invalid afts query: "), status.getDescription());
    }

    private static ServiceRegistry searchable(SearchService searchService) {
        val services = repository(mock(NodeLocatorService.class));
        val namespaces = mock(NamespaceService.class);
        val dictionary = mock(DictionaryService.class);
        val results = mock(ResultSet.class);
        when(services.getSearchService()).thenReturn(searchService);
        when(services.getNamespaceService()).thenReturn(namespaces);
        when(services.getDictionaryService()).thenReturn(dictionary);
        when(namespaces.getNamespaceURI("cm")).thenReturn(NamespaceService.CONTENT_MODEL_1_0_URI);
        when(dictionary.getProperty(ContentModel.PROP_MODIFIED)).thenReturn(mock(PropertyDefinition.class));
        when(searchService.query(any(SearchParameters.class))).thenReturn(results);
        when(results.getNodeRefs()).thenReturn(List.of());
        return services;
    }

    @Test
    void sortFieldsArePassedToTheSearchInOrder() {
        val searchService = mock(SearchService.class);
        val request = SearchRequest.newBuilder().setQuery("x").addSort(SortField.newBuilder().setField("cm:modified").setDescending(true)).addSort(SortField.newBuilder().setField("score")).build();
        assertNull(search(searchable(searchService), request).error);
        val captor = ArgumentCaptor.forClass(SearchParameters.class);
        verify(searchService).query(captor.capture());
        val sort = captor.getValue().getSortDefinitions();
        assertEquals(2, sort.size());
        assertEquals("@{http://www.alfresco.org/model/content/1.0}modified", sort.get(0).getField());
        assertFalse(sort.get(0).isAscending());
        assertEquals(SearchParameters.SortDefinition.SortType.SCORE, sort.get(1).getSortType());
        assertTrue(sort.get(1).isAscending());
    }

    @Test
    void invalidSortIsRejectedBeforeQuerying() {
        val searchService = mock(SearchService.class);
        val services = searchable(searchService);
        val tooMany = SearchRequest.newBuilder().setQuery("x");
        for (int i = 0; i <= GrpcSearchService.MAX_SORT_FIELDS; i++) tooMany.addSort(SortField.newBuilder().setField("cm:modified"));
        for (val request : List.of(SearchRequest.newBuilder().setQuery("x").addSort(SortField.newBuilder().setField("cm:unknown")).build(), SearchRequest.newBuilder().setQuery("x").addSort(SortField.newBuilder().setField("zz:modified")).build(), SearchRequest.newBuilder().setQuery("x").addSort(SortField.newBuilder().setField("")).build(), SearchRequest.newBuilder().setQuery("SELECT * FROM cmis:document").setLanguage("cmis").addSort(SortField.newBuilder().setField("cm:modified")).build(), tooMany.build())) {
            assertEquals(Status.Code.INVALID_ARGUMENT, Status.fromThrowable(search(services, request).error).getCode(), request.toString());
        }
        verifyNoInteractions(searchService);
    }

    @Test
    void nodeCarriesItsParentOnlyWhenTheCallerCanReadIt() {
        val services = repository(mock(NodeLocatorService.class));
        val permissions = mock(PermissionService.class);
        when(services.getPermissionService()).thenReturn(permissions);
        val readable = new NodeRef("workspace://SpacesStore/readable");
        val hidden = new NodeRef("workspace://SpacesStore/hidden");
        val child = new NodeRef("workspace://SpacesStore/child");
        val orphan = new NodeRef("workspace://SpacesStore/orphan");
        val nodes = services.getNodeService();
        when(nodes.getPrimaryParent(child)).thenReturn(new ChildAssociationRef(ContentModel.ASSOC_CONTAINS, readable, ContentModel.ASSOC_CONTAINS, child));
        when(nodes.getPrimaryParent(orphan)).thenReturn(new ChildAssociationRef(ContentModel.ASSOC_CONTAINS, hidden, ContentModel.ASSOC_CONTAINS, orphan));
        when(permissions.hasPermission(any(NodeRef.class), eq(PermissionService.READ))).thenReturn(AccessStatus.ALLOWED);
        when(permissions.hasPermission(readable, PermissionService.READ_PROPERTIES)).thenReturn(AccessStatus.ALLOWED);
        when(permissions.hasPermission(hidden, PermissionService.READ_PROPERTIES)).thenReturn(AccessStatus.DENIED);
        assertEquals(readable.toString(), getNode(services, child.toString()).value.getParentRef());
        assertEquals("", getNode(services, orphan.toString()).value.getParentRef());
        assertEquals("", getNode(services, "workspace://SpacesStore/root").value.getParentRef());
    }

    @SuppressWarnings("unchecked")
    @Test
    void listChildrenReportsTheExactTotalLikeTheRestApi() {
        val services = repository(mock(NodeLocatorService.class));
        val files = mock(FileFolderService.class);
        val page = mock(PagingResults.class);
        when(services.getFileFolderService()).thenReturn(files);
        when(files.list(any(NodeRef.class), eq(true), eq(true), isNull(), isNull(), anyList(), any(PagingRequest.class))).thenReturn(page);
        when(page.getPage()).thenReturn(List.of());
        when(page.hasMoreItems()).thenReturn(false);
        when(page.getTotalResultCount()).thenReturn(new Pair<>(37, 37));
        val result = new Result<ListChildrenResponse>();
        Context.current().withValue(TicketInterceptor.USER, "reader").run(() -> new GrpcFileFolderService(services).list(ListChildrenRequest.newBuilder().setNodeRef(COMPANY_HOME.toString()).setSkipCount(40).build(), result));
        assertNull(result.error);
        assertEquals(37L, result.value.getTotalItems());
        assertFalse(result.value.getHasMoreItems());
        val captor = ArgumentCaptor.forClass(PagingRequest.class);
        verify(files).list(any(NodeRef.class), eq(true), eq(true), isNull(), isNull(), anyList(), captor.capture());
        assertEquals(Integer.MAX_VALUE, captor.getValue().getRequestTotalCountMax());
        assertEquals(40, captor.getValue().getSkipCount());
    }

    @SuppressWarnings("unchecked")
    @Test
    void unknownChildCountIsMinusOne() {
        val services = repository(mock(NodeLocatorService.class));
        val files = mock(FileFolderService.class);
        val page = mock(PagingResults.class);
        when(services.getFileFolderService()).thenReturn(files);
        when(files.list(any(NodeRef.class), eq(true), eq(true), isNull(), isNull(), anyList(), any(PagingRequest.class))).thenReturn(page);
        when(page.getPage()).thenReturn(List.of());
        val result = new Result<ListChildrenResponse>();
        Context.current().withValue(TicketInterceptor.USER, "reader").run(() -> new GrpcFileFolderService(services).list(ListChildrenRequest.newBuilder().setNodeRef(COMPANY_HOME.toString()).build(), result));
        assertNull(result.error);
        assertEquals(-1L, result.value.getTotalItems());
    }

    @SuppressWarnings("unchecked")
    @Test
    void disablingCountsPreservesPagingAndDoesNotReadTotals() {
        val services = repository(mock(NodeLocatorService.class));
        val files = mock(FileFolderService.class);
        val page = mock(PagingResults.class);
        when(services.getFileFolderService()).thenReturn(files);
        when(files.list(any(NodeRef.class), eq(true), eq(true), isNull(), isNull(), anyList(), any(PagingRequest.class))).thenReturn(page);
        when(page.getPage()).thenReturn(List.of());
        when(page.hasMoreItems()).thenReturn(true);
        val result = new Result<ListChildrenResponse>();
        Context.current().withValue(TicketInterceptor.USER, "reader").run(() -> new GrpcFileFolderService(services).list(ListChildrenRequest.newBuilder().setNodeRef(COMPANY_HOME.toString()).setSkipCount(100).setMaxItems(50).setCountTotal(false).build(), result));
        assertNull(result.error);
        assertEquals(-1, result.value.getTotalItems());
        assertTrue(result.value.getHasMoreItems());
        verify(page, never()).getTotalResultCount();
        val captor = ArgumentCaptor.forClass(PagingRequest.class);
        verify(files).list(any(NodeRef.class), eq(true), eq(true), isNull(), isNull(), anyList(), captor.capture());
        assertEquals(0, captor.getValue().getRequestTotalCountMax());
        assertEquals(100, captor.getValue().getSkipCount());
        assertEquals(50, captor.getValue().getMaxItems());
    }

    @SuppressWarnings("unchecked")
    @Test
    void listingPermissionCacheIsRecreatedOnTransactionRetry() {
        val services = repository(mock(NodeLocatorService.class));
        val files = mock(FileFolderService.class);
        val page = mock(PagingResults.class);
        val file = mock(FileInfo.class);
        val permissions = mock(PermissionService.class);
        val child = new NodeRef("workspace://SpacesStore/listed-child");
        when(services.getFileFolderService()).thenReturn(files);
        when(services.getPermissionService()).thenReturn(permissions);
        when(files.list(any(NodeRef.class), eq(true), eq(true), isNull(), isNull(), anyList(), any(PagingRequest.class))).thenReturn(page);
        when(page.getPage()).thenReturn(List.of(file));
        when(file.getNodeRef()).thenReturn(child);
        when(file.getType()).thenReturn(ContentModel.TYPE_CONTENT);
        when(file.getProperties()).thenReturn(Map.of(ContentModel.PROP_NAME, "entry.txt"));
        when(services.getNodeService().getPrimaryParent(child)).thenReturn(new ChildAssociationRef(ContentModel.ASSOC_CONTAINS, COMPANY_HOME, ContentModel.PROP_NAME, child));
        when(permissions.hasPermission(COMPANY_HOME, PermissionService.READ_PROPERTIES)).thenReturn(AccessStatus.DENIED, AccessStatus.ALLOWED);
        when(transactions(services).doInTransaction(any(RetryingTransactionHelper.RetryingTransactionCallback.class), eq(true))).thenAnswer(invocation -> {
            val work = (RetryingTransactionHelper.RetryingTransactionCallback<?>) invocation.getArgument(0);
            work.execute();
            return work.execute();
        });
        val result = new Result<ListChildrenResponse>();
        Context.current().withValue(TicketInterceptor.USER, "reader").run(() -> new GrpcFileFolderService(services).list(ListChildrenRequest.newBuilder().setNodeRef(COMPANY_HOME.toString()).setFields(FieldMask.newBuilder().addPaths("*")).build(), result));
        assertNull(result.error);
        assertTrue(result.complete);
        assertEquals(COMPANY_HOME.toString(), result.value.getEntries(0).getParentRef());
        verify(permissions, times(2)).hasPermission(COMPANY_HOME, PermissionService.READ_PROPERTIES);
    }

    private static RetryingTransactionHelper transactions(ServiceRegistry services) {
        return services.getTransactionService().getRetryingTransactionHelper();
    }

    @Test
    void writesRunInAReadWriteTransactionAndReadsInAReadOnlyOne() {
        val services = repository(mock(NodeLocatorService.class));
        val result = new Result<DeleteNodeResponse>();
        Context.current().withValue(TicketInterceptor.USER, "reader").run(() -> new GrpcNodeService(services).deleteNode(DeleteNodeRequest.newBuilder().setNodeRef("workspace://SpacesStore/doc").build(), result));
        assertNull(result.error);
        assertTrue(result.complete);
        verify(transactions(services)).doInTransaction(any(RetryingTransactionHelper.RetryingTransactionCallback.class), eq(false));
        verify(services.getNodeService()).deleteNode(new NodeRef("workspace://SpacesStore/doc"));
        getNode(services, "workspace://SpacesStore/doc");
        verify(transactions(services)).doInTransaction(any(RetryingTransactionHelper.RetryingTransactionCallback.class), eq(true));
    }

    @Test
    void duplicateNamesAreReportedAsAlreadyExists() throws Exception {
        val services = repository(mock(NodeLocatorService.class));
        val files = mock(FileFolderService.class);
        when(services.getFileFolderService()).thenReturn(files);
        when(files.copy(any(NodeRef.class), any(NodeRef.class), isNull())).thenThrow(new FileExistsException(COMPANY_HOME, "doc"));
        val result = new Result<Node>();
        Context.current().withValue(TicketInterceptor.USER, "reader").run(() -> new GrpcFileFolderService(services).copy(CopyNodeRequest.newBuilder().setNodeRef("doc").setTargetParentRef("folder").build(), result));
        val status = Status.fromThrowable(result.error);
        assertEquals(Status.Code.ALREADY_EXISTS, status.getCode());
        assertNull(result.value);
    }

    @Test
    void lockedNodesAreReportedAsFailedPrecondition() {
        val services = repository(mock(NodeLocatorService.class));
        val locked = mock(NodeLockedException.class);
        val nodes = services.getNodeService();
        doThrow(locked).when(nodes).deleteNode(any(NodeRef.class));
        val result = new Result<DeleteNodeResponse>();
        Context.current().withValue(TicketInterceptor.USER, "reader").run(() -> new GrpcNodeService(services).deleteNode(DeleteNodeRequest.newBuilder().setNodeRef("doc").build(), result));
        assertEquals(Status.Code.FAILED_PRECONDITION, Status.fromThrowable(result.error).getCode());
    }

    @Test
    void anonymousDownloadNeverTouchesRepository() {
        val services = mock(ServiceRegistry.class);
        val result = new Result<DownloadContentResponse>();
        new GrpcContentService(services).downloadContent(DownloadContentRequest.getDefaultInstance(), result);
        assertEquals(Status.Code.UNAUTHENTICATED, Status.fromThrowable(result.error).getCode());
        verify(services, never()).getTransactionService();
    }

    @Test
    void anonymousUploadNeverTouchesRepository() {
        val services = mock(ServiceRegistry.class);
        val result = new Result<Node>();
        new GrpcContentService(services).uploadContent(result);
        assertEquals(Status.Code.UNAUTHENTICATED, Status.fromThrowable(result.error).getCode());
        verify(services, never()).getTransactionService();
    }

    private static final UploadContentRequest HEADER = UploadContentRequest.newBuilder().setHeader(CreateDocumentHeader.newBuilder().setParentRef("workspace://SpacesStore/parent").setName("notes.txt")).build();

    private static UploadContentRequest data(String text) {
        return UploadContentRequest.newBuilder().setData(ByteString.copyFromUtf8(text)).build();
    }

    private static long uploadSpools() throws IOException {
        val root = Path.of(System.getProperty("java.io.tmpdir")).resolve(UploadSpool.ROOT_NAME);
        if (!Files.exists(root)) return 0;
        try (val files = Files.walk(root)) {
            return files.filter(p -> p.getFileName().toString().endsWith(".tmp")).count();
        }
    }

    @Test
    void uploadMustStartWithTheHeader() throws Exception {
        val services = mock(ServiceRegistry.class);
        val result = new Result<Node>();
        val before = uploadSpools();
        Context.current().withValue(TicketInterceptor.USER, "reader").run(() -> new GrpcContentService(services).uploadContent(result).onNext(data("no header")));
        assertEquals(Status.Code.INVALID_ARGUMENT, Status.fromThrowable(result.error).getCode());
        assertFalse(result.complete);
        assertEquals(before, uploadSpools());
        verify(services, never()).getTransactionService();
    }

    @Test
    void uploadRejectsAHeaderOrAnEmptyMessageAfterTheFirst() throws Exception {
        val services = mock(ServiceRegistry.class);
        val before = uploadSpools();
        for (val later : new UploadContentRequest[] { HEADER, UploadContentRequest.getDefaultInstance() }) {
            val result = new Result<Node>();
            Context.current().withValue(TicketInterceptor.USER, "reader").run(() -> {
                val upload = new GrpcContentService(services).uploadContent(result);
                upload.onNext(HEADER);
                upload.onNext(later);
                upload.onNext(data("ignored"));
                upload.onCompleted();
            });
            assertEquals(Status.Code.INVALID_ARGUMENT, Status.fromThrowable(result.error).getCode());
            assertFalse(result.complete);
        }
        assertEquals(before, uploadSpools());
        verify(services, never()).getTransactionService();
    }

    @Test
    void uploadAboveTheSizeLimitIsRejectedAndSpoolDeleted() throws Exception {
        val services = mock(ServiceRegistry.class);
        val result = new Result<Node>();
        val before = uploadSpools();
        Context.current().withValue(TicketInterceptor.USER, "reader").run(() -> {
            val upload = new GrpcContentService(services).upload(result, 4);
            upload.onNext(HEADER);
            upload.onNext(data("1234"));
            upload.onNext(data("5"));
            upload.onNext(data("6"));
            upload.onCompleted();
        });
        assertEquals(Status.Code.INVALID_ARGUMENT, Status.fromThrowable(result.error).getCode());
        assertFalse(result.complete);
        assertEquals(before, uploadSpools());
        verify(services, never()).getTransactionService();
    }

    @Test
    void uploadMaxSizeIsTwoGiB() {
        assertEquals(2L * 1024 * 1024 * 1024, GrpcContentService.MAX_UPLOAD_BYTES);
    }

    @Test
    void hybridUploadsReopenFullPayloadForEveryTransactionAttempt() throws Exception {
        for (val threshold : new long[] {0, 1024}) {
            val directory = Files.createTempDirectory("protoalf-staging-test-");
            val services = repository(mock(NodeLocatorService.class));
            val files = mock(FileFolderService.class);
            val contents = mock(ContentService.class);
            val contentWriter = mock(ContentWriter.class);
            val created = mock(FileInfo.class);
            val ref = new NodeRef("workspace://SpacesStore/uploaded");
            when(services.getDictionaryService()).thenReturn(mock(DictionaryService.class));
            when(services.getFileFolderService()).thenReturn(files);
            when(services.getContentService()).thenReturn(contents);
            when(created.getNodeRef()).thenReturn(ref);
            when(files.create(any(), eq("notes.txt"), eq(ContentModel.TYPE_CONTENT))).thenReturn(created);
            when(contents.getWriter(ref, ContentModel.PROP_CONTENT, true)).thenReturn(contentWriter);
            val seen = new ArrayList<String>();
            doAnswer(invocation -> {
                val input = (InputStream) invocation.getArgument(0);
                seen.add(ByteString.readFrom(input).toStringUtf8());
                return null;
            }).when(contentWriter).putContent(any(InputStream.class));
            when(transactions(services).doInTransaction(any(RetryingTransactionHelper.RetryingTransactionCallback.class), eq(false))).thenAnswer(invocation -> {
                val work = (RetryingTransactionHelper.RetryingTransactionCallback<?>) invocation.getArgument(0);
                work.execute();
                return work.execute();
            });
            val staging = new UploadStaging(threshold, 1024, 1024, 1, directory.toString());
            try (val service = new GrpcContentService(services, null, 1, staging)) {
                val result = new Result<Node>();
                Context.current().withValue(TicketInterceptor.USER, "writer").run(() -> {
                    val upload = service.uploadContent(result);
                    upload.onNext(HEADER.toBuilder().setHeader(HEADER.getHeader().toBuilder().setMimetype("text/plain").setFields(com.google.protobuf.FieldMask.getDefaultInstance())).build());
                    upload.onNext(data("first"));
                    upload.onNext(data("second"));
                    verify(files, never()).create(any(), any(), any());
                    upload.onCompleted();
                });
                assertNull(result.error);
                assertTrue(result.complete);
                assertEquals(List.of("firstsecond", "firstsecond"), seen);
                try (val paths = Files.walk(directory)) {
                    assertEquals(0, paths.filter(path -> path.getFileName().toString().endsWith(".tmp")).count());
                }
                try (val next = staging.create()) {
                    next.write(ByteString.copyFromUtf8("released"));
                }
            } finally {
                val root = directory.resolve(UploadSpool.ROOT_NAME);
                Files.deleteIfExists(root.resolve(".registry"));
                Files.deleteIfExists(root);
                Files.delete(directory);
            }
        }
    }

    @Test
    void uploadCancellationReleasesItsSlotWithoutCreatingANode() {
        val services = repository(mock(NodeLocatorService.class));
        val staging = new UploadStaging(4, 4, 16, 1, "");
        try (val service = new GrpcContentService(services, null, 1, staging)) {
            val result = new Result<Node>();
            Context.current().withValue(TicketInterceptor.USER, "writer").run(() -> {
                val upload = service.uploadContent(result);
                upload.onNext(HEADER);
                upload.onNext(data("12345"));
                val rejected = new Result<Node>();
                service.uploadContent(rejected).onNext(HEADER);
                assertEquals(Status.Code.RESOURCE_EXHAUSTED, Status.fromThrowable(rejected.error).getCode());
                upload.onError(Status.CANCELLED.asRuntimeException());
                upload.onCompleted();
                val next = service.uploadContent(new Result<>());
                next.onNext(HEADER);
                next.onError(Status.CANCELLED.asRuntimeException());
            });
            verify(services, never()).getFileFolderService();
            assertNull(result.value);
            assertNull(result.error);
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    void transportCancellationCleansUpBeforeClientHalfClose() {
        val services = repository(mock(NodeLocatorService.class));
        val staging = new UploadStaging(4, 4, 16, 1, "");
        val response = (ServerCallStreamObserver<Node>) mock(ServerCallStreamObserver.class);
        try (val service = new GrpcContentService(services, null, 1, staging)) {
            Context.current().withValue(TicketInterceptor.USER, "writer").run(() -> {
                val upload = service.uploadContent(response);
                val cancel = ArgumentCaptor.forClass(Runnable.class);
                verify(response).setOnCancelHandler(cancel.capture());
                upload.onNext(HEADER);
                upload.onNext(data("12345"));
                cancel.getValue().run();
                upload.onCompleted();
                try (val next = staging.create()) {
                    assertNotNull(next);
                }
            });
            verify(response, never()).onNext(any());
            verify(services, never()).getFileFolderService();
        }
    }

    @Test
    void nativeNodeGettersPreservePropertyTypesAndAspects() {
        val services = repository(mock(NodeLocatorService.class));
        val ref = new NodeRef("workspace://SpacesStore/doc");
        when(services.getNodeService().getProperties(ref)).thenReturn(Map.of(ContentModel.PROP_TITLE, "Budget", ContentModel.PROP_DESCRIPTION, new ArrayList<>(List.of("one", "two"))));
        when(services.getNodeService().getAspects(ref)).thenReturn(Set.of(ContentModel.ASPECT_TITLED));
        val service = new GrpcNodeService(services);
        val request = NodeRefRequest.newBuilder().setNodeRef(ref.toString()).build();
        val properties = new Result<NodeProperties>();
        val type = new Result<NodeType>();
        val aspects = new Result<NodeAspects>();
        Context.current().withValue(TicketInterceptor.USER, "reader").run(() -> {
            service.getProperties(request, properties);
            service.getType(request, type);
            service.getAspects(request, aspects);
        });
        assertNull(properties.error);
        assertNull(type.error);
        assertNull(aspects.error);
        assertEquals("Budget", properties.value.getPropertiesOrThrow(ContentModel.PROP_TITLE.toString()).getValues(0).getStringValue());
        assertTrue(properties.value.getPropertiesOrThrow(ContentModel.PROP_DESCRIPTION.toString()).getMultiValued());
        assertEquals(2, properties.value.getPropertiesOrThrow(ContentModel.PROP_DESCRIPTION.toString()).getValuesCount());
        assertEquals(ContentModel.TYPE_FOLDER.toString(), type.value.getType());
        assertEquals(List.of(ContentModel.ASPECT_TITLED.toString()), aspects.value.getAspectsList());
    }

    @Test
    void emptyAddPropertiesDoesNotReplaceExistingMetadata() {
        val services = repository(mock(NodeLocatorService.class));
        val response = new Result<Node>();
        Context.current().withValue(TicketInterceptor.USER, "writer").run(() -> new GrpcNodeService(services).addProperties(AddPropertiesRequest.newBuilder().setNodeRef("doc").build(), response));
        assertNull(response.error);
        assertTrue(response.complete);
        verify(services.getNodeService(), never()).setProperties(any(), any());
        verify(services.getNodeService(), never()).addProperties(any(), any());
        verify(transactions(services)).doInTransaction(any(), eq(false));
    }

    @Test
    void blankSetTypeIsRejectedWithoutChangingTheRepository() {
        val services = repository(mock(NodeLocatorService.class));
        val response = new Result<Node>();
        Context.current().withValue(TicketInterceptor.USER, "writer").run(() -> new GrpcNodeService(services).setType(SetTypeRequest.newBuilder().setNodeRef("doc").build(), response));
        assertEquals(Status.Code.INVALID_ARGUMENT, Status.fromThrowable(response.error).getCode());
        verify(services.getNodeService(), never()).setType(any(), any());
    }

    @Test
    void writeDefaultsReturnRestMetadataAndExplicitEmptyMaskReturnsOnlyIdentity() throws Exception {
        val services = repository(mock(NodeLocatorService.class));
        val nodes = services.getNodeService();
        val files = mock(FileFolderService.class);
        val namespaces = mock(NamespaceService.class);
        val dictionary = mock(DictionaryService.class);
        when(services.getFileFolderService()).thenReturn(files);
        when(services.getNamespaceService()).thenReturn(namespaces);
        when(services.getDictionaryService()).thenReturn(dictionary);
        when(namespaces.getPrefixes(NamespaceService.CONTENT_MODEL_1_0_URI)).thenReturn(List.of("cm"));
        when(dictionary.isSubClass(ContentModel.TYPE_FOLDER, ContentModel.TYPE_FOLDER)).thenReturn(true);
        val ref = new NodeRef("workspace://SpacesStore/doc");
        when(nodes.getProperties(ref)).thenReturn(Map.of(ContentModel.PROP_NAME, "renamed", ContentModel.PROP_TITLE, "Title"));
        when(nodes.getAspects(ref)).thenReturn(Set.of(ContentModel.ASPECT_TITLED));
        val request = UpdateNodeRequest.newBuilder().setNodeRef("doc").setName("renamed").build();
        val service = new GrpcNodeService(services);
        val defaults = new Result<Node>();
        val identity = new Result<Node>();
        val invalid = new Result<Node>();
        val context = Context.current().withValue(TicketInterceptor.USER, "writer");
        context.run(() -> service.updateNode(request, defaults));
        assertNull(defaults.error);
        assertEquals("cm:folder", defaults.value.getMetadata().getNodeType());
        assertEquals(List.of("cm:titled"), defaults.value.getMetadata().getAspectsList());
        assertTrue(defaults.value.getMetadata().containsProperties("cm:title"));
        assertEquals(0, defaults.value.getPropertiesCount());
        clearInvocations(nodes);
        context.run(() -> service.updateNode(request.toBuilder().setFields(com.google.protobuf.FieldMask.getDefaultInstance()).build(), identity));
        assertNull(identity.error);
        assertEquals(Node.newBuilder().setNodeRef(ref.toString()).build(), identity.value);
        verify(nodes, never()).getProperties(any());
        verify(nodes, never()).getAspects(any());
        context.run(() -> service.updateNode(request.toBuilder().setName("invalid")
                .setFields(com.google.protobuf.FieldMask.newBuilder().addPaths("unknown")).build(), invalid));
        assertEquals(Status.Code.INVALID_ARGUMENT, Status.fromThrowable(invalid.error).getCode());
        verify(files, never()).rename(ref, "invalid");
    }

    @Test
    void nativeNodeMutationsDelegateToTheCorrespondingAlfrescoOperations() {
        val services = repository(mock(NodeLocatorService.class));
        val namespaces = mock(NamespaceService.class);
        val dictionary = mock(DictionaryService.class);
        when(services.getNamespaceService()).thenReturn(namespaces);
        when(services.getDictionaryService()).thenReturn(dictionary);
        when(namespaces.getNamespaceURI("cm")).thenReturn(NamespaceService.CONTENT_MODEL_1_0_URI);
        when(dictionary.getType(ContentModel.TYPE_FOLDER)).thenReturn(mock(TypeDefinition.class));
        when(dictionary.isSubClass(ContentModel.TYPE_FOLDER, ContentModel.TYPE_FOLDER)).thenReturn(true);
        when(dictionary.getAspect(ContentModel.ASPECT_TITLED)).thenReturn(mock(AspectDefinition.class));
        val property = mock(PropertyDefinition.class);
        val dataType = mock(DataTypeDefinition.class);
        when(dataType.getJavaClassName()).thenReturn("java.lang.String");
        when(property.getDataType()).thenReturn(dataType);
        when(dictionary.getProperty(ContentModel.PROP_TITLE)).thenReturn(property);
        val ref = new NodeRef("workspace://SpacesStore/doc");
        val service = new GrpcNodeService(services);
        val properties = new Result<Node>();
        val type = new Result<Node>();
        val added = new Result<Node>();
        val removed = new Result<Node>();
        Context.current().withValue(TicketInterceptor.USER, "writer").run(() -> {
            service.addProperties(AddPropertiesRequest.newBuilder().setNodeRef("doc").putProperties("cm:title", Property.newBuilder().addValues(PropertyValue.newBuilder().setStringValue("Budget")).build()).build(), properties);
            service.setType(SetTypeRequest.newBuilder().setNodeRef("doc").setType("cm:folder").build(), type);
            service.addAspect(AddAspectRequest.newBuilder().setNodeRef("doc").setAspect("cm:titled").build(), added);
            when(services.getNodeService().hasAspect(ref, ContentModel.ASPECT_TITLED)).thenReturn(true);
            service.removeAspect(RemoveAspectRequest.newBuilder().setNodeRef("doc").setAspect("cm:titled").build(), removed);
        });
        for (val response : List.of(properties, type, added, removed)) {
            assertNull(response.error);
            assertTrue(response.complete);
        }
        verify(services.getNodeService()).addProperties(ref, Map.of(ContentModel.PROP_TITLE, "Budget"));
        verify(services.getNodeService()).setType(ref, ContentModel.TYPE_FOLDER);
        verify(services.getNodeService()).addAspect(eq(ref), eq(ContentModel.ASPECT_TITLED), anyMap());
        verify(services.getNodeService()).removeAspect(ref, ContentModel.ASPECT_TITLED);
        verify(services.getNodeService(), never()).setProperties(any(), any());
    }
    @Test
    void lockAndCheckoutUseNativeServicesAndReturnTheCorrectNode() {
        val services = repository(mock(NodeLocatorService.class));
        val locks = mock(org.alfresco.service.cmr.lock.LockService.class);
        val checkouts = mock(org.alfresco.service.cmr.coci.CheckOutCheckInService.class);
        val dictionary = mock(DictionaryService.class);
        val ref = new NodeRef("workspace://SpacesStore/doc");
        val workingCopy = new NodeRef("workspace://SpacesStore/copy");
        when(services.getLockService()).thenReturn(locks);
        when(services.getCheckOutCheckInService()).thenReturn(checkouts);
        when(services.getDictionaryService()).thenReturn(dictionary);
        when(services.getNodeService().getType(ref)).thenReturn(ContentModel.TYPE_CONTENT);
        when(dictionary.isSubClass(ContentModel.TYPE_CONTENT, ContentModel.TYPE_CONTENT)).thenReturn(true);
        when(locks.isLocked(ref)).thenReturn(true);
        when(checkouts.checkout(ref)).thenReturn(workingCopy);
        when(checkouts.cancelCheckout(workingCopy)).thenReturn(ref);
        val service = new GrpcNodeService(services);
        val mask = com.google.protobuf.FieldMask.getDefaultInstance();
        val request = NodeActionRequest.newBuilder().setNodeRef("doc").setFields(mask).build();
        val lock = new Result<Node>();
        val unlock = new Result<Node>();
        val checkout = new Result<Node>();
        val cancel = new Result<Node>();
        Context.current().withValue(TicketInterceptor.USER, "writer").run(() -> {
            service.lockNode(LockNodeRequest.newBuilder().setNodeRef("doc").setFields(mask).build(), lock);
            service.unlockNode(request, unlock);
            service.checkoutNode(request, checkout);
            service.cancelCheckoutNode(request.toBuilder().setNodeRef("copy").build(), cancel);
        });
        verify(locks).lock(ref, org.alfresco.service.cmr.lock.LockType.WRITE_LOCK, 0,
                org.alfresco.repo.lock.mem.Lifetime.PERSISTENT);
        verify(locks).unlock(ref);
        assertEquals(workingCopy.toString(), checkout.value.getNodeRef());
        assertEquals(ref.toString(), cancel.value.getNodeRef());
        for (val response : List.of(lock, unlock, checkout, cancel)) {
            assertNull(response.error);
            assertTrue(response.complete);
        }
    }

}
