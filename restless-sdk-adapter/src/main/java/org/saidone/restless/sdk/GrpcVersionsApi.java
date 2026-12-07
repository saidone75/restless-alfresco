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

import com.google.protobuf.FieldMask;
import feign.codec.ErrorDecoder;
import io.grpc.StatusRuntimeException;
import lombok.AllArgsConstructor;
import lombok.val;
import org.alfresco.core.handler.VersionsApiClient;
import org.alfresco.core.model.*;
import org.saidone.restless.api.DeleteVersionRequest;
import org.saidone.restless.api.GetVersionRequest;
import org.saidone.restless.api.ListVersionPageRequest;
import org.saidone.restless.api.RevertVersionRequest;
import org.saidone.restless.api.VersionInfo;
import org.saidone.restless.client.ContentServiceClient;
import org.saidone.restless.client.VersionServiceClient;
import org.springframework.core.io.Resource;
import org.springframework.http.ResponseEntity;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.Map;

import static org.saidone.restless.sdk.SdkPaging.*;

/** SDK version reads and mutations backed by the shared gRPC clients. */
@AllArgsConstructor
public final class GrpcVersionsApi implements VersionsApiClient {

    private final VersionServiceClient versions;
    private final ContentServiceClient contents;
    private final ErrorDecoder decoder;

    /** Reads one projected page of frozen version snapshots. */
    @Override public ResponseEntity<VersionPaging> listVersionHistory(String nodeId, List<String> include,
            List<String> fields, Integer skipCount, Integer maxItems) {
        val operation = "VersionsApi#listVersionHistory";
        validateId(nodeId, operation);
        val skip = skip(skipCount);
        val max = max(maxItems);
        validatePage(skip, max, operation);
        val selection = new SdkNodeSelection(fields, include, false, operation);
        try {
            val result = versions.listVersionPage(ListVersionPageRequest.newBuilder().setNodeRef(nodeId)
                    .setSkipCount(skip).setMaxItems(max).setFields(selection.mask()).build());
            val entries = result.getVersionsList().stream().map(info -> entry(info, selection, operation)).toList();
            val pagination = pagination(skip, max, entries.size(), result.getTotalItems(), result.getHasMoreItems());
            return ResponseEntity.ok(new VersionPaging()._list(new VersionPagingList().entries(entries).pagination(pagination)));
        } catch (StatusRuntimeException e) {
            throw SdkErrors.from(operation, e, decoder);
        }
    }

    /** Reads one version identified by its Alfresco label. */
    @Override public ResponseEntity<VersionEntry> getVersion(String nodeId, String versionId) {
        val operation = "VersionsApi#getVersion";
        val selection = new SdkNodeSelection(null, null, true, operation);
        try {
            return ResponseEntity.ok(entry(lookup(nodeId, versionId, selection.mask(), operation), selection, operation));
        } catch (StatusRuntimeException e) {
            throw SdkErrors.from(operation, e, decoder);
        }
    }

    /** Resolves the frozen version by label and streams only that version's payload. */
    @Override public ResponseEntity<Resource> getVersionContent(String nodeId, String versionId, Boolean attachment,
            OffsetDateTime modified, String range) {
        val operation = "VersionsApi#getVersionContent";
        if (contents == null)
            throw SdkErrors.notImplemented(operation);
        try {
            val version = lookup(nodeId, versionId, FieldMask.newBuilder().addPaths("name").build(), operation);
            val download = contents.openDownload(version.getVersionRef(), range == null ? null : SdkContentRange.parse(range));
            return SdkContentDownload.response(download, version.getNode().getName(), attachment, modified, range, operation, decoder);
        } catch (StatusRuntimeException e) {
            throw SdkErrors.from(operation, e, decoder);
        } catch (IOException e) {
            throw new UncheckedIOException("Cannot close version download", e);
        }
    }

    private VersionInfo lookup(String nodeId, String versionId, FieldMask fields, String operation) {
        validateVersion(nodeId, versionId, operation);
        return versions.getVersion(GetVersionRequest.newBuilder().setNodeRef(nodeId).setVersionLabel(versionId)
                .setFields(fields).build());
    }

    private static void validateVersion(String nodeId, String versionId, String operation) {
        validateId(nodeId, operation);
        if (versionId == null || versionId.isBlank())
            throw SdkErrors.invalid(operation);
    }

    private static VersionEntry entry(VersionInfo info, SdkNodeSelection selection, String operation) {
        val node = SdkNodeMapper.map(new Node(), info.getNode(), selection, false, operation);
        val version = new Version().id(selection.selected("id") ? info.getLabel() : null).name(node.getName())
                .nodeType(node.getNodeType()).isFile(node.isIsFile()).isFolder(node.isIsFolder()).content(node.getContent())
                .modifiedAt(node.getModifiedAt()).modifiedByUser(node.getModifiedByUser())
                .aspectNames(node.getAspectNames()).properties(selection.properties && selection.selected("properties")
                        && node.getProperties() == null ? Map.of() : node.getProperties());
        if (!info.getDescription().isEmpty())
            version.setVersionComment(info.getDescription());
        return new VersionEntry().entry(version);
    }

    /** {@inheritDoc} @throws feign.FeignException with HTTP 501 */
    @Override public ResponseEntity<Void> createVersionRendition(String nodeId, String versionId, RenditionBodyCreate body) {
        throw SdkErrors.notImplemented("VersionsApi#createVersionRendition");
    }

    /** Deletes the requested version and returns HTTP 204. */
    @Override public ResponseEntity<Void> deleteVersion(String nodeId, String versionId) {
        val operation = "VersionsApi#deleteVersion";
        validateVersion(nodeId, versionId, operation);
        try {
            versions.deleteVersion(DeleteVersionRequest.newBuilder().setNodeRef(nodeId).setVersionLabel(versionId).build());
            return ResponseEntity.noContent().build();
        } catch (StatusRuntimeException e) {
            throw SdkErrors.from(operation, e, decoder);
        }
    }

    /** {@inheritDoc} @throws feign.FeignException with HTTP 501 */
    @Override public ResponseEntity<Void> deleteVersionRendition(String nodeId, String versionId, String renditionId) {
        throw SdkErrors.notImplemented("VersionsApi#deleteVersionRendition");
    }

    /** {@inheritDoc} @throws feign.FeignException with HTTP 501 */
    @Override public ResponseEntity<RenditionEntry> getVersionRendition(String nodeId, String versionId, String renditionId) {
        throw SdkErrors.notImplemented("VersionsApi#getVersionRendition");
    }

    /** {@inheritDoc} @throws feign.FeignException with HTTP 501 */
    @Override public ResponseEntity<Resource> getVersionRenditionContent(String nodeId, String versionId, String renditionId, Boolean attachment, OffsetDateTime modified, String range, Boolean placeholder) {
        throw SdkErrors.notImplemented("VersionsApi#getVersionRenditionContent");
    }

    /** {@inheritDoc} @throws feign.FeignException with HTTP 501 */
    @Override public ResponseEntity<RenditionPaging> listVersionRenditions(String nodeId, String versionId, String where) {
        throw SdkErrors.notImplemented("VersionsApi#listVersionRenditions");
    }

    /** {@inheritDoc} @throws feign.FeignException with HTTP 501 */
    @Override public ResponseEntity<DirectAccessUrlEntry> requestVersionDirectAccessUrl(String nodeId, String versionId, DirectAccessUrlBodyCreate body) {
        throw SdkErrors.notImplemented("VersionsApi#requestVersionDirectAccessUrl");
    }

    /** {@inheritDoc} @throws feign.FeignException with HTTP 501 */
    @Override public ResponseEntity<DirectAccessUrlEntry> requestVersionRenditionDirectAccessUrl(String nodeId, String versionId, String renditionId, DirectAccessUrlBodyCreate body) {
        throw SdkErrors.notImplemented("VersionsApi#requestVersionRenditionDirectAccessUrl");
    }

    /** Promotes the requested version and returns the new version with the requested fields. */
    @Override public ResponseEntity<VersionEntry> revertVersion(String nodeId, String versionId, RevertBody body, List<String> fields) {
        val operation = "VersionsApi#revertVersion";
        validateVersion(nodeId, versionId, operation);
        if (body == null)
            throw SdkErrors.invalid(operation);
        val selection = new SdkNodeSelection(fields, null, true, operation);
        val selected = SdkNodeSelection.tokens(fields, operation);
        val request = RevertVersionRequest.newBuilder().setNodeRef(nodeId).setVersionLabel(versionId)
                .setMajorVersion(Boolean.TRUE.equals(body.isMajorVersion())).setFields(selection.mask());
        if (body.getComment() != null)
            request.setComment(body.getComment());
        try {
            val result = versions.revertVersion(request.build());
            val response = entry(result, selection, operation);
            if (!selected.isEmpty() && !selected.contains("versionComment"))
                response.getEntry().setVersionComment(null);
            return ResponseEntity.ok(response);
        } catch (StatusRuntimeException e) {
            throw SdkErrors.from(operation, e, decoder);
        }
    }

}
