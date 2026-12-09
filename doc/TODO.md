<!--
restless-alfresco - Alfresco repository services over gRPC
Copyright (C) 2026 Saidone
SPDX-License-Identifier: GPL-3.0-only

This program is free software: you can redistribute it and/or modify
it under the terms of the GNU General Public License, version 3,
as published by the Free Software Foundation.

This program is distributed in the hope that it will be useful,
but WITHOUT ANY WARRANTY; without even the implied warranty of
MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the
GNU General Public License for more details.

You should have received a copy of the GNU General Public License
along with this program. If not, see <https://www.gnu.org/licenses/>.
-->

# Code review TODO

Review date: 2026-11-26. Only outstanding work is listed.

1. **Restrict development services to localhost by default.**

    Source: `docker/docker-compose.yml`.

    The unauthenticated MCP endpoint uses `8090:8090`; the active Java debugger uses `8888:8888`. These mappings do not restrict access to localhost, despite the stack being intended for local development. Bind development ports to `127.0.0.1` and enable the debugger through an explicit profile.

2. **Follow-up: tune the production content channel pool with representative workloads.**

    Sources: `restless-client/.../AlfrescoGrpcChannels.java`, `ContentServiceClient.java`, MCP client configuration, and `doc/BENCHMARK.md`.

    A live ACS experiment on 2026-11-28 compared one and four reusable gRPC channels with the same SHA-256-verified 100 MiB fixture and unchanged TLS/server settings. With four concurrent downloads, median throughput increased from 773 to 1159 MiB/s (approximately 50%) and median per-repetition p95 fell from 560 to 361 ms. There was no improvement for one concurrent download; all requests succeeded.

    Implemented: AlfrescoGrpcChannels.createPool creates 1..64 owned reusable channels, routes each content RPC round-robin and pins its stream to the selected channel. Authentication and metadata borrow the primary channel; clients share one ticket provider. MCP exposes alfresco.grpc.content-channels (Docker: MCP_GRPC_CONTENT_CHANNELS), defaulting to one channel. Shutdown uses one bounded grace budget and then cancels remaining calls; partial construction failures close allocated channels. Unit tests cover concurrent distribution, shared authentication, call options/interceptors, cancellation, shutdown and Spring lifecycle. Uploads now retain the configured stub's credentials, compression and custom options instead of constructing an unrelated async stub.

    Both benchmark runners now exercise the production pool for content calls and record its size; metadata stays on the primary channel. Production validation on 2026-11-29 covered 10 KiB, 1 MiB and 100 MiB downloads, concurrency 1/4 and three repetitions per profile: all 4,992 measured requests succeeded with expected byte counts. At concurrency 4, four channels increased median gRPC throughput from 219 to 301 MiB/s for 1 MiB files and from 533 to 685 MiB/s for 100 MiB files; single-download and small-file results were mixed. The REST control also varied substantially, so these are exploratory results. Reports are retained under ignored benchmark-results/production-pool-{1,4}-20261129, with comparison.md in the four-channel directory.

    Selected baseline on 2026-11-29 at 15:39 UTC uses four content channels, INFO logging, concurrency 1/4 and three repetitions for downloads and name/properties exact-count listings: all 3,696 measured requests succeeded. At concurrency 4, gRPC reached 182 MiB/s for 1 MiB files (1.47x REST) and 937 MiB/s for 100 MiB files (1.21x REST). Single-worker 1 MiB p95 was worse than REST (15.29 versus 10.82 ms). Listings used the primary channel and reached 1.23x/1.20x REST throughput at concurrency 1/4. The clean source revision is 82d3927d574456109835976fc57c872212c975ad. Full tables are in doc/BENCHMARK.md; the fixed local alias benchmark-results/baseline-name-properties now targets benchmark-results/2026-11-29T15-39-23.112006741Z/. Historical reports and the previous baseline remain unchanged. These results do not isolate channel-count, logging, buffer or projection effects, and contain no upload measurements.

    Keep the single-channel default until representative measurements support changing it. Remaining work: repeat the plaintext profile to establish run-to-run variability, compare one/four channels under identical plaintext settings, profile small-request fixed costs, validate realistic WAN, mixed upload/download and slow-client workloads, and tune deployment-specific channel counts. A controlled paired TLS/plaintext experiment is needed to quantify encryption overhead. Current local measurements do not isolate the connection bottleneck or explain the entire REST/gRPC gap.

    The 2026-12-07 run at revision `5d4dc84` used one content channel and completed 3,696 measured requests. At 100 MiB and concurrency 4, gRPC reached 1,447 MiB/s versus 1,584 MiB/s for REST, with p95 of 287 versus 277 ms. Prioritize a controlled 100 MiB comparison on the same revision, host, fixture, authentication, logging, warmup and TLS settings. Alternate 1, 4, 4 and 1 content channels and measure concurrency 1 and 4 in each run. Record MiB/s and per-repetition p95. Use the resulting profile for performance item 10.

3. **Reuse extracted text across paged reads.**

    Source: `restless-platform/.../ContentFetcher.java`, `toText`.

    Every read can transform the entire PDF or Office document before applying the requested byte offset. Reading many slices can repeat the full transformation many times. Reuse extraction results with bounded retention, keyed by document/content version and the relevant caller permission context. Test invalidation after content changes and prevent reuse across unauthorized callers.

4. **Process trashcan purges in bounded batches.**

    Source: `restless-platform/.../GrpcNodeArchiveService.java`, `purgeAllArchivedNodes`.

    The current implementation collects every reference in memory and purges them in one transaction. For large trashcans, use a background job with bounded batches, progress reporting, and defined cancellation/retry behavior. Account for concurrent deletions and pagination changes; validate behavior against a live repository.

5. **Add live ACS integration tests to CI.**

    Sources: `.github/workflows/ci.yml` and module test suites.

    Existing coverage primarily uses mocks and in-process gRPC servers. Exercise real permissions, authentication context isolation, rollback, frozen versions, and text transformations. Validate the packaged platform module in its actual runtime. Add live SDK REST/gRPC comparisons for default node reads and child listings using the same fixtures, identity and permissions. Cover field selection, property and aspect includes, and unreadable parents.

6. **Extract and document property conversion.**

    Sources: `restless-platform/.../NodeWriter.java`, `NodeMapper.java`, `NodeReadMetadata.java`, `SdkNodeMapper.java` in the SDK adapter, and the typed property API.

    Keep the single typed map and explicit scalar/list distinction, but move conversion and validation into a dedicated component. Document supported Alfresco datatypes and representations that cannot round-trip without information loss, especially multilingual text and additional dictionary types. Test read/write symmetry and explicit rejection of unsupported types. Share conversions where repository snapshots and SDK DTOs have the same semantics, preserving SDK-specific formatting and filtering at the adapter boundary.

7. **Exercise listing pagination under concurrent mutations.**

    Source: `restless-platform/.../GrpcFileFolderService.java`, `list`.

    Exact counts are now optional through count_total, with exact counting preserved for existing callers and totalItems=-1 when disabled. Paging offsets, page sizes and continuation are covered by unit tests, and the independent-page semantics are documented. Add live integration cases with concurrent creates, deletes and renames and heterogeneous ACLs to exercise page shifts, omissions and repeated entries across requests; the API does not provide snapshot isolation.

8. **Consolidate startup scripts and escape provisioning JSON correctly.**

    Sources: `run.sh`, `run-docker.sh`, their Windows equivalents, and `docker/mcp-user.sh`.

    Consolidate overlapping startup entry points and keep failure handling consistent. Provisioning currently interpolates environment variables directly into JSON. Passwords containing quotes or backslashes can produce invalid requests. Use proper JSON encoding and test special characters in configurable values.

9. **Add PermissionService adapters for ACL access.**

    Sources: Alfresco PermissionService, platform service adapters, shared Java client and Protobuf contract.

    Implement GrpcPermissionService and the matching PermissionServiceClient, following Alfresco service boundaries and operation names. Support reading explicit permissions (authority, permission and allow/deny), inheritance settings and effective permission checks, preserving repository authorization and caller identity. Define Protobuf DTOs and update service registration, shared client, tests and documentation together. Node field selection, including *, does not expose ACLs; keep permission operations separate from node snapshots. Define any permission mutation operations explicitly and test inherited permissions, denied access and group authorities.

## Alfresco SDK adapter

Target: `restless-sdk-adapter`, Alfresco Java SDK 7.x. Current coverage and setup are documented in `doc/SDK-ADAPTER.md`. Items are ordered by implementation priority; retain explicit 501 errors for unsupported behavior until its compatibility is verified.

1. **Complete HTTP and versioning semantics for SDK content access.**

    Implemented full downloads as single-use Resource streams and bounded gRPC replacement of the SDK byte array. The new ReplaceContent RPC reuses retryable upload staging. Downloads now support single byte ranges, If-Modified-Since and inline preview for selected MIME types. The platform now positions ranges on the storage channel when supported, otherwise skipping locally. Only the selected payload crosses gRPC. Remaining work includes version comments, major versions, renames and live REST parity for MIME/encoding and version behavior. Unsupported options return 501.

2. **Complete navigation options, optional read metadata and node mutations.**

    Implemented relative path resolution, includeSource, name ordering in both directions and single file/folder predicates before pagination. Added projected create, update, copy and move RPCs that map their responses within the write transaction. Vault’s metadata includes, aspect replacement, auto-rename and permanent deletion are implemented. Remaining work includes richer predicates and sort keys, direct-link metadata, dictionary-specific property conversions and other creation options. Validate the Vault workflow, response fields, permissions and error semantics against the official SDK on live ACS. Measure default reads, narrow `path` and `isLocked` projections, and the full Vault include set using the same fixtures, user and permissions. Record throughput, p95 and repository calls for each profile.

    Implement the remaining `NodesApi` methods: association creation/deletion and source/target listing, secondary child creation/deletion/listing, parent listing, node size details and asynchronous size request lookup, and direct access URL requests. Use the corresponding secured Alfresco Java services over gRPC and document deployment prerequisites. Include lock, unlock, checkout and cancellation in the live comparison of responses and errors against REST.

3. **Complete remaining property and locale compatibility.**

    Default snapshots, basic flat fields, property/aspect includes and minimal id/name backend projections are implemented. Remaining read gaps are custom content-valued properties (currently 501), deployment-specific REST person-property lookup configuration, and caller-supplied locale/Accept-Language behavior. Define typed representations and supported configuration explicitly; retain content-store URL filtering and avoid whole-file buffering. Test property/date/QName/user serialization against native REST responses, including multilingual values, missing users and custom models.

4. **Review the scope of automatic SDK client replacement.**

    Enabling the adapter currently replaces other SDK `*ApiClient` beans with proxies that return 501. Define an explicit replacement policy and clear startup diagnostics so enabling supported node operations does not unexpectedly disable unrelated application functionality. Preserve bean names, qualifiers, primary metadata and FactoryBean behavior; keep unsupported behavior explicit and avoid accidental REST fallback.

5. **Define authentication and caller-identity compatibility.**

    The SDK ticket API now supports create, validate and delete via gRPC. Validation and deletion use an explicitly configured caller ticket provider. Shared gRPC clients determine the identity for other APIs; Feign OAuth2/basic interceptors and delegated authentication are not translated. Define supported authentication modes and whether per-request delegation is required. The local ACS smoke test passed with the administrator and MCP service identity sharing one TLS channel. It verified concurrent identities, read permission on ID-only and name projections, and renewal after revoking the MCP ticket. Run the separate ACS scenario against two non-admin users with private fixtures. Verify delegated calls never silently substitute a shared service identity once delegation is supported.

6. **Extend SDK coverage for Alfresco Community 7.x.**

    Extend coverage beyond NodesApi, including versions, permissions and other SDK clients. SearchApi now covers Vault’s query and pagination flow; advanced search options remain open. Map each operation to the corresponding shared gRPC service, documenting supported options and any RPC extensions required. Coordinate ACL coverage with code review item 9 rather than embedding permissions in node snapshots.

    Select operations based on client needs and verify availability in the target Community release. Exclude Search SQL passthrough (Insight Engine), Governance Services classification and security marks, SCIM provisioning, and the Enterprise user deauthorization and reauthorization endpoints. Keep cloud storage operations that require a compatible connector outside the scope of the standard Community stack.

7. **Follow up on Feign and HTTP parity.**

    Implemented an opt-in SDK ErrorDecoder for mapped gRPC errors and 416 responses, with sanitized synthetic response bodies and headers. SDK writes have one application-level submission and never invoke Feign Retryer. Documented HTTP response headers and If-Modified-Since behavior, plus boundaries for local validation and stream failures. Remaining work includes ETags, additional conditional headers and live comparison with the SDK default error behavior on ACS.

8. **Validate SDK compatibility against live ACS and supported SDK versions.**

    Compare original SDK REST calls and adapter calls on the same fixtures, identity and permissions, including complete reads, navigation, content, mutations, failure paths and Spring wiring. Compare `PeopleApi.getPerson` for `-me-`, a named user, a missing user and the capabilities of an administrator and a regular user. Compare person group pages for self, administrator and denied callers, including inherited memberships and continuation. Compare the Vault AFTS search workflow for result IDs, continuation, totals and permission filtering on live ACS. Existing tests use original SDK types, in-process gRPC services and Spring contexts; live semantic parity remains unverified. In particular, validate default node/list representations, include/fields combinations, unknown and unsupported selections, date formats, user display names and unreadable parent behavior. Establish an SDK 7.x compatibility matrix and certify versions explicitly before claiming interchangeability or performance improvements.

### Missing API Explorer operations

Candidate operations for review. Each checkbox represents one REST operation missing from the SDK adapter. The list includes operations that have no SDK 7.x interface. Follow-ups for partially supported methods, such as search options and content headers, are listed above. Versions shown are the minimum releases explicitly marked by the Explorer after 7.0. Direct access URLs also require a compatible content store.

#### Comments

- [ ] `listComments` · `GET /nodes/{nodeId}/comments`
- [ ] `createComment` · `POST /nodes/{nodeId}/comments`
- [ ] `updateComment` · `PUT /nodes/{nodeId}/comments/{commentId}`
- [ ] `deleteComment` · `DELETE /nodes/{nodeId}/comments/{commentId}`

#### Ratings

- [ ] `listRatings` · `GET /nodes/{nodeId}/ratings`
- [ ] `createRating` · `POST /nodes/{nodeId}/ratings`
- [ ] `getRating` · `GET /nodes/{nodeId}/ratings/{ratingId}`
- [ ] `deleteRating` · `DELETE /nodes/{nodeId}/ratings/{ratingId}`

#### Tags

- [ ] `listTagsForNode` · `GET /nodes/{nodeId}/tags`
- [ ] `createTagForNode` · `POST /nodes/{nodeId}/tags`
- [ ] `deleteTagFromNode` · `DELETE /nodes/{nodeId}/tags/{tagId}`
- [ ] `listTags` · `GET /tags`
- [ ] `createTag` · `POST /tags` (ACS 7.4+)
- [ ] `getTag` · `GET /tags/{tagId}`
- [ ] `updateTag` · `PUT /tags/{tagId}`
- [ ] `deleteTag` · `DELETE /tags/{tagId}` (ACS 7.4+)

#### Categories

- [ ] `listCategoriesForNode` · `GET /nodes/{nodeId}/category-links` (ACS 7.4+)
- [ ] `createCategoryLinkForNode` · `POST /nodes/{nodeId}/category-links` (ACS 7.4+)
- [ ] `deleteCategoryLinkFromNode` · `DELETE /nodes/{nodeId}/category-links/{categoryId}` (ACS 7.4+)
- [ ] `getCategory` · `GET /categories/{categoryId}` (ACS 7.4+)
- [ ] `updateCategory` · `PUT /categories/{categoryId}` (ACS 7.4+)
- [ ] `deleteCategory` · `DELETE /categories/{categoryId}` (ACS 7.4+)
- [ ] `listSubcategories` · `GET /categories/{categoryId}/subcategories` (ACS 7.4+)
- [ ] `createCategory` · `POST /categories/{categoryId}/subcategories` (ACS 7.4+)

#### Nodes

- [ ] `requestNodeDirectAccessUrl` · `POST /nodes/{nodeId}/request-direct-access-url` (ACS 7.1.0+)
- [ ] `getNodeSizeDetailsRequest` · `POST /nodes/{nodeId}/size-details`
- [ ] `getNodeSizeDetails` · `GET /nodes/{nodeId}/size-details/{jobId}`
- [ ] `createSecondaryChildAssociation` · `POST /nodes/{nodeId}/secondary-children`
- [ ] `listSecondaryChildren` · `GET /nodes/{nodeId}/secondary-children`
- [ ] `deleteSecondaryChildAssociation` · `DELETE /nodes/{nodeId}/secondary-children/{childId}`
- [ ] `listParents` · `GET /nodes/{nodeId}/parents`

#### Renditions

- [ ] `createRendition` · `POST /nodes/{nodeId}/renditions`
- [ ] `listRenditions` · `GET /nodes/{nodeId}/renditions`
- [ ] `getRendition` · `GET /nodes/{nodeId}/renditions/{renditionId}`
- [ ] `deleteRendition` · `DELETE /nodes/{nodeId}/renditions/{renditionId}` (ACS 7.1.1+)
- [ ] `getRenditionContent` · `GET /nodes/{nodeId}/renditions/{renditionId}/content`
- [ ] `requestRenditionDirectAccessUrl` · `POST /nodes/{nodeId}/renditions/{renditionId}/request-direct-access-url` (ACS 7.1.0+)

#### Versions

- [ ] `requestVersionDirectAccessUrl` · `POST /nodes/{nodeId}/versions/{versionId}/request-direct-access-url` (ACS 7.1.0+)
- [ ] `createVersionRendition` · `POST /nodes/{nodeId}/versions/{versionId}/renditions`
- [ ] `listVersionRenditions` · `GET /nodes/{nodeId}/versions/{versionId}/renditions`
- [ ] `getVersionRendition` · `GET /nodes/{nodeId}/versions/{versionId}/renditions/{renditionId}`
- [ ] `deleteVersionRendition` · `DELETE /nodes/{nodeId}/versions/{versionId}/renditions/{renditionId}` (ACS 7.1.1+)
- [ ] `getVersionRenditionContent` · `GET /nodes/{nodeId}/versions/{versionId}/renditions/{renditionId}/content`
- [ ] `requestVersionRenditionDirectAccessUrl` · `POST /nodes/{nodeId}/versions/{versionId}/renditions/{renditionId}/request-direct-access-url` (ACS 7.2.0+)

#### Actions

- [ ] `nodeActions` · `GET /nodes/{nodeId}/action-definitions`
- [ ] `getActionConstraint` · `GET /action-parameter-constraints/{parameterConstraintName}` (ACS 7.3.0+)
- [ ] `listActions` · `GET /action-definitions`
- [ ] `actionDetails` · `GET /action-definitions/{actionDefinitionId}`
- [ ] `actionExec` · `POST /action-executions`

#### Trashcan

- [ ] `getDeletedNodeContent` · `GET /deleted-nodes/{nodeId}/content`
- [ ] `requestDeletedNodeDirectAccessUrl` · `POST /deleted-nodes/{nodeId}/request-direct-access-url` (ACS 7.1.0+)
- [ ] `listDeletedNodeRenditions` · `GET /deleted-nodes/{nodeId}/renditions`
- [ ] `getArchivedNodeRendition` · `GET /deleted-nodes/{nodeId}/renditions/{renditionId}`
- [ ] `getArchivedNodeRenditionContent` · `GET /deleted-nodes/{nodeId}/renditions/{renditionId}/content`
- [ ] `requestArchivedNodeRenditionDirectAccessUrl` · `POST /deleted-nodes/{nodeId}/renditions/{renditionId}/request-direct-access-url` (ACS 7.1.0+)

#### Downloads

- [ ] `createDownload` · `POST /downloads`
- [ ] `getDownload` · `GET /downloads/{downloadId}`
- [ ] `cancelDownload` · `DELETE /downloads/{downloadId}`

#### People

- [ ] `createPerson` · `POST /people`
- [ ] `listPeople` · `GET /people`
- [ ] `updatePerson` · `PUT /people/{personId}`
- [ ] `requestPasswordReset` · `POST /people/{personId}/request-password-reset`
- [ ] `resetPassword` · `POST /people/{personId}/reset-password`
- [ ] `getAvatarImage` · `GET /people/{personId}/avatar`
- [ ] `updateAvatarImage` · `PUT /people/{personId}/avatar`
- [ ] `deleteAvatarImage` · `DELETE /people/{personId}/avatar`

#### Activities

- [ ] `listActivitiesForPerson` · `GET /people/{personId}/activities`

#### Favorites

- [ ] `listFavoriteSitesForPerson` · `GET /people/{personId}/favorite-sites`
- [ ] `createSiteFavorite` · `POST /people/{personId}/favorite-sites`
- [ ] `getFavoriteSite` · `GET /people/{personId}/favorite-sites/{siteId}`
- [ ] `deleteSiteFavorite` · `DELETE /people/{personId}/favorite-sites/{siteId}`
- [ ] `listFavorites` · `GET /people/{personId}/favorites`
- [ ] `createFavorite` · `POST /people/{personId}/favorites`
- [ ] `getFavorite` · `GET /people/{personId}/favorites/{favoriteId}`
- [ ] `deleteFavorite` · `DELETE /people/{personId}/favorites/{favoriteId}`

#### Networks

- [ ] `listNetworksForPerson` · `GET /people/{personId}/networks`
- [ ] `getNetworkForPerson` · `GET /people/{personId}/networks/{networkId}`
- [ ] `getNetwork` · `GET /networks/{networkId}`

#### Preferences

- [ ] `listPreferences` · `GET /people/{personId}/preferences`
- [ ] `getPreference` · `GET /people/{personId}/preferences/{preferenceName}`
- [ ] `updatePreference` · `PUT /people/{personId}/preferences/{preferenceName}`

#### Sites

- [ ] `listSiteMembershipRequestsForPerson` · `GET /people/{personId}/site-membership-requests`
- [ ] `createSiteMembershipRequestForPerson` · `POST /people/{personId}/site-membership-requests`
- [ ] `getSiteMembershipRequestForPerson` · `GET /people/{personId}/site-membership-requests/{siteId}`
- [ ] `updateSiteMembershipRequestForPerson` · `PUT /people/{personId}/site-membership-requests/{siteId}`
- [ ] `deleteSiteMembershipRequestForPerson` · `DELETE /people/{personId}/site-membership-requests/{siteId}`
- [ ] `listSiteMembershipsForPerson` · `GET /people/{personId}/sites`
- [ ] `getSiteMembershipForPerson` · `GET /people/{personId}/sites/{siteId}`
- [ ] `deleteSiteMembershipForPerson` · `DELETE /people/{personId}/sites/{siteId}`
- [ ] `listSites` · `GET /sites`
- [ ] `createSite` · `POST /sites`
- [ ] `getSite` · `GET /sites/{siteId}`
- [ ] `updateSite` · `PUT /sites/{siteId}`
- [ ] `deleteSite` · `DELETE /sites/{siteId}`
- [ ] `listSiteContainers` · `GET /sites/{siteId}/containers`
- [ ] `getSiteContainer` · `GET /sites/{siteId}/containers/{containerId}`
- [ ] `getSiteMembershipRequests` · `GET /site-membership-requests`
- [ ] `approveSiteMembershipRequest` · `POST /sites/{siteId}/site-membership-requests/{inviteeId}/approve`
- [ ] `rejectSiteMembershipRequest` · `POST /sites/{siteId}/site-membership-requests/{inviteeId}/reject`
- [ ] `listSiteMemberships` · `GET /sites/{siteId}/members`
- [ ] `createSiteMembership` · `POST /sites/{siteId}/members`
- [ ] `getSiteMembership` · `GET /sites/{siteId}/members/{personId}`
- [ ] `updateSiteMembership` · `PUT /sites/{siteId}/members/{personId}`
- [ ] `deleteSiteMembership` · `DELETE /sites/{siteId}/members/{personId}`
- [ ] `listSiteGroups` · `GET /sites/{siteId}/group-members`
- [ ] `createSiteGroupMembership` · `POST /sites/{siteId}/group-members`
- [ ] `getSiteGroupMembership` · `GET /sites/{siteId}/group-members/{groupId}`
- [ ] `updateSiteGroupMembership` · `PUT /sites/{siteId}/group-members/{groupId}`
- [ ] `deleteSiteGroupMembership` · `DELETE /sites/{siteId}/group-members/{groupId}`

#### Shared Links

- [ ] `createSharedLink` · `POST /shared-links`
- [ ] `listSharedLinks` · `GET /shared-links`
- [ ] `getSharedLink` · `GET /shared-links/{sharedId}`
- [ ] `deleteSharedLink` · `DELETE /shared-links/{sharedId}`
- [ ] `getSharedLinkContent` · `GET /shared-links/{sharedId}/content`
- [ ] `listSharedLinkRenditions` · `GET /shared-links/{sharedId}/renditions`
- [ ] `getSharedLinkRendition` · `GET /shared-links/{sharedId}/renditions/{renditionId}`
- [ ] `getSharedLinkRenditionContent` · `GET /shared-links/{sharedId}/renditions/{renditionId}/content`
- [ ] `emailSharedLink` · `POST /shared-links/{sharedId}/email`

#### Probes

- [ ] `getProbe` · `GET /probes/{probeId}`

#### Queries

- [ ] `findNodes` · `GET /queries/nodes`
- [ ] `findSites` · `GET /queries/sites`
- [ ] `findPeople` · `GET /queries/people`

#### Groups

- [ ] `listGroups` · `GET /groups`
- [ ] `createGroup` · `POST /groups`
- [ ] `getGroup` · `GET /groups/{groupId}`
- [ ] `updateGroup` · `PUT /groups/{groupId}`
- [ ] `deleteGroup` · `DELETE /groups/{groupId}`
- [ ] `createGroupMembership` · `POST /groups/{groupId}/members`
- [ ] `listGroupMemberships` · `GET /groups/{groupId}/members`
- [ ] `deleteGroupMembership` · `DELETE /groups/{groupId}/members/{groupMemberId}`

#### Audit

- [ ] `listAuditApps` · `GET /audit-applications`
- [ ] `getAuditApp` · `GET /audit-applications/{auditApplicationId}`
- [ ] `updateAuditApp` · `PUT /audit-applications/{auditApplicationId}`
- [ ] `listAuditEntriesForAuditApp` · `GET /audit-applications/{auditApplicationId}/audit-entries`
- [ ] `deleteAuditEntriesForAuditApp` · `DELETE /audit-applications/{auditApplicationId}/audit-entries`
- [ ] `getAuditEntry` · `GET /audit-applications/{auditApplicationId}/audit-entries/{auditEntryId}`
- [ ] `deleteAuditEntry` · `DELETE /audit-applications/{auditApplicationId}/audit-entries/{auditEntryId}`
- [ ] `listAuditEntriesForNode` · `GET /nodes/{nodeId}/audit-entries`

#### Model API · Aspects

- [ ] `listAspects` · `GET /aspects`
- [ ] `getAspect` · `GET /aspects/{aspectId}`

#### Model API · Types

- [ ] `listTypes` · `GET /types`
- [ ] `getType` · `GET /types/{typeId}`

#### Discovery

- [ ] `getRepositoryInformation` · `GET /discovery`

#### Workflow API · Deployments

- [ ] `listDeployments` · `GET /deployments`
- [ ] `getDeployment` · `GET /deployments/{deploymentId}`
- [ ] `deleteDeployment` · `DELETE /deployments/{deploymentId}`

#### Workflow API · Process Definitions

- [ ] `listProcessDefinitions` · `GET /process-definitions`
- [ ] `getProcessDefinition` · `GET /process-definitions/{processDefinitionId}`
- [ ] `getProcessDefinitionImage` · `GET /process-definitions/{processDefinitionId}/image`
- [ ] `getProcessDefinitionStartFormModel` · `GET /process-definitions/{processDefinitionId}/start-form-model`

#### Workflow API · Processes

- [ ] `listProcesses` · `GET /processes`
- [ ] `createProcess` · `POST /processes`
- [ ] `getProcess` · `GET /processes/{processId}`
- [ ] `deleteProcess` · `DELETE /processes/{processId}`
- [ ] `listProcessVariables` · `GET /processes/{processId}/variables`
- [ ] `createProcessVariables` · `POST /processes/{processId}/variables`
- [ ] `createProcessVariable` · `PUT /processes/{processId}/variables/{variableName}`
- [ ] `deleteProcessVariable` · `DELETE /processes/{processId}/variables/{variableName}`
- [ ] `listProcessItems` · `GET /processes/{processId}/items`
- [ ] `createProcessItem` · `POST /processes/{processId}/items`
- [ ] `deleteProcessItem` · `DELETE /processes/{processId}/items/{itemId}`

#### Workflow API · Tasks

- [ ] `listTasksForProcess` · `GET /processes/{processId}/tasks`
- [ ] `listTasks` · `GET /tasks`
- [ ] `getTask` · `GET /tasks/{taskId}`
- [ ] `updateTask` · `PUT /tasks/{taskId}`
- [ ] `getTaskFormModel` · `GET /tasks/{taskId}/task-form-model`
- [ ] `listTaskVariables` · `GET /tasks/{taskId}/variables`
- [ ] `createTaskVariables` · `POST /tasks/{taskId}/variables`
- [ ] `updateTaskVariable` · `PUT /tasks/{taskId}/variables/{variableName}`
- [ ] `deleteTaskVariable` · `DELETE /tasks/{taskId}/variables/{variableName}`
- [ ] `listTaskItems` · `GET /tasks/{taskId}/items`
- [ ] `createTaskItem` · `POST /tasks/{taskId}/items`
- [ ] `deleteTaskItem` · `DELETE /tasks/{taskId}/items/{itemId}`
- [ ] `listTaskCandidates` · `GET /tasks/{taskId}/candidates`

### Alfresco Node Processor compatibility

The adapter covers the SDK calls used by Node Processor's node tree, workspace search, metadata and ACL processors, trashcan collector and processor, and version downloads. Compare the full workflow against REST on live ACS with identical users and fixtures. Verify DOC/PDF version history and bytes, archive paging and original-location restore, and direct ACL replacement, including site inheritance and an unauthorized caller.

## Performance optimization


Assessment date: 2026-11-27. The goal is to maximize Alfresco throughput and reduce latency compared with equivalent REST operations. These priorities come from static code inspection; expected benefits must be validated on a live ACS instance. Preserve repository permissions, transaction semantics and bounded resource usage.

1. **Follow-up: measure selective node responses on live ACS.**

    Sources: `restless-platform/.../NodeMapper.java`, `GrpcFileFolderService.java`, `GrpcSearchService.java`, and the Protobuf contract.

    Implemented: ListChildrenRequest and SearchRequest accept an optional fields mask relative to Node. Absence selects name, type and properties; a single * returns the complete snapshot; an explicit empty mask returns node_ref only. Supported selections are name, type, aspects, properties and parent_ref; node_ref is always included. Existing listing/search client overloads use the new default projection. NodeServiceClient.getNode retains complete responses. Parent visibility, secured listing/search, ordering, totals and continuation retain their existing semantics; unsupported paths return INVALID_ARGUMENT.

    Mapping skips unselected aspects, parent resolution/permission checks and property conversion. Search name-only mapping uses getProperty rather than getProperties. Listings reuse FileInfo and skip extra mapper work, but the underlying Alfresco listing may still fetch metadata internally. Unit tests cover omitted repository calls, complete-response compatibility, content-store URL filtering, denied parents, deleted search results and client mask presence over gRPC. No throughput improvement is claimed yet.

    The runners select name/properties explicitly for listings, with matching REST id/name/properties selection and listingFields recorded in configuration. The selected 15:39 UTC baseline validates this workload on live ACS; historical full-response results stay separate. Remaining: controlled full-versus-projected measurements, search profiles and separate service-call, SQL, allocation and response-size profiling. Alfresco caches mean service calls do not necessarily correspond to SQL queries. Validate realistic ACLs and isolate the effect on throughput and p95. Benchmark the actual Vault include set and narrow `path` and `isLocked` reads. Compare equivalent official SDK responses on ACS and measure repository calls, throughput and p95.

2. **Follow-up: profile optimized listings with heterogeneous ACLs.**

    Sources: `restless-platform/.../GrpcFileFolderService.java`, `NodeMapper.java`.

    Implemented: listings reuse type/properties already returned in secured FileInfo objects, preserve complete snapshots when explicitly requested and cache both grants and denials for actual primary parents only within one page transaction attempt. Secondary associations still resolve their real primary parent; permission decisions are not shared between users, requests or retries. Existing calls retain exact totals; count_total=false skips counting and returns -1. Unit tests cover full snapshot equality, permission context, denied parents, transaction retries and client wire compatibility.

    The runner prepares a stable 1,000-document folder. Historical runs measured full-response pages; new runs explicitly select name/properties. Live before/after exact-count runs are retained under ignored benchmark-results/listing-before-20261128 and listing-after-20261128; list-no-count is reported separately as a gRPC-only workload. Remaining work: profile SQL, allocations and ACL filtering on larger folders with realistic mixed permissions. Service call reduction alone does not imply the same reduction in database queries.

    Observed on 2026-11-28 with 100-node pages and three repetitions: median gRPC exact-count throughput increased by 28.4% at concurrency 1 and 39.6% at concurrency 4. The unchanged REST control improved by 11.0% and 6.5%, so not all variation can be attributed to the mapper. Skipping counts added 17.2% and 13.2% over the optimized exact-count profile. All timed pages returned 100 entries without errors. These local warm-cache results are exploratory, not statistical guarantees; comparison.md in the after-run directory records the details.

3. **High priority: avoid repeated text extraction and offer text streaming.**

    Sources: `restless-platform/.../ContentFetcher.java`, `GrpcContentService.java`.

    Implement the bounded extraction reuse described in code review item 3. Additionally, consider streaming extracted UTF-8 text so sequential consumers can use one extraction and one RPC instead of repeatedly reopening and paging the representation. Preserve character boundaries, cancellation and backpressure; recheck access for every new request and invalidate cached output when the content changes.

4. **High priority for bulk workloads: add bounded batch operations.**

    Sources: `proto/restless/v1/alfresco.proto`, platform service adapters and Java clients.

    Reading or updating many nodes currently requires individual RPCs, ticket validations and transactions. Add batch reads and writes with bounded request/response sizes and explicit transaction boundaries. Define ordering, per-item errors, partial success and retry semantics before implementation. Benchmark batch sizes and concurrency; avoid a single transaction spanning an entire import or export.

5. **Measure selective write responses on live ACS.**

    Compare the REST-aligned default response with identity-only and selected-field responses for node creation, updates, copy, move and content writes. Verify the default SDK DTOs against native REST responses and measure repository lookups, response sizes and latency. Use an explicit empty gRPC field mask to measure identity-only responses.

6. **Follow-up: measure hybrid upload staging and large-file I/O.**

    Sources: `restless-platform/.../GrpcContentService.java`, `NodeWriter.java`.

    Implemented: small uploads retain immutable chunks in memory up to protoalf.upload.memory-threshold-bytes (default 1 MiB); larger uploads spill into a configurable directory. Aggregate memory payload, temporary bytes and admitted upload counts are bounded independently. Memory pressure falls back to disk; exhausted admission/storage quotas return RESOURCE_EXHAUSTED. Sealed sources reopen for every repository transaction attempt; cleanup covers success, failures, cancellation and shutdown. Settings use Alfresco properties, not MCP application.yml. Details and operational limits are in doc/UPLOADS.md. No live upload benchmark was run.

    Upload clients now cancel unfinished RPCs on source failures, reject terminal success without a response and wait for gRPC readiness before pulling data. Disk spools use locked owner directories with abandoned-file recovery. Failed deletions are retried while retaining quota and admission capacity.

    Remaining: add explicit opt-in upload workloads and measure receive/staging/commit time, allocations and disk I/O across small/medium/large files and concurrency levels. Large uploads still spool and reread into the content store. Evaluate a more direct content-store promotion path only if it preserves retryable input, rollback behavior and orphan cleanup. Test real Alfresco rollback/cancellation and storage exhaustion. Benchmark execution remains user-controlled.

7. **Medium priority: separate concurrency limits by workload.**

    Sources: `restless-platform/.../GrpcServer.java`, `ContentDownloads.java`, `GrpcContentService.java`, and `ContentFetcher.java`.

    Repository RPCs share a worker pool, while synchronous text transformations can occupy workers needed by short metadata calls. Downloads already have a dedicated bounded executor and transport backpressure, but their concurrency is tied to the repository thread setting. Make repository, transfer and transformation limits independently configurable where appropriate. Size them against the database connection pool, storage and transform capacity; validate mixed-workload latency and overload behavior rather than simply increasing thread counts.

8. **Bound history expansion and maintenance transactions.**

    Sources: `restless-platform/.../GrpcVersionService.java`, `GrpcNodeArchiveService.java`.

    Version history always returns every version with a complete frozen-node snapshot. Add a metadata-only mode and optional snapshot expansion, and investigate bounded history retrieval for documents with many versions. For trashcan purges, implement the bounded background processing described in code review item 4 instead of collecting all references and purging them in one transaction.

9. **Extend the REST versus gRPC benchmark and server profiling (partially completed).**

    Sources: benchmark tooling, live ACS test infrastructure and CI reporting.

    Completed: the read-only harness in `restless-client/src/test/benchmark/run.sh` supports full-node reads, first-page listings, binary transfers and a separate gRPC-only paged-text scenario, with preflight checks, warmup, concurrency, repetitions, raw samples and JSON summaries. It is tested against fake HTTP/gRPC servers, and live ACS runs have exercised node reads, listings and downloads. Instructions are in `doc/BENCHMARK.md`.

    Completed: `./run-benchmark.bb` builds/tests the project, recreates Docker, prepares stable 10 KiB/1 MiB/100 MiB fixtures and a populated listing folder, writes aligned terminal, Markdown and JSON reports and stops containers while retaining volumes. The full lifecycle has been validated against live ACS. It compares absolute throughput (MiB/s for downloads, nodes/s for listings) and p95 against a saved baseline and can fail on a configurable regression threshold. Exact-count listings and the gRPC-only no-count profile are separate workloads; both now select name/properties and require a new baseline. Results and raw samples are kept in ignored `benchmark-results/` directories; no baseline is committed. Runs use warm caches on localhost. The automated Docker runner now compares REST HTTP with gRPC plaintext through a benchmark-only Compose override; normal startup retains TLS. Historical TLS measurements require separate baselines. The plaintext profile was validated against live ACS on 2026-11-29 with four channels and all three download sizes (48 measured requests without errors); this short lifecycle check is not a performance baseline.

    The name/properties baseline is selected through benchmark-results/baseline-name-properties (15:39 UTC run); keep historical full-response reports separate. Before implementing extraction caching, establish a live PDF/Office text-extraction baseline: binary download results do not measure transformation cost. Add automated node-read, search, write, upload, bulk/batch and version-history workloads as the corresponding optimizations are introduced.

    Outstanding: controlled cold-cache runs, detailed SQL/GC/allocation and queue profiling, and performance result reporting in CI. Docker CPU/memory/I/O sampling is already available, but does not replace that profiling. Repeated runs have shown variation, so confirm suspected regressions on the same idle host rather than treating a single threshold failure as proof.

    Compare equivalent operations with the same user permissions, response fields, content, cache conditions and consistency requirements. Cover metadata reads, large-folder listing, search, writes, bulk workloads, binary transfers and text extraction. Record nodes/s, MB/s, p50/p95/p99 latency, errors, SQL activity, CPU, allocations/GC and queue saturation across concurrency levels, with cold and warm caches. Separate transport savings from reduced repository work; use the baseline to validate the priorities above and detect regressions.

10. **Measure adaptive download buffers and tune streaming allocations.**

    Source: `restless-platform/.../ContentDownloads.java`.

    Implemented: lazy buffers use positive content size capped at 1 MiB, with an 8 KiB fallback for zero/unknown size. A 10 KiB download uses a 10 KiB buffer; streams still read to EOF regardless of the metadata hint. Tests cover partial reads, empty streams, inconsistent sizes and very large size hints; existing backpressure and cancellation tests remain in place. The selected 15:39 UTC baseline exercised downloads successfully; allocation savings and isolated before/after performance remain unmeasured.

    Remaining: measure allocations/GC, throughput and p95 on 10 KiB / 1 MiB / 100 MiB fixtures and mixed workloads. Confirm reduced buffer allocation improves small-request behavior without hurting large transfers. Profile ByteString copies and compare chunk sizes only if measurements justify further changes.

    The opt-in `download-profiling` build captures storage reads, readiness wait, executor queue delay and time and allocations around `ByteString.copyFrom`. The standard platform JAR excludes the instrumentation. On 2026-12-09, the 100 MiB run with four channels and concurrency 4 showed median readiness wait of 223 ms, storage and copying of 64 ms each, and executor queue delay of 42 ms. The standard-build 1/4/4/1 comparison is complete. Four channels improved gRPC throughput by 21% at concurrency 4 and reduced it by 10% at concurrency 1. Collect the concurrency 1 diagnostic profile described in `doc/BENCHMARK.md`. If readiness wait still dominates, test HTTP/2 flow-control settings. If copying and allocations dominate, compare 64, 256 and 1,024 KiB chunks at a fixed channel count. Change one parameter per experiment. Require a repeatable gain without regressions in single-download p95, memory use, or official SDK behavior. Include cancellation and byte-range checks.

11. **Measure the cost of per-call diagnostic logging.**

    Sources: Docker dev-log4j/dev-log4j2 overrides, Compose settings and CallLoggingInterceptor.

    Implemented: Docker uses INFO for the platform by default instead of DEBUG, removing one diagnostic log line per successful RPC. PROTOALF_LOG_LEVEL=debug restores detailed RPC logging. Error and lifecycle logs retain their existing severity. The former 14:33 UTC baseline confirms DEBUG success logging; the selected 15:39 UTC baseline records serverLogLevel=info. Keep INFO fixed for subsequent regressions. These historical runs do not isolate logging overhead from other changes or host variation.

    Remaining: compare the same baseline workload with INFO and DEBUG, examining throughput, p95, CPU and log I/O. Keep logging consistent for subsequent code comparisons; do not attribute reduced logging overhead to faster repository operations.
