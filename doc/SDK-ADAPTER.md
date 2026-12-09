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

# Alfresco SDK adapter

`restless-sdk-adapter` targets **Alfresco Java SDK 7.x**, using its original `NodesApi`, `AuthenticationApi`, `PeopleApi`, `GroupsApi`, `SearchApi`, `VersionsApi` and `TrashcanApi` interfaces, DTOs and Spring `ResponseEntity` results. Java 17+ is required. Compatibility across SDK minor releases still requires validation; keep the application's SDK starter version aligned with the adapter's `alfresco-sdk.version` Maven property.

This is an initial, partial implementation. **Unsupported operations and options return Feign exceptions with status 501 and a JSON error envelope. There is no REST fallback.** Matching interface signatures does not yet imply complete REST semantic parity.

| SDK operation | Implemented subset |
|---|---|
| `getNode` | Default complete metadata snapshot or explicit flat field selection; supports relative paths under the supplied node |
| `listNodeChildren` | Default basic metadata, pagination, exact totals and name order in both directions; supports relative paths, source expansion, file/folder filters, property/aspect includes and flat field selection |
| `deleteNode` | Archive by default or permanently delete as the owner or an administrator, returning 204 |
| `getNodeContent` | Single-use Resource with MIME type, length, disposition and Last-Modified when available. Supports one byte range (206 or Feign 416), If-Modified-Since (304) and inline preview for selected MIME types. |
| `updateNodeContent` | Streams the SDK byte array to replace existing content. Major version, version comment and rename options return 501. Requires a platform with ReplaceContent. |
| `createNode` | Creates a file or folder with a name, type, optional aspects and scalar/list properties. Returns 201. |
| `updateNode` | Renames, changes type or merges supported properties. Supports aspect replacement and updates to direct ACLs and inheritance. |
| `copyNode`, `moveNode` | Copy or move to the supplied parent with an optional new name. Return 201 and 200 respectively. |
| `lockNode`, `unlockNode` | Native repository locking with SDK lock type, lifetime and expiration options |
| `checkoutNode`, `cancelCheckoutNode` | Native checkout returning the working copy and cancellation returning the original node |
| `createAssociation`, `deleteAssociation` | Create a typed peer association (201) or remove associations between the given nodes (204). Omit the deletion type to remove all matching associations. |
| `listTargetAssociations`, `listSourceAssociations` | Page outgoing or incoming peer associations, with optional `where=(assocType='cm:references')` filtering, node includes and field selection. |
| Other NodesApi operations | 501 before repository work |
| `createTicket`, `validateTicket`, `deleteTicket` | Native Alfresco ticket login, validation and revocation. Return 201, 200 and 204 respectively. |
| `PeopleApi.getPerson` | Native person lookup by ID or `-me-`, including `capabilities.isAdmin` and flat field selection |
| `GroupsApi.listGroupMembershipsForPerson` | Native person group lookup with pagination, sorting, filters, selected fields and optional `parentIds` and `zones` |
| `SearchApi.search` | Workspace AFTS/CMIS queries with pagination, hit scores, selected node fields and supported AFTS sorts |
| `VersionsApi.listVersionHistory`, `getVersion`, `getVersionContent` | Projected frozen history, lookup by label and streamed version content |
| `VersionsApi.deleteVersion`, `revertVersion` | Delete by label with the native permission check and HTTP 422 for the last version. Promote a historical snapshot to a new minor or major version with an optional comment and field selection. Both mutations require an updated platform. |
| `TrashcanApi.listDeletedNodes`, `getDeletedNode`, `restoreDeletedNode`, `deleteDeletedNode` | Caller-scoped listing, archived metadata, restore to the original location and permanent purge |
| Other SDK API clients in opt-in Spring mode | 501, without calling the original Feign target |

SDK downloads support closed, open-ended and suffix byte ranges. Multipart ranges return 416. The platform resolves the range against the download size and streams only the selected bytes. It seeks directly when the content channel supports positioning and skips locally otherwise. Range requests require a platform that confirms the range in the download header. Older platforms yield 501 for range requests. Conditional requests require a platform that supplies the optional modification timestamp in the download header. Inline preview is limited to PDF, plain text, JPEG, PNG, GIF and WebP. Other MIME types use attachment disposition. Close the Resource stream after use.

Projected mutations require an updated platform. The dedicated RPCs apply changes and build the selected response in one transaction. Creation supports auto-rename and updates can replace the aspect list. Version settings and associations on writes remain unsupported. Property writes currently accept JSON strings, booleans, finite numbers, nulls and lists of these values. The repository validates them against its dictionary. Dictionary-specific conversions remain follow-up work.

## Node read representations

Single-node defaults include id, name, prefixed node type, file/folder classification, audit dates/users, readable parent id, content metadata, non-system aspects and properties. Listing defaults include the same basic metadata but omit properties and aspects unless requested with `include`. Content metadata contains MIME type/display name, byte size and encoding, never a content-store URL.

Supported includes are `properties`, `aspectNames`, and qualified property names such as `cm:title` (for selecting listing properties). Single reads always make all non-system properties/aspects available, as REST does. Optional metadata includes `path`, `permissions`, `definition`, `allowableOperations`, `isLink`, `isLocked` and `isFavorite`. Child listings also expose `association` through the SDK child DTO. A selection such as `fields=path` or `fields=isLocked` skips the default metadata lookups. The implemented listing filters are single predicates on isFile or isFolder. Other predicates and sort keys return 501. Relative paths use slash-separated names with an optional leading slash. Empty interior segments, dot segments and parent segments are rejected. The platform resolves the path, filters and sorts before paginating.

Supported flat fields are `id`, `name`, `nodeType`, `isFile`, `isFolder`, `createdAt`, `createdByUser`, `modifiedAt`, `modifiedByUser`, `parentId`, `content`, `properties` and `aspectNames`. Null, empty or blank selections use defaults. Comma-separated entries and combined selections are accepted. `fields` filters the available representation and does not implicitly enable listing includes: `fields=properties` alone does not fetch optional listing properties. Unknown field names are ignored, matching the REST bean filter; known unimplemented optional fields still return 501 instead of silently inventing data.

Properties retain scalar/list cardinality and numeric/boolean values, prefix QName values, use REST-style UTC date strings, omit null/empty scalar strings, and preserve empty lists. Top-level dates use the SDK's OffsetDateTime values. Native repository user lookup supplies display names and the REST fallback for missing/inaccessible people; multilingual text uses the repository content locale. System properties and values represented in top-level SDK fields are excluded from the properties object. Custom content-valued properties are not emulated and return 501; full content/HTTP semantics remain follow-up work. Deployment-specific custom REST person-property lookup configuration and caller-supplied locale/header behavior are not reproduced.

Blank/invalid node IDs and invalid pagination return 400. Pagination defaults are skipCount=0 and maxItems=100, with page sizes 1..1000; unknown totals are omitted rather than invented. An unreadable parent remains omitted under the shared service's permission filtering. For content calls, provide a shared ContentServiceClient bean or pass it to the three-argument GrpcNodesApi constructor. The SDK write signature requires a byte array, which is sent in bounded chunks without buffering a second whole copy. A download failure after the response is returned surfaces as an IOException during reading. The deadline covers the entire transfer.

The platform exposes optional typed `Node.metadata` for enriched read representations, selected explicitly through a Node field mask. Legacy core responses and `*` remain unchanged and do not perform these additional lookups. `GetNodeRequest.fields` now supports minimal id/name reads, and listings request only the required core fields plus metadata when needed. This increment requires matching client/platform code for enriched responses; older servers can still serve id/name projections, but missing metadata causes an explicit 501 for enriched requests rather than a misleading partial snapshot.

## Write response fields

Create, update, copy, move and content writes default to the standard Alfresco REST node representation. The gRPC response carries the reference, name, type and readable parent in the core fields, and the REST metadata in `Node.metadata`. Raw repository properties and aspects can be requested explicitly with a gRPC field mask. An empty mask returns only `node_ref`. The existing `*` mask returns the complete core snapshot, including raw properties and aspects. Request `metadata` explicitly when using a custom mask that needs the REST representation.

SDK writes use the SDK `fields` and supported `include` options to map the result to the original DTO. Content replacement forwards the field mask in its first streaming message. Unsupported REST expansions remain subject to the adapter's existing support limits.

## Existing SDK Spring Boot application

Add `org.saidone:restless-sdk-adapter:1.0-SNAPSHOT` alongside the existing `alfresco-acs-java-rest-api-spring-boot-starter` with the same concrete SDK version as the adapter. Provide shared `NodeServiceClient` and `FileFolderServiceClient` beans from `org.saidone.restless.client`, configured with the desired gRPC channel, shared ticket provider and deadlines. Their credentials determine the caller identity; Feign OAuth2/basic/delegated authentication is not automatically converted into gRPC tickets.

For applications running Spring Boot 4.2.0 with the Alfresco SDK starter, import the Spring Cloud 2026.0.0 BOM to align the starter's transitive Spring Cloud and OpenFeign dependencies. The `restless-examples` POM shows this setup.

Enable replacement in `application.yml`:

```yaml
restless:
  sdk:
    enabled: true
```

A complete runnable setup using the real SDK starter is available in [restless-examples](../restless-examples/README.md). Its `sdk` profile includes the shared client beans, YAML settings and original `NodesApi` calls; the default profile retains the direct gRPC example.

The auto-configuration replaces SDK `*ApiClient` bean products in place, preserving their Spring names, qualifiers and primary metadata. `NodesApi` and `NodesApiClient` injections therefore resolve the same gRPC adapter without registering a competing client. `AuthenticationApi` and `AuthenticationApiClient` likewise resolve the same ticket adapter. Other SDK API clients become explicit 501 clients until implemented. Missing required shared gRPC clients fail startup; they do not cause a REST fallback. In the default disabled mode, existing SDK beans are untouched.

Existing SDK calls use the same signatures:

```java
val response = nodesApi.getNode(nodeId, null, null, List.of("id", "name"));
val page = nodesApi.listNodeChildren(parentId, 0, 100, List.of("name ASC"),
        null, null, null, false, List.of("id", "name"));
```

For applications without the SDK starter, instantiate `new GrpcNodesApi(nodes, files)` directly or publish that object as a `NodesApiClient` bean. It borrows clients and channels; it never closes them.

## Person lookup

Configure a shared `PersonServiceClient` bean with the gRPC channel, ticket provider and deadline to enable `PeopleApi.getPerson` in Spring. Direct callers can construct `new GrpcPeopleApi(people)`. The lookup uses the updated platform's `PersonService` and runs Alfresco's native person lookup under the identity supplied by the client ticket.

The SDK returns `PersonEntry` with the native capabilities, profile, company and custom metadata. Pass null for the default response or request flat fields such as `List.of("id", "capabilities")`. Additional `PeopleApi` methods return 501.

## Groups for a person

Configure a `GroupServiceClient` Spring bean with the shared gRPC channel, ticket provider and deadline, and deploy a platform with the new `GroupService`. The SDK operation uses Alfresco's native person-group listing for a user ID or `-me-`. Alfresco authorizes self and administrators, resolves indirect memberships, and applies the native sort and `where` options before pagination. Defaults are `skipCount=0` and `maxItems=100`, with page sizes from 1 to 1000.

Select flat fields or include `parentIds` and `zones`. Includes for `description` and `hasSubgroups` and the other `GroupsApi` operations return 501.

## Alfresco Node Processor

Node Processor calls against Alfresco SDK 7.3.3 use the shared node, file/folder, search, archive, version and content clients. Add `NodeArchiveServiceClient` and `VersionServiceClient` Spring beans with the same channel, ticket provider and deadline. `ContentServiceClient` also serves historical content downloads. Deploy a platform with the new archive, version and permission RPCs.

`NodesApi.updateNode` uses a single mutation when the body includes direct permissions or inheritance. An explicit local list replaces the direct ACL; an empty list clears it, and an omitted list preserves it. Alfresco's secured permission service enforces authorization. The processor's workspace search field list is accepted; version and archive fields are absent from ordinary workspace hits.

Restoring a deleted node to an alternate destination and rendition operations remain unsupported. The archive service uses Alfresco's original-location restore behavior.

## Search


Register a `SearchServiceClient` Spring bean with the shared channel, ticket provider and deadline, or construct `new GrpcSearchApi(search)`. Deploy a platform with gRPC search score support for default SDK results. The adapter runs the query as the user identified by the shared ticket.

Vault's AFTS requests use the original SDK query and paging DTOs. Defaults are AFTS, `skipCount=0` and `maxItems=100`. The response contains result IDs, selected node metadata, relevance scores, continuation and the search engine's total when available. Nodes deleted since indexing are skipped, so a page's entry count may be below its requested size.

AFTS supports property and score sorts. CMIS uses the query's `ORDER BY` clause. The adapter supports flat fields and node metadata includes exposed by the search DTO. Advanced options such as facets, highlighting, filter queries, spelling suggestions and alternate scopes return 501.

## Ticket lifecycle




Provide an `AuthenticationServiceClient` bean when the SDK starter registers `AuthenticationApiClient`. Construct it with the shared gRPC channel and deadline. The credential-free client constructor is sufficient for all three operations.

- `createTicket(TicketBody)` uses the username and password in the request and returns the ticket and username. It does not change the credential provider for other APIs. Missing or blank credentials return 400 and rejected credentials return 403.
- `validateTicket()` and `deleteTicket()` use the ticket supplied by the Spring `TicketProvider` bean named `restlessSdkAuthenticationTickets`. The two methods have no arguments in the SDK. Supply a provider for the caller's current ticket. Direct callers can pass `TicketProvider.of(ticket)` when constructing `GrpcAuthenticationApi`. A missing ticket returns 400 and a ticket rejected by the gRPC interceptor returns 401. Neither operation retries using a replacement ticket. On successful deletion, the provider is notified to discard the revoked value.

Deploy an updated platform to enable validation and revocation. Both operations use the existing gRPC ticket metadata and are scoped to that exact ticket. Feign request interceptors are not used to select the ticket. Configure any sharing of a provider with node and content calls explicitly.

## Errors and compatibility limits

The default mapping uses the Feign exception hierarchy and a sanitized JSON body containing `error.statusCode` and `error.briefSummary`. It maps invalid arguments to 400, unauthenticated calls to 401, permission failures to 403, missing nodes to 404, conflicts to 409, other failed preconditions to 412, exhausted limits to 429, and unavailable or timed-out calls to 503 or 504. Unsupported operations return 501. Invalid byte ranges return 416 with `Content-Range` when the total size is known.

To customize errors derived from gRPC statuses and SDK range failures, register a Spring `ErrorDecoder` bean named `restlessSdkErrorDecoder`, or pass the decoder as the fourth argument to `GrpcNodesApi`. It receives an operation key such as `NodesApi#getNode` and a synthetic Feign response with a `grpc://restless/sdk/...` request URL. The response carries the mapped status, sanitized JSON and applicable headers. A returned runtime exception is propagated directly, a checked exception is wrapped in `UndeclaredThrowableException`, and null keeps the default mapping. Local validation errors and explicitly unsupported operations retain their standard Feign exceptions. Download errors after the resource has been handed off surface as I/O errors when reading the stream.

The adapter does not invoke Feign's `Retryer`, even if the decoder returns `RetryableException`. Unary SDK mutations and content replacement have one application-level submission. A rejected ticket is invalidated for the next operation. Reads retain the shared client's bounded ticket renewal. Alfresco transaction retries and gRPC transport behavior are separate. If supplying your own channel, avoid configured retry or hedging policies for mutation RPCs. An interrupted or timed-out write may already have committed, so check repository state before resubmitting.

SDK content responses supply MIME type, length, disposition, modification time and range headers where available. A matching `If-Modified-Since` produces a 304 response with no body. ETags, other HTTP conditionals and upstream HTTP headers are outside the current contract.

Contract tests use original SDK types, in-process gRPC services and Spring contexts, including FactoryBean products. They cover default node/list metadata, optional includes, field filtering, typed property/date/user mapping, minimal backend projections, pagination/deletion, preflight rejection of unsupported options, all remaining NodesApi methods returning 501, error mapping, opt-in/disabled wiring and absence of REST delegation. Live Alfresco comparisons and a matrix of SDK minor versions remain outstanding. No benchmark was run for this implementation.

## Caller isolation on live ACS

For separate service identities, create one credential-backed `AuthenticationServiceClient` per identity. Share that provider among the corresponding repository clients. Those clients can reuse the same gRPC channel.

The opt-in `SdkCallerIdentityTest` requires two distinct non-admin ACS users and two pre-existing nodes. Grant each user read access only to their own fixture. The test uses the SDK's People and Nodes interfaces to check `-me-`, successful reads, cross-user denials and renewal after revoking one ticket. It does not modify the node fixtures.

Set `RESTLESS_IDENTITY_USER_A`, `RESTLESS_IDENTITY_PASSWORD_A`, `RESTLESS_IDENTITY_NODE_A` and the corresponding `_B` variables. The gRPC endpoint defaults to `localhost:9090`. Set `RESTLESS_IDENTITY_HOST` and `RESTLESS_IDENTITY_PORT` to override it. Set `RESTLESS_IDENTITY_CA` to the CA certificate path for TLS. An unset CA selects plaintext for a local test endpoint.

```bash
RESTLESS_IDENTITY_IT=true mvn -pl restless-sdk-adapter -am \
  -Dtest=SdkCallerIdentityTest -Dsurefire.failIfNoSpecifiedTests=false test
```

For the local TLS development stack, set `RESTLESS_IDENTITY_SMOKE=true` instead. Use a regular user with a writable home as A and an administrator as B. The smoke case creates two temporary folders, verifies that the administrator can read both while the regular user cannot read the administrator's folder, and removes both fixtures. This case uses the same user and password variables and requires `RESTLESS_IDENTITY_CA`.

## restless-alfresco naming

Java packages, including generated stubs, use `org.saidone.restless`. The source contract is `proto/restless/v1/alfresco.proto`. Rebuild Java consumers with the updated imports. Spring consumers must use the `restless.sdk.*` property prefix and the `restlessSdkAuthenticationTickets` and `restlessSdkErrorDecoder` bean names where applicable.

The gRPC wire namespace is `protoalf.v1`. Alfresco settings continue to use `protoalf.*`, environment options use `PROTOALF_*`, and existing Alfresco module aliases, Compose project identity and benchmark fixture seeds preserve upgrade and baseline compatibility.
