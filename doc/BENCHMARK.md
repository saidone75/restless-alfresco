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

# REST/gRPC repository benchmark

Opt-in, read-only end-to-end benchmark in the client's test sources. It is not packaged in the client JAR and does not run during normal Maven tests or CI. The ordinary `*Test` classes verify the harness against local fake HTTP/gRPC servers; their timings are not ACS performance results.

The low-level runner requires JDK 21+, Maven and a running ACS instance with the matching restless-alfresco platform module. It does not start Docker, create/edit/delete fixture nodes, or clear caches. The automated wrapper below handles Docker lifecycle and download fixtures.

## Automated Docker regression run

Requires JDK 21+, Maven, Babashka 1.13+ and Docker Compose v2.24.4+ (for `!override`). From the repository root:

```bash
./run-benchmark.bb
```

The same runner is also available as `bb benchmark`. This command builds and tests all Maven modules, rebuilds the ACS/MCP images, recreates the development stack, waits for authenticated ACS access, prepares fixtures and runs download benchmarks. It then stops the stack with `docker compose down`, including on benchmark failures or Ctrl+C. Database/content/certificate volumes are retained. It takes ownership of the development stack even when it was already running; use it when that stack can be restarted and stopped. A build failure before startup leaves the existing stack untouched.

The corpus is fixed: **small 10 KiB, medium 1 MiB, large 100 MiB**, with deterministic, poorly compressible bytes. Fixtures are created once under the benchmark user's home in `Benchmark` and reused. Fixture names and generation are versioned; a different corpus version requires a new baseline. Existing content is never overwritten: sizes and preflight SHA-256 fingerprints must match. Upload preparation is outside measurements. The default user is `mcp`, with `BENCH_PASSWORD` falling back to `MCP_ALFRESCO_PASSWORD` or the stack default `example`. For a custom Compose password, export `MCP_ALFRESCO_PASSWORD` before running; `BENCH_USERNAME`/`BENCH_PASSWORD` can select another existing repository user. The orchestrator always targets the local stack on REST 8080 and gRPC 9090 and uses gRPC plaintext through `docker/docker-compose.benchmark.yml`. This override explicitly permits plaintext on the container network and publishes gRPC only on host loopback. Normal stack startup retains TLS; the low-level runner still supports TLS through `BENCH_GRPC_CA`.

Defaults use concurrency **1,4**, three repetitions, 100 measured requests/20 warmups per cell for small and medium files and listings, and 8 requests/4 warmups for large files. Both download and listing scenarios run by default. Results go to `benchmark-results/<UTC timestamp>/`, which survives Maven clean and is ignored by Git:

- `report.md`: REST/gRPC throughput table, gRPC/REST ratios, p95 latency, outcome and optional baseline comparison.
- `report.txt`: aligned terminal tables with borders and right-aligned numeric columns; printed automatically at the end of the run. Markdown tables are padded for readable source as well.
- `summary.json`: medians, throughput min/max across repetitions, fixture hashes and comparison results.
- `<size>/report.json` and `samples.csv`: original per-repetition reports and individual samples.
- Build/startup/shutdown logs, ACS discovery, container image identities and sampled Docker CPU/memory/I/O metrics.

Create a named baseline, then compare a later revision:

```bash
./run-benchmark.bb --output=benchmark-results/baseline
./run-benchmark.bb --baseline=benchmark-results/baseline --threshold=15
```

Comparison uses absolute throughput and p95 latency for **each protocol and concurrency**, rather than only their ratio. A throughput drop or p95 increase over the threshold fails the run. Parameters, corpus fingerprints and benchmark user must match; baseline files use this orchestrator's `summary.json` format. No baseline is replaced automatically. Exit codes are **0** for success, **2** for a detected regression, **1** for setup/test/cleanup failures, and **130** for interruption. Existing output directories are rejected.

The selected local baseline is `benchmark-results/2026-11-29T15-39-23.112006741Z/`, available through the fixed local symlink `benchmark-results/baseline-name-properties`. It completed 3,696 measured requests without errors, using plaintext, four content channels, name/properties listings, INFO logging and three repetitions. Download byte counts and successful cleanup were verified. The source revision is `82d3927d574456109835976fc57c872212c975ad`, with a clean working tree. Both paths are ignored by Git; the alias is advanced only on explicit request. The previous 14:33 UTC baseline remains retained at its original path. To compare subsequent changes with the selected baseline:

```bash
./run-benchmark.bb --grpc-channels=4 --baseline=benchmark-results/baseline-name-properties
```

Docker platform logging defaults to `info`, avoiding a DEBUG line for every successful RPC while retaining lifecycle, client-error and server-error logs. Use `PROTOALF_LOG_LEVEL=debug ./run-benchmark.bb ...` to restore detailed RPC diagnostics. The old 14:33 UTC baseline used per-call DEBUG output; the selected baseline records `serverLogLevel: info`. This metadata stays outside regression configuration, so keep the level fixed explicitly in later comparisons. The historical runs are not a controlled INFO/DEBUG experiment and do not isolate logging overhead from host variation or other changes.

These are exploratory warm-cache runs, not statistical significance tests. Compare on the same idle host, inspect per-repetition variation and rerun suspected regressions. REST uses HTTP and the automated Docker benchmark uses gRPC plaintext. TLS runs need a separate baseline: transport settings are part of configuration and incompatible baselines are rejected. Metrics are sampled from Docker; SQL/GC profiling and cold-cache orchestration remain separate work.

`./run-benchmark.bb --help` lists tuning options. For a faster lifecycle smoke test:

```bash
./run-benchmark.bb --requests=4 --large-requests=4 --warmup=4 --large-warmup=4 --repetitions=1
```

Babashka automation tests run without Docker using `bb test:benchmark`.

The benchmark-only plaintext profile was validated against live ACS on 2026-11-29 with four channels, all three file sizes, concurrency 1/4 and one short repetition: all 48 measured requests succeeded. This lifecycle smoke test is not a throughput baseline. Logs and reports are retained locally under ignored `benchmark-results/plaintext-smoke-20261129/`.

### Listing measurements

The runner also prepares a separate `Benchmark/listing-v1-1000` folder containing 1,000 stable, named documents with title and description metadata. Existing nodes are reused and unexpected or modified fixture data is rejected. The fixture fingerprint includes ordered IDs, names, types, metadata and aspects. `--listing-items` changes the population (up to 10,000); `--page-size` selects 1..1000 entries per page. Listing reports use **nodes/s** and per-page p95, not content MiB/s.

```bash
./run-benchmark.bb --scenarios=list --output=benchmark-results/listing-baseline
./run-benchmark.bb --scenarios=list --baseline=benchmark-results/listing-baseline
./run-benchmark.bb --scenarios=list,list-no-count
```

`list` now requests **name and properties**, plus the node reference, with exact totals in both REST and gRPC. gRPC explicitly selects `name,properties`; REST uses `include=properties&fields=id,name,properties`, following Alfresco's [field selection semantics](https://github.com/Alfresco/rest-api-explorer/blob/master/src/main/webapp/definitions/alfresco-core.yaml). Type, aspects and parent are not requested. `list-no-count` uses the same projection as a separate gRPC-only workload, skips exact counting and returns `totalItems=-1`. Older servers may ignore field/count selection, so rebuild the platform before measuring this profile.

Both runner reports record `listingFields: ["name", "properties"]`. The selected 15:39 UTC baseline validates this projected workload against live ACS. The automated runner rejects historical configurations without this selection. Earlier full-node listing results remain separate historical measurements and are not direct regression references for the projected workload.

The Java client exposes `list(parent, skipCount, maxItems, false)` to skip counts. The existing three-argument overload leaves the wire option absent and retains exact totals. The platform reuses metadata from secured `FileInfo`. Parent resolution and its request-local permission cache are used only when `parent_ref` or `*` is selected; the new benchmark omits both. There is no cache shared between users, calls or transaction retries.

Pages are separate reads ordered by name. Concurrent creates, deletes or renames can shift offsets, causing omissions or repeated entries across pages; this API does not provide a repository snapshot. Keep fixtures unchanged during measurements. Stable traversal requires quiesced mutations or an application-level snapshot; restarting alone does not provide snapshot isolation.

## Run

From the repository root, start the existing development stack if needed:

```bash
./run-docker.sh build_start
```

Use a stable corpus of existing document IDs and a folder the same user can read through both APIs. For meaningful listing tests, use a folder containing at least `--page-size` entries. For extraction tests, include PDF/Office documents as well as a plain-text control. Use separate runs for different document formats/sizes and ACL profiles.

Configure endpoints and credentials; credentials are not command-line options or report fields:

```bash
export BENCH_USERNAME=mcp
read -rsp 'Alfresco password: ' BENCH_PASSWORD
export BENCH_PASSWORD
export BENCH_REST_URL=http://localhost:8080/alfresco
export BENCH_GRPC_HOST=localhost
export BENCH_GRPC_PORT=9090

# Use the current stack's CA, rather than an unrelated example certificate.
docker compose -f docker/docker-compose.yml exec -T acs cat /grpc-certs/ca.crt > /tmp/restless-benchmark-ca.crt
export BENCH_GRPC_CA=/tmp/restless-benchmark-ca.crt
```

`BENCH_GRPC_AUTHORITY` optionally overrides the verified TLS hostname. A missing/empty CA selects plaintext, which the platform accepts only on loopback. HTTPS REST endpoints use the JDK trust store. The default stack uses plaintext REST and TLS gRPC: record this difference when interpreting results.

```bash
./restless-client/src/test/benchmark/run.sh \
  --nodes=DOCUMENT_ID_1,DOCUMENT_ID_2 \
  --folder=FOLDER_ID \
  --scenarios=node,list,download \
  --concurrency=1,4,8 \
  --requests=200 --warmup=20 --repetitions=3 \
  --output=restless-client/target/benchmark/baseline-reads
```

Measure the current repeated-extraction path separately, before implementing a cache:

```bash
./restless-client/src/test/benchmark/run.sh \
  --nodes=PDF_DOCUMENT_ID \
  --scenarios=text --protocols=grpc \
  --text-chunk-bytes=100000 \
  --concurrency=1,4 --requests=30 --warmup=5 --repetitions=3 \
  --output=restless-client/target/benchmark/baseline-text
```

Repeat with larger text slices (up to `2097152`) to quantify the effect of repeated extraction/RPCs. Keep the corpus, user, ACS settings, chunk sizes and hardware identical for before/after cache comparisons. Plain-text controls help separate extraction work from paging/transport overhead.

Run `run.sh --help` for all options. `--requests` and `--warmup` count total operations per protocol/scenario/concurrency/repetition cell, not per worker. Existing result directories must be empty; use a new output directory for each run. Build artifacts and default results remain under ignored `target/` directories.

## Configurable production content channel pool

`AlfrescoGrpcChannels.createPool(host, port, ca, authority, size)` creates an owning pool with 1..64 reusable channels. Its `primary()` channel is borrowed by metadata and authentication clients; `ContentServiceClient` receives the pool itself. All clients share one ticket provider. Each content RPC selects a channel round-robin once, and streaming messages remain on that RPC's channel. The bound controls channel count, not a maximum number of concurrent HTTP/2 streams.

```java
try (val pool = AlfrescoGrpcChannels.createPool("localhost", 9090, ca, "", 4)) {
    val tickets = new AuthenticationServiceClient(pool.primary(), user, password, Duration.ofSeconds(30));
    val contents = new ContentServiceClient(pool, tickets, Duration.ofSeconds(30));
    contents.downloadContent(nodeRef, destination);
}
```

The application owns the pool and must stop callers before closing it. Clients never close borrowed channels or caller streams. `close()` waits up to five seconds total for graceful termination, then cancels remaining calls; `close(Duration.ZERO)` cancels immediately. Interrupts preserve the thread interrupt flag and force shutdown. Partially allocated pools are cleaned up if construction fails. Download failures cancel the remaining stream, downloads retry authentication only before payload is written, and uploads are never replayed. Stub credentials, compression, custom call options and interceptors are preserved on both upload and download paths.

MCP uses `alfresco.grpc.content-channels` / `ALFRESCO_GRPC_CONTENT_CHANNELS`; Docker exposes it as `MCP_GRPC_CONTENT_CHANNELS`. The default stays **1**, preserving a single shared channel without allocating an extra metadata channel. Setting **4** creates four channels total, not four plus a separate primary. The owning Spring bean closes the pool once on context shutdown. Invalid sizes fail startup before channel allocation.

```bash
MCP_GRPC_CONTENT_CHANNELS=4 ./run-docker.sh build_start
./run-benchmark.bb --scenarios=download --grpc-channels=1 --output=benchmark-results/content-single
./run-benchmark.bb --scenarios=download --grpc-channels=4 --output=benchmark-results/content-pool
```

Channel count is part of regression-run configuration: compare baselines with identical pool settings. To evaluate 1 versus 4, compare the separate reports as an explicit configuration experiment. A new baseline is needed when upgrading older runner report configurations that did not record channel count.

## Diagnosing shared-channel throughput

Both runners accept `--grpc-channels=1` (default) through `64` and exercise the production pool for content RPCs. Metadata and authentication stay on its primary channel. Warmup and request counts must cover the content channel count. Configuration records the content pool size; per-cell summaries report one routing channel for metadata operations and the configured pool size for content operations.

To isolate connection sharing, compare `--grpc-channels=1` and `--grpc-channels=4` on the same 100 MiB fixture with `--protocols=grpc --concurrency=1,4`, identical TLS and warmup settings, and separate output directories. Repeat in 1/4/4/1 order to reduce ordering effects. Check established TCP connections while the runner is active, and compare per-repetition throughput and p95 rather than assuming multiple logical channels imply independent connections. The local harness test explicitly verifies four distinct transport connections.

Keep worker limits, chunk size, flow-control settings and TLS fixed. Use server profiling to distinguish transport readiness waits from storage and buffer-copy costs.

### Download profiling

Run the 100 MiB comparison first with the standard build. The Docker runner uses the same verified fixture, plaintext transport, REST control and concurrency 1/4 in every run. Use a fresh output prefix on the same idle host and revision.

```bash
set -e
trial=0
for channels in 1 4 4 1; do
  trial=$((trial + 1))
  PROTOALF_LOG_LEVEL=info ./run-benchmark.bb --scenarios=download --download-size=100MiB \
    --concurrency=1,4 --grpc-channels="$channels" --output="benchmark-results/download-trial-$trial"
done
```

Compare throughput and per-repetition p95 in each run's `100MiB/report.json`. Then run the diagnostic build with the channel count you want to inspect. Use separate invocations for concurrency 1 and 4 so each server profile describes one concurrency level.

```bash
for concurrency in 1 4; do
  PROTOALF_LOG_LEVEL=info ./run-benchmark.bb --scenarios=download --download-size=100MiB \
    --concurrency="$concurrency" --grpc-channels=4 --profile-downloads=true \
    --output="benchmark-results/download-profile-c4-w$concurrency"
done
```

The runner enables Maven's `download-profiling` profile for that build. The standard platform JAR omits the profiler classes and javac removes the guarded calls from the download code. Use a clean build when switching profiles.

The diagnostic report includes per-transfer median time spent opening, positioning and reading storage, waiting for gRPC readiness, waiting for an executor worker, and copying payloads with `ByteString.copyFrom`. It also records copy count, copied bytes and JVM thread allocation bytes around each copy when the allocation counter is available. These timers cover parts of the server transfer lifetime. Readiness wait includes notification and scheduling effects. Executor queue delay starts when submission is about to occur. Outcomes and individual samples are available in `download-profile.jsonl`. The summary uses completed full downloads of the selected size, including fixture preflight and warmup.

Use the standard runs for throughput and p95 comparisons because the diagnostic build adds timer, allocation-counter and logging overhead. If readiness dominates, test HTTP/2 flow control. If copying dominates, test one chunk size at a time with the same channel count and verify byte ranges, cancellation, memory use and single-download p95.

#### Diagnostic run on 2026-12-09

The instrumented build ran the 100 MiB workload locally with warm caches, plaintext gRPC, four channels, concurrency 4 and three repetitions. All 48 measured requests succeeded. Median throughput was 755.69 MiB/s for REST and 834.41 MiB/s for gRPC. Median per-repetition p95 was 615.02 ms for REST and 529.23 ms for gRPC. Throughput varied across repetitions, from 659 to 1,182 MiB/s for REST and from 686 to 899 MiB/s for gRPC.

Across 37 completed gRPC transfers including preflight and warmup, the median server lifetime was 488.74 ms. Readiness wait was the largest measured component at 223.33 ms, followed by storage at 64.06 ms, copying at 63.66 ms and executor queue delay at 42.37 ms. The median transfer used 100 copies and allocated 104,861,600 bytes around those copies. The profile includes notification and scheduling effects in readiness wait. Keep this run separate from the standard-build baseline and complete the controlled channel comparison before attributing the result to HTTP/2 flow control.

#### Standard-build channel comparison on 2026-12-09

The four 100 MiB trials used channel counts 1/4/4/1, the same fixture SHA-256, warm caches, plaintext gRPC and INFO logging. All 384 measured requests succeeded. Each row is the median of six repetitions. The local reports are under `benchmark-results/download-20261209T203024Z-*`.

| Channels | Concurrent | gRPC MiB/s | gRPC p95 ms | REST MiB/s | REST p95 ms |
|---:|---:|---:|---:|---:|---:|
| 1 | 1 | 675.85 | 195.05 | 227.10 | 531.08 |
| 4 | 1 | 609.86 | 200.91 | 259.15 | 448.73 |
| 1 | 4 | 749.32 | 589.02 | 455.85 | 1,087.71 |
| 4 | 4 | 906.86 | 489.13 | 221.46 | 2,362.98 |

With four concurrent downloads, the four-channel pool improved median gRPC throughput by 21% and reduced p95 by 17% in this series. With one download, throughput fell by 10% and p95 rose by 3%. The REST control varied substantially across trials. Keep the one-channel default and use the four-channel pool as a deployment option for concurrent transfers. The diagnostic profile at concurrency 1 is still pending.

### Local channel-pool experiment, 2026-11-28

A controlled gRPC-only run used the existing SHA-256-verified 100 MiB fixture, unchanged TLS/server settings, 16 requests and 4 warmups per cell, and three repetitions per profile. Pool sizes were executed in 1/4/4/1 order, giving six repetitions per channel-count/concurrency cell. All requests succeeded.

| Channels | Concurrent downloads | Median MiB/s | Median per-repetition p95 ms |
|---|---:|---:|---:|
| 1 | 1 | 701.83 | 157.17 |
| 4 | 1 | 691.95 | 179.85 |
| 1 | 4 | 773.42 | 559.51 |
| 4 | 4 | 1158.86 | 361.32 |

Four channels improved concurrent throughput by approximately 50% and reduced p95 by approximately 35%, while providing no benefit for one concurrent download. This supports a bottleneck in the shared-connection path; it does not isolate event-loop CPU, TLS processing or HTTP/2 flow control, nor establish that channels explain the entire earlier REST/gRPC gap. REST was not remeasured in this experiment.

Raw reports, samples, socket counts, startup/shutdown logs and `comparison.json` are retained locally under `benchmark-results/channel-probe-20261128T213004Z/` (ignored by Git). The stack was stopped afterwards and volumes preserved. This experiment preceded the production pool described above.

### Production pool validation, 2026-11-29

The production pool was measured with one and four channels, identical SHA-256-verified 10 KiB / 1 MiB / 100 MiB fixtures, concurrency 1/4 and three repetitions. All 4,992 measured requests succeeded and returned the expected byte counts. MCP also started successfully with each corresponding channel configuration. Both runs stopped Docker afterwards and retained volumes.

With four concurrent downloads, median gRPC throughput changed from 219 to 301 MiB/s for 1 MiB files (+37.3%) and from 533 to 685 MiB/s for 100 MiB files (+28.7%); the latter's median per-repetition p95 fell from 781 to 651 ms. Single-download and small-file results were mixed. The unchanged REST control varied substantially (100 MiB concurrent throughput fell from 633 to 387 MiB/s), so these local warm-cache measurements do not establish an optimal default or isolate the pool's contribution. Keep the default at one channel pending representative workload measurements.

Full reports and samples are retained locally under `benchmark-results/production-pool-1-20261129/` and `benchmark-results/production-pool-4-20261129/`; `comparison.md` and `comparison.json` in the latter explicitly compare configurations rather than applying a same-configuration regression gate.

### Selected plaintext baseline, 2026-11-29, 15:39 UTC

The selected run used REST HTTP / gRPC plaintext, four production content channels, INFO logging, concurrency 1/4, warm caches and three repetitions. Authentication and listings used the primary channel only. Downloads used 100 measured requests / 20 warmups per cell, except 100 MiB files with 8 / 4; listings selected name/properties on 100-node exact-count pages from the stable 1,000-document folder. All **3,696 measured requests succeeded**. Raw reports confirm plaintext, expected download byte counts and no errors; Docker cleanup completed with volumes retained.

Values below are medians across repetitions; p95 is the median of per-repetition p95 values.

| File | Concurrent | REST MiB/s | gRPC MiB/s | gRPC / REST | REST p95 ms | gRPC p95 ms |
|---|---:|---:|---:|---:|---:|---:|
| 10 KiB | 1 | 1.21 | 2.63 | 2.18x | 15.52 | 4.66 |
| 10 KiB | 4 | 3.64 | 5.10 | 1.40x | 17.51 | 14.17 |
| 1 MiB | 1 | 128.38 | 135.31 | 1.05x | 10.82 | 15.29 |
| 1 MiB | 4 | 123.48 | 181.62 | 1.47x | 78.23 | 39.45 |
| 100 MiB | 1 | 458.02 | 731.16 | 1.60x | 252.43 | 146.88 |
| 100 MiB | 4 | 775.28 | 936.56 | 1.21x | 671.33 | 453.56 |

| Exact-count name/properties listing | REST nodes/s | gRPC nodes/s | gRPC / REST | REST p95 ms | gRPC p95 ms |
|---|---:|---:|---:|---:|---:|
| Concurrency 1 | 731.79 | 903.16 | 1.23x | 155.88 | 130.85 |
| Concurrency 4 | 1749.00 | 2093.05 | 1.20x | 270.54 | 217.87 |

gRPC led throughput in all eight profiles, but single-worker 1 MiB download p95 was higher than REST (15.29 versus 10.82 ms). Higher throughput does not imply better tail latency. These local warm-cache measurements are the selected regression reference, not a controlled attribution of gains to INFO logging, adaptive buffers, projection or the channel pool. Historical full-response listings and TLS runs remain separate workloads. Repeated runs and representative mixed/WAN profiling are still needed.

Artifacts are retained locally under ignored `benchmark-results/2026-11-29T15-39-23.112006741Z/` and the fixed alias `benchmark-results/baseline-name-properties/`. The harness recorded Java `25.0.5.1`, revision `82d3927d574456109835976fc57c872212c975ad`, a clean working tree and `serverLogLevel: info`. The former baseline `benchmark-results/2026-11-29T14-33-00.406549931Z/` is retained unchanged. No upload workload ran: this validates startup with hybrid staging and the read workloads, not upload throughput, staging I/O or real transaction rollback.

## Workloads and comparability

| Scenario | REST | gRPC | One timed operation |
|---|---|---|---|
| `node` | Get node with `include=properties,aspectNames` | `NodeService.GetNode` | Retrieve/decode a full node response |
| `list` | First children page, name ascending, fields id/name/properties | `FileFolderService.List`, fields name/properties, same page size | Retrieve/decode one page; units are returned nodes |
| `download` | Original `/nodes/{id}/content` | `ContentService.DownloadContent` | Consume the entire binary stream into a counting sink |
| `text` | Not run | Repeated `ContentService.GetReader(text=true)` | Read the entire extracted UTF-8 document across all pages |

The runner authenticates both protocols outside measurements, reuses tickets/connections, cycles deterministically through the supplied node IDs, warms each cell, and reverses protocol order on alternating repetitions. Authentication renewal during a timed operation is included if it occurs.

When both protocols are selected, preflight checks compare node IDs, names, types and non-system aspects, ordered folder page identities, and complete binary SHA-256/size fingerprints. Preflight aborts on mismatches. Binary hashing occurs only in preflight; timed downloads stream without retaining entire files or hashing them. No content or credentials are written to results. Keep the corpus unchanged during the run; there is no repository snapshot or per-request integrity hash.

The node-read scenario still compares complete snapshots; listings now compare name/properties projections. Responses are not byte-identical: REST excludes some system metadata and exposes some fields differently. Listing preflight compares ordered references and names, while node preflight also checks type and non-system aspects. Preflight does not claim that every property has an equivalent representation. REST and gRPC may also differ in repository-side ancillary work, such as download activity recording. This is a service-stack baseline, not proof that one wire format alone is faster. Keep projected listing baselines separate from historical full-response results.

### Selecting listing and search response fields

`ListChildrenRequest.fields` and `SearchRequest.fields` accept a `google.protobuf.FieldMask` relative to each returned `Node`. Supported paths are `node_ref`, `name`, `type`, `aspects`, `properties` and `parent_ref`. The server always includes `node_ref`. An absent mask returns **name, type and properties**, an explicit empty mask returns references only, and a single `*` explicitly requests the complete node. Individual property keys, nested paths and other unknown paths return `INVALID_ARGUMENT`. Omitted fields contain their Protobuf defaults; the response is a projection, not evidence that those values are absent in the repository.

```java
val fields = FieldMask.newBuilder().addPaths("name").addPaths("type").build();
val page = files.list(parentRef, 0, 100, true, fields);
val matches = search.query("TYPE:cm:content", "afts", 0, 100, List.of(), fields);

// Request all snapshot fields explicitly.
val all = FieldMask.newBuilder().addPaths("*").build();
val fullPage = files.list(parentRef, 0, 100, true, all);
val fullMatches = search.query("TYPE:cm:content", "afts", 0, 100, List.of(), all);
val fullNode = nodes.getNode(page.getEntries(0).getNodeRef());
```

Here `FieldMask` is `com.google.protobuf.FieldMask`; `files`, `search` and `nodes` are the corresponding shared Java service clients. No selection changes content-download behavior. Full node snapshots contain content metadata, not document bytes; use `ContentServiceClient.downloadContent` for the binary content.

Field selection is a transport extension to Alfresco operations. It skips omitted mapper work and property serialization, preserving secured listing/search, pagination, count selection and parent permission filtering. Name-only search reads `cm:name` without mapping all properties. FileInfo-backed listings still use Alfresco's normal listing operation, which may fetch metadata internally even when omitted from the response. Clients omitting fields receive the new name/type/properties default, including older clients. Older servers ignore the new fields and return full nodes. Consumers needing aspects or parent_ref must request them or * explicitly when upgrading. Selection is not an authorization mechanism. Neither * nor getNode includes ACLs; a separate PermissionService adapter is tracked in doc/TODO.md. There is no new RPC or service registration; existing List/Query dispatch carries the added request fields.

The automated benchmark now explicitly selects name/properties for listings. Live projected listing/search throughput, allocation and SQL measurements remain follow-up work; the historical tables above describe full snapshots.

### Adaptive download buffers

The download pump allocates its reusable buffer lazily, sizing it to positive content length up to the existing 1 MiB chunk limit. A 10 KiB document therefore uses a 10 KiB buffer instead of 1 MiB. Zero or unknown/negative sizes use an 8 KiB fallback. Metadata is only an allocation hint: the pump reads until EOF even when the actual stream exceeds that size. Missing content still completes without opening a stream, and readiness/cancellation behavior is unchanged. Tests cover short reads, empty content, inaccurate size hints and bounded allocation for very large sizes. Live throughput, allocation and p95 comparisons remain to be run; no performance gain is claimed from unit tests.

Uploads now use [configurable hybrid memory/disk staging](UPLOADS.md). This read-only harness does not measure uploads; download and listing results do not establish upload improvements. Add a separate opt-in mutation workload with fixture cleanup before comparing upload staging configurations.

`text` is deliberately gRPC-only: the public REST original-content endpoint is not equivalent to synchronous text extraction. A rendition download must not be presented as the same workload without accounting for rendition creation and reuse. Its latency and byte throughput describe a whole extracted document, not a single slice; gRPC context deadlines cover the entire document operation.

## Results

Each run writes:

1. `report.json`: configuration (without secrets), client Git revision/runtime, corpus fingerprints, per-cell counts, errors, elapsed time, successful operations/s, units/s, content MiB/s and successful latency mean/p50/p95/p99/max in milliseconds. Non-content scenarios report zero content bytes; these are not wire-byte measurements.
2. `samples.csv`: every timed attempt, including failures, latency in nanoseconds, units, content bytes and a sanitized error category. Warmup samples are excluded.

Percentiles use nearest rank and include successful requests only; failed latency samples remain in CSV. The process exits unsuccessfully on preflight, warmup or measured errors, and records an aborted/error outcome. A partial report retains completed cells. Do not treat low successful latency under heavy failure as an improvement. Compare repetitions individually and keep all raw samples.

The load generator is closed-loop: each worker waits for its operation to finish before starting another. Worker startup is excluded from elapsed measurement, and latency excludes queueing before a worker. This is throughput under fixed concurrency, not an open-loop arrival-rate/SLO test; coordinated omission is not corrected.

## Cache and server measurements

These are warm-cache runs: preflight and warmup already touch the corpus. `--label` is only an annotation and does not reset any cache. Cold-cache experiments require a separately controlled procedure for ACS, database, content store and OS caches; do not compare the first protocol's cold run with the second protocol's warmed run.

Save the ACS/platform revision, user permission profile, fixture sizes/formats, JVM/container settings, host resources, and any background workload alongside results. The runner records the client revision, not the deployed server revision. Observe ACS/database/transform CPU, SQL activity, GC, storage I/O and queue saturation independently; this harness does not infer them from client latency. For example, run `docker stats` in another terminal and use the same server instrumentation for every comparison.

No live baseline is checked into this repository. The automated Docker runner prepares download and populated-listing fixtures; search, mutations, bulk/batch operations, version histories, cold-cache orchestration and detailed server profiling are follow-up work. Establish this read-only baseline first, then extend scenarios while preserving equivalent response fields, permission checks and transaction semantics.
