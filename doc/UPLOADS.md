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

# Upload staging

`ContentService.UploadContent` stages the received bytes before opening the repository write transaction. Small uploads retain immutable Protobuf chunks in memory; larger uploads spill the received prefix to a temporary file and continue there. The node is created only after the client finishes sending. Every Alfresco transaction retry opens a fresh stream from the same sealed source, and the response is emitted after the transaction completes. The Java client still never replays an upload automatically.

Configure the **Alfresco server**, using `alfresco-global.properties` or the equivalent JVM `-D` properties:

```properties
# Per-upload payload threshold: 1 MiB. Zero disables in-memory staging.
protoalf.upload.memory-threshold-bytes=1048576
# Aggregate retained payload budget: 16 MiB. Memory pressure spills to disk.
protoalf.upload.max-memory-bytes=16777216
# Aggregate temporary spool budget: 8 GiB.
protoalf.upload.max-temp-bytes=8589934592
# Admitted uploads, including uploads in their final repository transaction.
protoalf.upload.max-concurrent=8
# Blank uses java.io.tmpdir; otherwise an explicit writable directory.
protoalf.upload.temp-directory=
```

These defaults are in the platform module's `alfresco-global.properties` and wired through its Spring context. For the development Docker image, site overrides can be placed in `restless-platform/src/main/docker/alfresco-global.properties` before rebuilding ACS. Paths refer to the container filesystem; mount suitable storage when required. MCP's `application.yml` does not control repository staging. Restart ACS after changing these settings.

The memory threshold is inclusive. A chunk that would exceed the threshold or the global memory budget triggers spilling rather than an error. More than 1,024 retained non-empty chunks also triggers spilling to bound fragmentation overhead. Empty chunks do not allocate storage. Chunks already on disk never move back to memory.

Memory accounting covers retained payload bytes, not total JVM heap, gRPC transport buffers, headers or object overhead. Temporary accounting covers staged file bytes, not free filesystem capacity or the final Alfresco content store. Budgets are shared by uploads in one content-service instance and remain reserved through transaction retries. The existing per-upload maximum is still 2 GiB. Admission and temporary-budget exhaustion return `RESOURCE_EXHAUSTED`; filesystem failures return `INTERNAL`.

Success, protocol errors, size errors, client cancellation and service shutdown release staging resources. The Java client cancels unfinished RPCs when source I/O fails or the caller is interrupted, and treats a successful transport close without a result as `DATA_LOSS`. The caller owns the source stream, so cancellation cannot interrupt a source read that is already blocking.

Disk staging uses a managed `restless-upload-spool` directory under the configured location. Each owner directory has a file lock. The first spill of an instance reclaims spool files in abandoned owner directories and skips owners whose locks are still held. Use a filesystem that supports file locking and dedicate the configured location to the Alfresco service account. Spools from older versions with the `alfresco-upload-*.tmp` naming convention are outside managed recovery.

Failed deletion retains the reserved bytes and a bounded admission slot. Cleanup retries before admitting an upload, before reserving disk space and on shutdown. Logs report pending file and reserved-byte counts and the number of files and bytes recovered from abandoned owners. A cancelled final transaction is checked before repository work and again before returning from its callback, but cancellation racing with commit does not guarantee rollback of a committed document.

Small uploads avoid temporary-file I/O. Large uploads still write the spool and then read it into Alfresco's content store; this change does not implement content-store promotion or zero-copy uploads. Tests cover threshold crossing, shared quotas, concurrent staging, repeatable sources, transaction retry, invalid Spring configuration and cancellation. The selected 2026-11-29 15:39 UTC baseline started ACS with this implementation and completed download/listing workloads, but did not measure uploads. Live upload benchmarks and before/after staging I/O profiling remain follow-up work.
