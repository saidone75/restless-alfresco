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

import com.google.protobuf.ByteString;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import lombok.val;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.Future;

import static org.junit.jupiter.api.Assertions.*;

class UploadStagingTest {

    @TempDir Path directory;

    private static ByteString bytes(String value) {
        return ByteString.copyFromUtf8(value);
    }

    private static String read(UploadStaging.Stage stage) throws IOException {
        try (val stream = stage.open()) {
            return ByteString.readFrom(stream).toStringUtf8();
        }
    }

    private long files() throws IOException {
        try (val paths = Files.walk(directory)) {
            return paths.filter(path -> path.getFileName().toString().endsWith(".tmp")).count();
        }
    }

    @Test
    void thresholdInclusiveMemorySourcesReopenWithoutCreatingAnyDirectory() throws Exception {
        val path = directory.resolve("unused");
        try (val staging = new UploadStaging(4, 8, 20, 2, path.toString()); val stage = staging.create()) {
            assertThrows(IOException.class, stage::open);
            stage.write(bytes("abc"));
            stage.write(bytes("d"));
            stage.seal();
            stage.seal();
            assertEquals("abcd", read(stage));
            assertEquals("abcd", read(stage));
            assertFalse(Files.exists(path));
            assertThrows(IOException.class, () -> stage.write(bytes("e")));
        }
    }

    @Test
    void crossingThresholdSpillsPrefixAndReopensUntilClosed() throws Exception {
        try (val staging = new UploadStaging(4, 8, 20, 2, directory.toString())) {
            val stage = staging.create();
            try {
                stage.write(bytes("abcd"));
                stage.write(bytes("ef"));
                stage.write(bytes("gh"));
                stage.seal();
                assertEquals(1, files());
                assertEquals("abcdefgh", read(stage));
                assertEquals("abcdefgh", read(stage));
            } finally {
                stage.close();
            }
            stage.close();
            assertEquals(0, files());
            assertThrows(IOException.class, stage::open);
        }
    }

    @Test
    void globalMemoryPressureSpillsAndReleasedMemoryCanBeReused() throws Exception {
        try (val staging = new UploadStaging(4, 4, 20, 3, directory.toString())) {
            val first = staging.create();
            val second = staging.create();
            first.write(bytes("abcd"));
            second.write(bytes("ef"));
            second.seal();
            assertEquals("ef", read(second));
            assertEquals(1, files());
            first.close();
            second.close();
            try (val next = staging.create()) {
                next.write(bytes("abcd"));
                next.seal();
                assertEquals("abcd", read(next));
                assertEquals(0, files());
            }
        }
    }

    @Test
    void temporaryQuotaAndConcurrentUploadLimitsReleaseOnAbort() throws Exception {
        try (val staging = new UploadStaging(0, 0, 4, 2, directory.toString())) {
            val first = staging.create();
            val second = staging.create();
            first.write(bytes("abcd"));
            assertEquals(Status.Code.RESOURCE_EXHAUSTED, assertThrows(StatusRuntimeException.class, staging::create).getStatus().getCode());
            assertEquals(Status.Code.RESOURCE_EXHAUSTED, assertThrows(StatusRuntimeException.class, () -> second.write(bytes("e"))).getStatus().getCode());
            first.close();
            second.write(bytes("efgh"));
            second.seal();
            assertEquals("efgh", read(second));
            second.close();
            assertEquals(0, files());
        }
    }

    @Test
    void failedSpillReleasesItsReservationAndPreservesOtherStages() throws Exception {
        val notDirectory = directory.resolve("file");
        Files.writeString(notDirectory, "existing");
        try (val staging = new UploadStaging(2, 2, 3, 1, notDirectory.toString())) {
            try (val stage = staging.create()) {
                stage.write(bytes("ab"));
                assertThrows(IOException.class, () -> stage.write(bytes("c")));
            }
            try (val next = staging.create()) {
                next.write(bytes("ab"));
                next.seal();
                assertEquals("ab", read(next));
            }
            assertEquals("existing", Files.readString(notDirectory));
        }
    }

    @Test
    void shutdownClosesUnsealedStagesAndRejectsFurtherUploads() throws Exception {
        val staging = new UploadStaging(0, 0, 20, 2, directory.toString());
        val stage = staging.create();
        stage.write(bytes("abc"));
        assertEquals(1, files());
        staging.close();
        staging.close();
        assertEquals(0, files());
        assertThrows(IOException.class, () -> stage.write(bytes("d")));
        assertEquals(Status.Code.UNAVAILABLE, assertThrows(StatusRuntimeException.class, staging::create).getStatus().getCode());
    }

    @Test
    void concurrentStagesShareOneMemoryBudget() throws Exception {
        try (val staging = new UploadStaging(4, 8, 24, 8, directory.toString())) {
            val workers = Executors.newFixedThreadPool(8);
            try {
                val tasks = new ArrayList<Future<UploadStaging.Stage>>();
                for (int index = 0; index < 8; index++) {
                    tasks.add(workers.submit(() -> {
                        val stage = staging.create();
                        stage.write(bytes("abcd"));
                        stage.seal();
                        return stage;
                    }));
                }
                for (val task : tasks)
                    assertEquals("abcd", read(task.get(5, TimeUnit.SECONDS)));
                assertEquals(6, files());
            } finally {
                workers.shutdownNow();
            }
        }
        assertEquals(0, files());
    }

    @Test
    void manyTinyChunksSpillBeforeRetainingAnUnboundedObjectList() throws Exception {
        try (val staging = new UploadStaging(10000, 10000, 10000, 1, directory.toString()); val stage = staging.create()) {
            for (int index = 0; index < 1025; index++) stage.write(bytes("x"));
            stage.seal();
            assertEquals(1, files());
            assertEquals("x".repeat(1025), read(stage));
        }
        assertEquals(0, files());
    }

    @Test
    void emptyChunksDoNotAllocateSpoolsAndInvalidLimitsAreRejected() throws Exception {
        try (val staging = new UploadStaging(0, 0, 1, 1, directory.toString()); val stage = staging.create()) {
            stage.write(ByteString.EMPTY);
            stage.seal();
            assertEquals("", read(stage));
            assertEquals(0, files());
        }
        assertThrows(IllegalArgumentException.class, () -> new UploadStaging(-1, 1, 1, 1, ""));
        assertThrows(IllegalArgumentException.class, () -> new UploadStaging(1, -1, 1, 1, ""));
        assertThrows(IllegalArgumentException.class, () -> new UploadStaging(1, 1, 0, 1, ""));
        assertThrows(IllegalArgumentException.class, () -> new UploadStaging(1, 1, 1, 0, ""));
    }
    @Test
    void retriesResidualDeletionBeforeAdmittingAnotherUpload() throws Exception {
        try (val staging = new UploadStaging(0, 0, 4, 1, directory.toString())) {
            val stage = staging.create();
            stage.write(bytes("abcd"));
            Path spool;
            try (val paths = Files.walk(directory)) {
                spool = paths.filter(path -> path.getFileName().toString().endsWith(".tmp")).findFirst().orElseThrow();
            }
            Files.delete(spool);
            Files.createDirectory(spool);
            val blocker = Files.writeString(spool.resolve("blocker"), "test");

            stage.close();
            assertEquals(1, staging.residualFiles());
            assertEquals(4, staging.residualBytes());
            assertEquals(Status.Code.RESOURCE_EXHAUSTED,
                    assertThrows(StatusRuntimeException.class, staging::create).getStatus().getCode());

            Files.delete(blocker);
            try (val next = staging.create()) {
                assertEquals(0, staging.residualFiles());
                assertEquals(0, staging.residualBytes());
                next.write(bytes("efgh"));
            }
            assertEquals(0, files());
        }
    }

    @Test
    void recoveryDeletesAbandonedSpoolsAndPreservesLiveAndUnrelatedFiles() throws Exception {
        try (val live = UploadSpool.open(directory)) {
            val liveFile = live.createFile();
            val root = directory.resolve(UploadSpool.ROOT_NAME);
            val abandoned = Files.createDirectory(root.resolve(UUID.randomUUID().toString()));
            Files.createFile(abandoned.resolve(UploadSpool.OWNER_LOCK));
            val stale = Files.writeString(abandoned.resolve("upload-abandoned.tmp"), "orphan");
            val unrelated = Files.writeString(directory.resolve("upload-unrelated.tmp"), "keep");

            try (val staging = new UploadStaging(0, 0, 4, 1, directory.toString());
                    val stage = staging.create()) {
                stage.write(bytes("new"));
                assertFalse(Files.exists(stale));
                assertFalse(Files.exists(abandoned));
                assertTrue(Files.exists(liveFile));
                assertTrue(Files.exists(unrelated));
            }
            Files.delete(liveFile);
        }
    }
}
