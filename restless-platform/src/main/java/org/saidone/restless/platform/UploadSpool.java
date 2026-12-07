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

import lombok.AccessLevel;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import lombok.val;

import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.channels.OverlappingFileLockException;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.UUID;

/** Owns a private spool directory and recovers abandoned directories when acquiring a new spool. */
@Slf4j
@RequiredArgsConstructor(access = AccessLevel.PRIVATE)
final class UploadSpool implements AutoCloseable {

    static final String ROOT_NAME = "restless-upload-spool";
    static final String OWNER_LOCK = ".owner";
    private static final String SPOOL_PATTERN = "upload-*.tmp";
    private static final Object DIRECTORY_LOCK = new Object();

    private final Path root;
    private final Path directory;
    private final FileChannel owner;

    static UploadSpool open(Path base) throws IOException {
        synchronized (DIRECTORY_LOCK) {
            return openLocked(base);
        }
    }

    private static UploadSpool openLocked(Path base) throws IOException {
        val root = createRoot(base);
        try (val guard = lockDirectory(root)) {
            recover(root);
            val directory = Files.createDirectory(root.resolve(UUID.randomUUID().toString()));
            val owner = FileChannel.open(directory.resolve(OWNER_LOCK), StandardOpenOption.CREATE_NEW,
                    StandardOpenOption.WRITE, LinkOption.NOFOLLOW_LINKS);
            try {
                owner.lock();
                return new UploadSpool(root, directory, owner);
            } catch (IOException | RuntimeException e) {
                try {
                    owner.close();
                } catch (IOException closeFailure) {
                    e.addSuppressed(closeFailure);
                }
                throw e;
            }
        }
    }

    private static Path createRoot(Path base) throws IOException {
        Files.createDirectories(base);
        val root = base.resolve(ROOT_NAME);
        val posix = Files.getFileStore(base).supportsFileAttributeView("posix");
        val privatePermissions = PosixFilePermissions.fromString("rwx------");
        try {
            if (posix)
                Files.createDirectory(root, PosixFilePermissions.asFileAttribute(privatePermissions));
            else
                Files.createDirectory(root);
        } catch (FileAlreadyExistsException e) {
            if (!Files.isDirectory(root, LinkOption.NOFOLLOW_LINKS))
                throw e;
        }
        if (posix) {
            val user = root.getFileSystem().getUserPrincipalLookupService().lookupPrincipalByName(System.getProperty("user.name"));
            if (!user.equals(Files.getOwner(root, LinkOption.NOFOLLOW_LINKS)))
                throw new IOException("Upload spool root is owned by a different user");
            if (!Files.getPosixFilePermissions(root, LinkOption.NOFOLLOW_LINKS).equals(privatePermissions))
                Files.setPosixFilePermissions(root, privatePermissions);
        }
        return root;
    }

    Path createFile() throws IOException {
        return Files.createTempFile(directory, "upload-", ".tmp");
    }

    private static void recover(Path root) throws IOException {
        long files = 0;
        long bytes = 0;
        try (val directories = Files.newDirectoryStream(root)) {
            for (val directory : directories) {
                if (!isOwnerDirectory(directory) || !Files.isDirectory(directory, LinkOption.NOFOLLOW_LINKS))
                    continue;
                val marker = directory.resolve(OWNER_LOCK);
                if (Files.notExists(marker, LinkOption.NOFOLLOW_LINKS)) {
                    // Setup may have stopped before ownership was established. No spool can exist yet.
                    removeEmptyOwner(directory);
                    continue;
                }
                try (val channel = FileChannel.open(marker, StandardOpenOption.WRITE, LinkOption.NOFOLLOW_LINKS);
                        val lock = tryOwner(channel)) {
                    if (lock == null)
                        continue;
                    try (val spools = Files.newDirectoryStream(directory, SPOOL_PATTERN)) {
                        for (val spool : spools) {
                            if (!Files.isRegularFile(spool, LinkOption.NOFOLLOW_LINKS))
                                continue;
                            val size = Files.size(spool);
                            if (Files.deleteIfExists(spool)) {
                                files++;
                                bytes += size;
                            }
                        }
                    }
                }
                removeEmptyOwner(directory);
            }
        }
        if (files > 0)
            log.info("Recovered abandoned upload spools: files={}, bytes={}", files, bytes);
    }

    private static FileLock tryOwner(FileChannel channel) throws IOException {
        try {
            return channel.tryLock();
        } catch (OverlappingFileLockException e) {
            return null;
        }
    }

    private static boolean isOwnerDirectory(Path path) {
        try {
            val name = path.getFileName().toString();
            return UUID.fromString(name).toString().equals(name);
        } catch (IllegalArgumentException e) {
            return false;
        }
    }

    private static void removeEmptyOwner(Path directory) throws IOException {
        val marker = directory.resolve(OWNER_LOCK);
        try (val contents = Files.newDirectoryStream(directory, entry -> !entry.equals(marker))) {
            if (contents.iterator().hasNext())
                return;
        }
        Files.deleteIfExists(marker);
        Files.deleteIfExists(directory);
    }

    @Override public void close() {
        synchronized (DIRECTORY_LOCK) {
            try (val guard = lockDirectory(root)) {
                owner.close();
                removeEmptyOwner(directory);
            } catch (IOException | RuntimeException e) {
                try {
                    owner.close();
                } catch (IOException closeFailure) {
                    e.addSuppressed(closeFailure);
                }
                log.warn("Cannot close upload spool directory {}", directory, e);
            }
        }
    }

    private static FileChannel lockDirectory(Path root) throws IOException {
        if (!Files.isDirectory(root, LinkOption.NOFOLLOW_LINKS))
            throw new IOException("Upload spool root must be a directory");
        val channel = FileChannel.open(root.resolve(".registry"), StandardOpenOption.CREATE, StandardOpenOption.WRITE,
                LinkOption.NOFOLLOW_LINKS);
        try {
            channel.lock();
            return channel;
        } catch (IOException | RuntimeException e) {
            try {
                channel.close();
            } catch (IOException closeFailure) {
                e.addSuppressed(closeFailure);
            }
            throw e;
        }
    }
}
