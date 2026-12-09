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

import com.sun.management.ThreadMXBean;
import lombok.RequiredArgsConstructor;
import lombok.experimental.UtilityClass;
import lombok.extern.slf4j.Slf4j;
import lombok.val;

import java.lang.management.ManagementFactory;
import java.util.Locale;
import java.util.concurrent.ConcurrentHashMap;

/** Per-transfer timers for the opt-in benchmark build. Samples contain no repository identifiers. */
@Slf4j
@UtilityClass
class DownloadProfiling {

    private static final ConcurrentHashMap<Object, Sample> ACTIVE = new ConcurrentHashMap<>();
    private static final ThreadMXBean ALLOCATIONS = ManagementFactory.getPlatformMXBean(ThreadMXBean.class);

    static void start(Object transfer, long size, boolean range) {
        ACTIVE.put(transfer, new Sample(size, range));
    }

    static void waitingForReady(Object transfer) {
        val sample = ACTIVE.get(transfer);
        if (sample != null)
            sample.waitingForReady();
    }

    static void queued(Object transfer) {
        val sample = ACTIVE.get(transfer);
        if (sample != null)
            sample.queued();
    }

    static void running(Object transfer) {
        val sample = ACTIVE.get(transfer);
        if (sample != null)
            sample.running();
    }

    static void beginWork(Object transfer) {
        val sample = ACTIVE.get(transfer);
        if (sample != null)
            sample.beginWork();
    }

    static void storageRead(Object transfer) {
        val sample = ACTIVE.get(transfer);
        if (sample != null)
            sample.storageRead();
    }

    static void copied(Object transfer, int bytes) {
        val sample = ACTIVE.get(transfer);
        if (sample != null)
            sample.copied(bytes);
    }

    static void beginCopy(Object transfer) {
        val sample = ACTIVE.get(transfer);
        if (sample != null)
            sample.beginCopy();
    }

    private static long allocatedBytes() {
        return ALLOCATIONS == null || !ALLOCATIONS.isThreadAllocatedMemoryEnabled() ? -1
                : ALLOCATIONS.getThreadAllocatedBytes(Thread.currentThread().getId());
    }

    static void finish(Object transfer, String outcome) {
        val sample = ACTIVE.remove(transfer);
        if (sample != null)
            sample.finish(outcome);
    }

    @RequiredArgsConstructor
    private static final class Sample {
        private final long size;
        private final boolean range;
        private final long started = System.nanoTime();
        private long readySince;
        private long queuedAt;
        private long workStarted;
        private long readyNanos;
        private long queueNanos;
        private long storageNanos;
        private long copyNanos;
        private long copiedBytes;
        private long copyAllocatedBytes;
        private long allocationStarted;
        private int copies;

        synchronized void waitingForReady() {
            if (readySince == 0 && queuedAt == 0)
                readySince = System.nanoTime();
        }

        synchronized void queued() {
            queuedAt = System.nanoTime();
            stopWaiting(queuedAt);
        }

        synchronized void running() {
            queueNanos += System.nanoTime() - queuedAt;
            queuedAt = 0;
        }

        synchronized void beginWork() {
            workStarted = System.nanoTime();
        }

        synchronized void storageRead() {
            storageNanos += System.nanoTime() - workStarted;
        }

        synchronized void beginCopy() {
            allocationStarted = allocatedBytes();
            workStarted = System.nanoTime();
        }

        synchronized void copied(int bytes) {
            copyNanos += System.nanoTime() - workStarted;
            val allocated = allocatedBytes();
            if (allocated < 0 || allocationStarted < 0)
                copyAllocatedBytes = -1;
            else if (copyAllocatedBytes >= 0)
                copyAllocatedBytes += allocated - allocationStarted;
            copiedBytes += bytes;
            copies++;
        }

        synchronized void finish(String outcome) {
            val now = System.nanoTime();
            stopWaiting(now);
            if (queuedAt != 0)
                queueNanos += now - queuedAt;
            log.info("DOWNLOAD_PROFILE {}", String.format(Locale.ROOT,
                    "{\"outcome\":\"%s\",\"sizeBytes\":%d,\"range\":%b,\"totalNanos\":%d,\"readyNanos\":%d,\"queueNanos\":%d,\"storageNanos\":%d,\"copyNanos\":%d,\"copiedBytes\":%d,\"copies\":%d,\"copyAllocatedBytes\":%d}",
                    outcome, size, range, now - started, readyNanos, queueNanos, storageNanos, copyNanos, copiedBytes, copies, copyAllocatedBytes));
        }

        private void stopWaiting(long now) {
            if (readySince != 0) {
                readyNanos += now - readySince;
                readySince = 0;
            }
        }
    }
}
