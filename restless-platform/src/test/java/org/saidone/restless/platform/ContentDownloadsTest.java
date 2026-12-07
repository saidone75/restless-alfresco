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

import io.grpc.Status;
import io.grpc.stub.ServerCallStreamObserver;
import lombok.Setter;
import lombok.val;
import org.alfresco.service.cmr.repository.ContentReader;
import org.saidone.restless.api.DownloadRange;
import java.nio.channels.SeekableByteChannel;
import java.nio.ByteBuffer;
import org.junit.jupiter.api.Test;
import org.saidone.restless.api.ContentInfo;
import org.saidone.restless.api.DownloadContentResponse;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class ContentDownloadsTest {

    @Test
    void rangeSeeksToOffsetAndOnlyReadsAndEmitsSelectedBytes() throws Exception {
        val channel = mock(SeekableByteChannel.class);
        when(channel.isOpen()).thenReturn(true);
        when(channel.read(any(ByteBuffer.class))).thenAnswer(call -> {
            val buffer = (ByteBuffer) call.getArgument(0);
            assertEquals(2, buffer.remaining());
            buffer.put((byte) 7).put((byte) 8);
            return 2;
        });
        val reader = mock(ContentReader.class);
        when(reader.getReadableChannel()).thenReturn(channel);
        val response = new Response();
        response.ready.set(true);
        try (val downloads = new ContentDownloads(1)) {
            downloads.start(new ContentFetcher.ContentStream(ContentInfo.newBuilder().setSize(10000).build(), reader),
                    DownloadRange.newBuilder().setStart(9998).build(), response);
            await(response.terminal);
            assertNull(response.error);
            assertTrue(response.completed);
            assertEquals(2, response.messages.size());
            assertEquals(9998, response.messages.get(0).getInfo().getRangeOffset());
            assertEquals(2, response.messages.get(0).getInfo().getRangeLength());
            assertArrayEquals(new byte[] {7, 8}, response.messages.get(1).getData().toByteArray());
            val order = inOrder(channel);
            order.verify(channel).position(9998);
            order.verify(channel).read(any(ByteBuffer.class));
            order.verify(channel).close();
        }
    }

    @Test
    void smallContentUsesSmallBufferAndReadsUntilEofDespiteShortReads() throws Exception {
        val bytes = new byte[10 * 1024];
        for (int index = 0; index < bytes.length; index++) bytes[index] = (byte) index;
        val capacity = new AtomicInteger();
        val input = new ByteArrayInputStream(bytes) {
            @Override public synchronized int read(byte[] buffer, int offset, int length) {
                capacity.set(buffer.length);
                return super.read(buffer, offset, Math.min(length, 137));
            }
        };
        val reader = mock(ContentReader.class);
        when(reader.getContentInputStream()).thenReturn(input);
        val response = new Response();
        response.ready.set(true);
        try (val downloads = new ContentDownloads(1)) {
            downloads.start(new ContentFetcher.ContentStream(ContentInfo.newBuilder().setSize(bytes.length).build(), reader), response);
            await(response.terminal);
            assertTrue(response.completed);
            assertNull(response.error);
            assertEquals(bytes.length, capacity.get());
            val output = new ByteArrayOutputStream();
            for (val message : response.messages) message.getData().writeTo(output);
            assertArrayEquals(bytes, output.toByteArray());
        }
    }

    @Test
    void bufferRemainsBoundedAndIncorrectSizeHintsNeverTruncateTheStream() throws Exception {
        for (val size : new long[] {1, 1024 * 1024, 100 * 1024 * 1024, Long.MAX_VALUE, 0, -1}) {
            val bytes = new byte[] {1, 2, 3, 4, 5};
            val capacity = new AtomicInteger();
            val input = new ByteArrayInputStream(bytes) {
                @Override public synchronized int read(byte[] buffer, int offset, int length) {
                    capacity.set(buffer.length);
                    return super.read(buffer, offset, length);
                }
            };
            val reader = mock(ContentReader.class);
            when(reader.getContentInputStream()).thenReturn(input);
            val response = new Response();
            response.ready.set(true);
            try (val downloads = new ContentDownloads(1)) {
                downloads.start(new ContentFetcher.ContentStream(ContentInfo.newBuilder().setSize(size).build(), reader), response);
                await(response.terminal);
                assertTrue(response.completed);
                assertNull(response.error);
                assertTrue(capacity.get() > 0 && capacity.get() <= GrpcContentService.DOWNLOAD_CHUNK_SIZE);
                if (size >= GrpcContentService.DOWNLOAD_CHUNK_SIZE)
                    assertEquals(GrpcContentService.DOWNLOAD_CHUNK_SIZE, capacity.get());
                val output = new ByteArrayOutputStream();
                for (val message : response.messages) message.getData().writeTo(output);
                assertArrayEquals(bytes, output.toByteArray());
            }
        }
    }

    @Test
    void emptyStoredContentCompletesWithoutEmittingDataChunks() throws Exception {
        val response = new Response();
        response.ready.set(true);
        try (val downloads = new ContentDownloads(1)) {
            downloads.start(content(new ByteArrayInputStream(new byte[0])), response);
            await(response.terminal);
            assertTrue(response.completed);
            assertNull(response.error);
            assertEquals(1, response.messages.size());
            assertTrue(response.messages.get(0).hasInfo());
        }
    }

    private static ContentFetcher.ContentStream content(InputStream input) {
        val reader = mock(ContentReader.class);
        when(reader.getContentInputStream()).thenReturn(input);
        return new ContentFetcher.ContentStream(ContentInfo.getDefaultInstance(), reader);
    }

    private static void await(CountDownLatch latch) throws InterruptedException {
        assertTrue(latch.await(5, TimeUnit.SECONDS), "Download callback timed out");
    }

    private static final class Response extends ServerCallStreamObserver<DownloadContentResponse> {
        final AtomicBoolean ready = new AtomicBoolean();
        final AtomicBoolean cancelled = new AtomicBoolean();
        final List<DownloadContentResponse> messages = new CopyOnWriteArrayList<>();
        final CountDownLatch firstData = new CountDownLatch(1);
        final CountDownLatch terminal = new CountDownLatch(1);
        @Setter(onMethod_ = @Override) private volatile Runnable onReadyHandler;
        @Setter(onMethod_ = @Override) private volatile Runnable onCancelHandler;
        volatile Throwable error;
        volatile boolean completed;
        volatile boolean pauseAfterData;

        void resume() { ready.set(true); onReadyHandler.run(); }
        void cancel() { cancelled.set(true); onCancelHandler.run(); }
        @Override public boolean isReady() { return ready.get(); }
        @Override public boolean isCancelled() { return cancelled.get(); }
        @Override public void onNext(DownloadContentResponse value) {
            assertTrue(ready.get(), "Sent while transport was not ready");
            messages.add(value);
            if (value.hasData()) {
                if (pauseAfterData) ready.set(false);
                firstData.countDown();
            }
        }
        @Override public void onCompleted() { completed = true; terminal.countDown(); }
        @Override public void onError(Throwable failure) { error = failure; terminal.countDown(); }
        @Override public void setCompression(String compression) {}
        @Override public void disableAutoInboundFlowControl() {}
        @Override public void request(int count) {}
        @Override public void setMessageCompression(boolean enabled) {}
    }

    @Test
    void pausesWithoutReadingAheadAndResumesInOrder() throws Exception {
        val bytes = new byte[3 * GrpcContentService.DOWNLOAD_CHUNK_SIZE + 7];
        for (int i = 0; i < bytes.length; i++) bytes[i] = (byte) i;
        val reads = new AtomicInteger();
        val closed = new AtomicInteger();
        val input = new ByteArrayInputStream(bytes) {
            @Override public synchronized int read(byte[] buffer, int offset, int length) {
                reads.incrementAndGet();
                return super.read(buffer, offset, length);
            }
            @Override public void close() { closed.incrementAndGet(); }
        };
        val content = content(input);
        val response = new Response();
        response.pauseAfterData = true;
        try (val downloads = new ContentDownloads(1)) {
            downloads.start(content, response);
            verify(content.reader, never()).getContentInputStream();
            response.resume();
            await(response.firstData);
            assertEquals(1, reads.get());
            assertEquals(2, response.messages.size()); // One header and one data chunk.
            assertEquals(0, closed.get());
            response.pauseAfterData = false;
            response.resume();
            await(response.terminal);
            assertTrue(response.completed);
            assertNull(response.error);
            assertEquals(1, response.messages.stream().filter(DownloadContentResponse::hasInfo).count());
            val output = new java.io.ByteArrayOutputStream();
            for (val message : response.messages) message.getData().writeTo(output);
            assertArrayEquals(bytes, output.toByteArray());
            assertEquals(1, closed.get());
        }
    }

    @Test
    void cancellingAPausedTransferClosesItsStreamAndReleasesCapacity() throws Exception {
        val closed = new AtomicInteger();
        val input = new ByteArrayInputStream(new byte[2 * GrpcContentService.DOWNLOAD_CHUNK_SIZE]) {
            @Override public void close() { closed.incrementAndGet(); }
        };
        val response = new Response();
        response.pauseAfterData = true;
        try (val downloads = new ContentDownloads(1)) {
            downloads.start(content(input), response);
            response.resume();
            await(response.firstData);
            response.cancel();
            assertEquals(1, closed.get());
            assertFalse(response.completed);
            assertNull(response.error);
            val next = new Response();
            next.ready.set(true);
            downloads.start(new ContentFetcher.ContentStream(ContentInfo.getDefaultInstance(), null), next);
            await(next.terminal);
            assertTrue(next.completed);
        }
    }

    @Test
    void cancellationClosesAnInputBlockedInRead() throws Exception {
        val reading = new CountDownLatch(1);
        val closed = new CountDownLatch(1);
        val exited = new CountDownLatch(1);
        val input = new InputStream() {
            @Override public int read() throws IOException {
                reading.countDown();
                try {
                    if (!closed.await(5, TimeUnit.SECONDS)) throw new IOException("Read was not cancelled");
                    return -1;
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new IOException(e);
                } finally { exited.countDown(); }
            }
            @Override public void close() { closed.countDown(); }
        };
        val response = new Response();
        response.ready.set(true);
        try (val downloads = new ContentDownloads(1)) {
            downloads.start(content(input), response);
            await(reading);
            response.cancel();
            await(closed);
            await(exited);
            assertFalse(response.completed);
            assertNull(response.error);
        }
    }

    @Test
    void boundsActiveTransfersAndCancelsPausedTransfersOnShutdown() throws Exception {
        val downloads = new ContentDownloads(2);
        try {
            val content = content(new ByteArrayInputStream(new byte[0]));
            val first = new Response();
            val second = new Response();
            downloads.start(content, first);
            downloads.start(content, second);
            val rejected = new Response();
            downloads.start(content, rejected);
            await(rejected.terminal);
            assertEquals(Status.Code.RESOURCE_EXHAUSTED, Status.fromThrowable(rejected.error).getCode());
            verify(content.reader, never()).getContentInputStream();
            downloads.close();
            first.resume();
            second.resume();
            verify(content.reader, never()).getContentInputStream();
            val stopped = new Response();
            downloads.start(content, stopped);
            await(stopped.terminal);
            assertEquals(Status.Code.UNAVAILABLE, Status.fromThrowable(stopped.error).getCode());
        } finally { downloads.close(); }
    }

    @Test
    void readinessLostDuringReadRetainsOnlyOneChunkUntilResume() throws Exception {
        val response = new Response();
        val read = new CountDownLatch(1);
        val input = new ByteArrayInputStream(new byte[] {1, 2, 3}) {
            @Override public synchronized int read(byte[] bytes, int offset, int length) {
                val count = super.read(bytes, offset, length);
                if (count > 0) {
                    response.ready.set(false);
                    read.countDown();
                }
                return count;
            }
        };
        response.ready.set(true);
        try (val downloads = new ContentDownloads(1)) {
            downloads.start(content(input), response);
            await(read);
            assertEquals(1, response.messages.size()); // Header only: the read chunk must wait.
            response.resume();
            await(response.terminal);
            assertTrue(response.completed);
            assertEquals(2, response.messages.size());
            assertArrayEquals(new byte[] {1, 2, 3}, response.messages.get(1).getData().toByteArray());
        }
    }

    @Test
    void cancellationWhileOpeningClosesTheStreamAsSoonAsItArrives() throws Exception {
        val opening = new CountDownLatch(1);
        val allowOpen = new CountDownLatch(1);
        val closed = new CountDownLatch(1);
        val input = new ByteArrayInputStream(new byte[] {1}) {
            @Override public void close() { closed.countDown(); }
        };
        val reader = mock(ContentReader.class);
        when(reader.getContentInputStream()).thenAnswer(invocation -> {
            opening.countDown();
            await(allowOpen);
            return input;
        });
        val response = new Response();
        response.ready.set(true);
        try (val downloads = new ContentDownloads(1)) {
            downloads.start(new ContentFetcher.ContentStream(ContentInfo.getDefaultInstance(), reader), response);
            await(opening);
            response.cancel();
            allowOpen.countDown();
            await(closed);
            assertEquals(1, response.messages.size());
            assertFalse(response.completed);
            assertNull(response.error);
        } finally { allowOpen.countDown(); }
    }

    @Test
    void readFailureClosesTheStreamAndReleasesCapacity() throws Exception {
        val closed = new AtomicInteger();
        val input = new InputStream() {
            @Override public int read() throws IOException { throw new IOException("broken content"); }
            @Override public void close() { closed.incrementAndGet(); }
        };
        val response = new Response();
        response.ready.set(true);
        try (val downloads = new ContentDownloads(1)) {
            downloads.start(content(input), response);
            await(response.terminal);
            assertEquals(Status.Code.INTERNAL, Status.fromThrowable(response.error).getCode());
            assertEquals(1, closed.get());
            val next = new Response();
            next.ready.set(true);
            downloads.start(new ContentFetcher.ContentStream(ContentInfo.getDefaultInstance(), null), next);
            await(next.terminal);
            assertTrue(next.completed);
        }
    }
}
