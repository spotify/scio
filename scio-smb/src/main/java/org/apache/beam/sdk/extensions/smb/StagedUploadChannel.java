/*
 * Copyright 2026 Spotify AB.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.beam.sdk.extensions.smb;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.ClosedChannelException;
import java.nio.channels.FileChannel;
import java.nio.channels.WritableByteChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardOpenOption;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.beam.sdk.metrics.Counter;
import org.apache.beam.sdk.metrics.Metrics;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * A {@link WritableByteChannel} that writes to a local temp file and uploads it to the destination
 * only on {@link #close()}, with retries. Each upload attempt opens a new destination channel, so a
 * failed upload session is never reused.
 *
 * <p>The local disk use of all open staging channels in this JVM is limited to a budget. When a
 * write would go over the budget, the channel copies what it has staged to the destination and
 * streams the rest directly, as an unstaged writer does. It does the same when a local write fails,
 * for example because the disk is full. A spilled file uses one upload session, with no retry.
 *
 * <p>This class is not thread-safe. Use each instance from one thread.
 */
class StagedUploadChannel implements WritableByteChannel {

  /** Opens a new channel to the destination. Called once for each upload attempt. */
  @FunctionalInterface
  interface DestinationOpener {
    WritableByteChannel open() throws IOException;
  }

  private static final Logger LOG = LoggerFactory.getLogger(StagedUploadChannel.class);

  // Disk is a worker resource, so the bytes in use are counted for the whole JVM. Each channel
  // checks them against its own budget, so pipelines in one JVM do not overwrite each other's
  // value.
  private static final AtomicLong stagedBytesInUse = new AtomicLong(0);

  private static final Counter filesStaged =
      Metrics.counter(StagedUploadChannel.class, "SortedBucketSink-FilesStaged");
  private static final Counter filesSpilled =
      Metrics.counter(StagedUploadChannel.class, "SortedBucketSink-FilesSpilledToRemote");
  private static final Counter localWriteFailures =
      Metrics.counter(StagedUploadChannel.class, "SortedBucketSink-LocalWriteFailures");
  private static final Counter uploadRetries =
      Metrics.counter(StagedUploadChannel.class, "SortedBucketSink-UploadRetries");

  private final String destination;
  private final DestinationOpener opener;
  private final long budgetBytes;
  private final int maxAttempts;
  private final long initialBackoffMillis;

  private final Path localPath;
  private FileChannel local;
  private long reservedBytes = 0;
  private WritableByteChannel remote = null;
  private boolean open = true;

  StagedUploadChannel(
      String destination,
      DestinationOpener opener,
      long budgetBytes,
      int maxAttempts,
      long initialBackoffMillis)
      throws IOException {
    if (maxAttempts < 1) {
      throw new IllegalArgumentException("maxAttempts must be at least 1, got " + maxAttempts);
    }
    this.destination = destination;
    this.opener = opener;
    this.budgetBytes = budgetBytes;
    this.maxAttempts = maxAttempts;
    this.initialBackoffMillis = initialBackoffMillis;
    final String tmpDir = System.getProperty("java.io.tmpdir");
    this.localPath = Paths.get(tmpDir, String.format("smb-staged-%s", UUID.randomUUID()));
    this.local =
        FileChannel.open(localPath, StandardOpenOption.WRITE, StandardOpenOption.CREATE_NEW);
  }

  /** Bytes staged on local disk by all open channels in this JVM. Visible for tests. */
  static long stagedBytesInUse() {
    return stagedBytesInUse.get();
  }

  Path localPath() {
    return localPath;
  }

  @Override
  public int write(ByteBuffer src) throws IOException {
    if (!open) {
      throw new ClosedChannelException();
    }
    final int n = src.remaining();
    if (remote == null && !tryReserve(n)) {
      LOG.info("SMB local staging budget of {} bytes is full", budgetBytes);
      spillToRemote();
    }
    if (remote == null) {
      final long localPosition = local.position();
      final int srcPosition = src.position();
      try {
        return writeFully(local, src);
      } catch (ClosedChannelException e) {
        throw e;
      } catch (IOException e) {
        // For example, the local disk is full. Stream to the destination instead of failing.
        LOG.warn(
            "Failed to stage SMB output for {} on local disk, streaming it directly",
            destination,
            e);
        localWriteFailures.inc();
        src.position(srcPosition);
        local.truncate(localPosition);
        spillToRemote();
      }
    }
    return writeFully(remote, src);
  }

  @Override
  public boolean isOpen() {
    return open;
  }

  @Override
  public void close() throws IOException {
    if (!open) {
      return;
    }
    open = false;
    if (remote != null) {
      remote.close();
      return;
    }
    try {
      local.close();
      upload();
      filesStaged.inc();
    } finally {
      deleteLocal();
    }
  }

  /**
   * Closes the channel without an upload and deletes the staged file. Use it when the write failed,
   * so that a partial file does not use disk until the worker stops.
   */
  void discard() {
    if (!open) {
      return;
    }
    open = false;
    try {
      if (remote != null) {
        remote.close();
      } else {
        local.close();
      }
    } catch (IOException e) {
      LOG.warn("Failed to close discarded SMB output channel for {}", destination, e);
    } finally {
      deleteLocal();
    }
  }

  private boolean tryReserve(long n) {
    while (true) {
      final long inUse = stagedBytesInUse.get();
      if (inUse + n > budgetBytes) {
        return false;
      }
      if (stagedBytesInUse.compareAndSet(inUse, inUse + n)) {
        reservedBytes += n;
        return true;
      }
    }
  }

  /** Copies the staged bytes to a new destination channel, then streams the rest to it. */
  private void spillToRemote() throws IOException {
    LOG.info("Streaming SMB output {} directly, without local staging", destination);
    filesSpilled.inc();
    local.close();
    try {
      final WritableByteChannel dst = opener.open();
      try {
        copyLocalTo(dst);
      } catch (IOException e) {
        closeQuietly(dst, e);
        throw e;
      }
      remote = dst;
    } catch (IOException | RuntimeException e) {
      // The local file is gone and no remote channel is open, so the channel cannot be used.
      open = false;
      throw e;
    } finally {
      deleteLocal();
    }
  }

  private void upload() throws IOException {
    long backoff = initialBackoffMillis;
    IOException last = null;
    for (int attempt = 1; attempt <= maxAttempts; attempt++) {
      final long start = System.currentTimeMillis();
      try {
        final WritableByteChannel dst = opener.open();
        try {
          copyLocalTo(dst);
        } catch (IOException e) {
          closeQuietly(dst, e);
          throw e;
        }
        dst.close();
        return;
      } catch (IOException e) {
        last = e;
        LOG.warn(
            "Upload of staged SMB file to {} failed on attempt {}/{} after {} ms",
            destination,
            attempt,
            maxAttempts,
            System.currentTimeMillis() - start,
            e);
        if (attempt < maxAttempts) {
          uploadRetries.inc();
          sleep(backoff);
          backoff *= 2;
        }
      }
    }
    throw new IOException(
        String.format("Upload of staged SMB file to %s failed %d times", destination, maxAttempts),
        last);
  }

  private void copyLocalTo(WritableByteChannel dst) throws IOException {
    try (FileChannel src = FileChannel.open(localPath, StandardOpenOption.READ)) {
      final long size = src.size();
      long position = 0;
      while (position < size) {
        position += src.transferTo(position, size - position, dst);
      }
    }
  }

  private void deleteLocal() {
    try {
      Files.deleteIfExists(localPath);
    } catch (IOException e) {
      LOG.warn("Failed to delete staged SMB file {}", localPath, e);
    } finally {
      stagedBytesInUse.addAndGet(-reservedBytes);
      reservedBytes = 0;
    }
  }

  private static int writeFully(WritableByteChannel dst, ByteBuffer src) throws IOException {
    int written = 0;
    while (src.hasRemaining()) {
      written += dst.write(src);
    }
    return written;
  }

  private static void closeQuietly(WritableByteChannel channel, IOException cause) {
    try {
      channel.close();
    } catch (IOException e) {
      cause.addSuppressed(e);
    }
  }

  private static void sleep(long millis) throws IOException {
    try {
      Thread.sleep(millis);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new IOException("Interrupted while waiting to retry the SMB upload", e);
    }
  }
}
