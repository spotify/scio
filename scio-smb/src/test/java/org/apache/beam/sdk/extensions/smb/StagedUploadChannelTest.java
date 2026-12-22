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

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.ClosedChannelException;
import java.nio.channels.WritableByteChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.List;
import org.junit.After;
import org.junit.Assert;
import org.junit.Test;

/** Unit tests for {@link StagedUploadChannel}. */
public class StagedUploadChannelTest {

  private static final long BUDGET = 1024L * 1024L;

  /**
   * A fake destination. Each {@link #open()} is one upload session. The first {@code failures}
   * sessions fail on close, as a GCS resumable upload does when its session breaks.
   */
  private static class FakeDestination implements StagedUploadChannel.DestinationOpener {
    private final int failures;
    final List<ByteArrayOutputStream> sessions = new ArrayList<>();
    ByteArrayOutputStream committed = null;

    FakeDestination(int failures) {
      this.failures = failures;
    }

    @Override
    public WritableByteChannel open() {
      final ByteArrayOutputStream bytes = new ByteArrayOutputStream();
      final boolean fail = sessions.size() < failures;
      sessions.add(bytes);
      return new WritableByteChannel() {
        private boolean open = true;

        @Override
        public int write(ByteBuffer src) {
          final int n = src.remaining();
          final byte[] buf = new byte[n];
          src.get(buf);
          bytes.write(buf, 0, n);
          return n;
        }

        @Override
        public boolean isOpen() {
          return open;
        }

        @Override
        public void close() throws IOException {
          open = false;
          if (fail) {
            throw new IOException("Error writing request body to server");
          }
          committed = bytes;
        }
      };
    }

    String committedString() {
      return committed == null ? null : new String(committed.toByteArray(), StandardCharsets.UTF_8);
    }
  }

  @After
  public void checkBudgetReleased() {
    Assert.assertEquals(0, StagedUploadChannel.stagedBytesInUse());
  }

  private static StagedUploadChannel channel(FakeDestination dst, long budget, int attempts)
      throws IOException {
    return new StagedUploadChannel("fake://out", dst, budget, attempts, 1L);
  }

  private static void write(WritableByteChannel channel, String s) throws IOException {
    channel.write(ByteBuffer.wrap(s.getBytes(StandardCharsets.UTF_8)));
  }

  @Test
  public void testUploadsOnlyOnClose() throws Exception {
    final FakeDestination dst = new FakeDestination(0);
    final StagedUploadChannel channel = channel(dst, BUDGET, 3);
    write(channel, "hello ");
    write(channel, "world");

    Assert.assertTrue(dst.sessions.isEmpty());
    Assert.assertTrue(Files.exists(channel.localPath()));
    Assert.assertEquals(11, StagedUploadChannel.stagedBytesInUse());

    channel.close();

    Assert.assertEquals(1, dst.sessions.size());
    Assert.assertEquals("hello world", dst.committedString());
    Assert.assertFalse(Files.exists(channel.localPath()));
  }

  @Test
  public void testRetriesWithNewSession() throws Exception {
    final FakeDestination dst = new FakeDestination(2);
    final StagedUploadChannel channel = channel(dst, BUDGET, 3);
    write(channel, "data");
    channel.close();

    Assert.assertEquals(3, dst.sessions.size());
    Assert.assertEquals("data", dst.committedString());
    Assert.assertFalse(Files.exists(channel.localPath()));
  }

  @Test
  public void testFailsAfterLastAttemptAndCleansUp() throws Exception {
    final FakeDestination dst = new FakeDestination(5);
    final StagedUploadChannel channel = channel(dst, BUDGET, 3);
    write(channel, "data");

    final IOException e = Assert.assertThrows(IOException.class, channel::close);

    Assert.assertTrue(e.getMessage().contains("failed 3 times"));
    Assert.assertEquals(3, dst.sessions.size());
    Assert.assertNull(dst.committed);
    Assert.assertFalse(Files.exists(channel.localPath()));
  }

  @Test
  public void testStreamsDirectlyWhenBudgetIsFull() throws Exception {
    final FakeDestination dst = new FakeDestination(0);
    final StagedUploadChannel channel = channel(dst, 8, 3);
    write(channel, "abcde");
    Assert.assertTrue(dst.sessions.isEmpty());

    // Over the 8-byte budget: the staged bytes go to the destination, then the rest streams.
    write(channel, "fghij");
    Assert.assertEquals(1, dst.sessions.size());
    Assert.assertFalse(Files.exists(channel.localPath()));
    Assert.assertEquals(0, StagedUploadChannel.stagedBytesInUse());

    write(channel, "klm");
    channel.close();

    Assert.assertEquals(1, dst.sessions.size());
    Assert.assertEquals("abcdefghijklm", dst.committedString());
  }

  @Test
  public void testFailedSpillClosesChannel() throws Exception {
    final StagedUploadChannel channel =
        new StagedUploadChannel(
            "fake://out",
            () -> {
              throw new IOException("cannot open destination");
            },
            8,
            3,
            1L);
    write(channel, "abcde");
    Assert.assertThrows(IOException.class, () -> write(channel, "fghij"));

    Assert.assertFalse(channel.isOpen());
    Assert.assertFalse(Files.exists(channel.localPath()));
    Assert.assertThrows(ClosedChannelException.class, () -> write(channel, "x"));
    channel.discard();
  }

  @Test
  public void testBudgetIsSharedByOpenChannels() throws Exception {
    final FakeDestination dst1 = new FakeDestination(0);
    final FakeDestination dst2 = new FakeDestination(0);
    final StagedUploadChannel c1 = channel(dst1, 8, 3);
    final StagedUploadChannel c2 = channel(dst2, 8, 3);
    write(c1, "123456");
    write(c2, "abcdef"); // 12 bytes in use would be over the budget, so c2 streams

    Assert.assertTrue(dst1.sessions.isEmpty());
    Assert.assertEquals(1, dst2.sessions.size());

    c1.close();
    c2.close();
    Assert.assertEquals("123456", dst1.committedString());
    Assert.assertEquals("abcdef", dst2.committedString());
  }

  @Test
  public void testDiscardDeletesWithoutUpload() throws Exception {
    final FakeDestination dst = new FakeDestination(0);
    final StagedUploadChannel channel = channel(dst, BUDGET, 3);
    write(channel, "partial");

    channel.discard();
    channel.close(); // no effect after discard

    Assert.assertTrue(dst.sessions.isEmpty());
    Assert.assertFalse(Files.exists(channel.localPath()));
  }

  @Test
  public void testRejectsZeroAttempts() {
    Assert.assertThrows(
        IllegalArgumentException.class, () -> channel(new FakeDestination(0), BUDGET, 0));
  }
}
