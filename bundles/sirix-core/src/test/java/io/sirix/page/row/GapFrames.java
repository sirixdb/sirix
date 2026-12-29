/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page.row;

import it.unimi.dsi.fastutil.longs.LongArrayList;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.channels.FileChannel;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;

/** The page frames of a data file, in the order in which they were written, and the commit of each. */
final class GapFrames implements AutoCloseable {

  static final int DATA_REGION_START = 12_288;
  /** The decoder of a row page reads eight bytes at a time, also behind the last field. */
  static final int SLACK_BYTES = Long.BYTES;
  private static final int FRAME_ALIGN = 8;
  private static final int REVISION_ROOT = 5;

  private final FileChannel channel;
  private final LongArrayList places = new LongArrayList();
  private final LongArrayList commits = new LongArrayList();
  private final LongArrayList lengths = new LongArrayList();
  private final LongArrayList kinds = new LongArrayList();
  /** Where the zeros behind the last frame start. */
  final long end;
  /** Zeros between two frames that are more than the rest of the last eight bytes. */
  final long gaps;

  GapFrames(final Path file) throws IOException {
    channel = FileChannel.open(file, StandardOpenOption.READ);
    final long size = channel.size();
    final ByteBuffer head = ByteBuffer.allocate(Integer.BYTES + 1).order(ByteOrder.LITTLE_ENDIAN);
    long at = DATA_REGION_START;
    long last = at;
    long zeros = 0;
    int commit = 0;
    while (at + Integer.BYTES < size) {
      head.clear();
      channel.read(head, at);
      final int length = head.getInt(0);
      if (length == 0) {
        // The file grows in steps, so there are zeros behind the last frame, and between frames of two writers.
        at += FRAME_ALIGN;
        continue;
      }
      zeros += at - last;
      final int kind = head.get(Integer.BYTES);
      places.add(at + Integer.BYTES);
      lengths.add(length);
      commits.add(commit);
      kinds.add(kind);
      if (kind == REVISION_ROOT) {
        commit++;
      }
      at = Math.min(size, at + Integer.BYTES + length + FRAME_ALIGN - 1 & -FRAME_ALIGN);
      last = at;
    }
    end = last;
    gaps = zeros;
  }

  int size() {
    return places.size();
  }

  int kind(final int frame) {
    return (int) kinds.getLong(frame);
  }

  int length(final int frame) {
    return (int) lengths.getLong(frame);
  }

  int commit(final int frame) {
    return (int) commits.getLong(frame);
  }

  /** The image of a page and room for {@link #SLACK_BYTES} behind it. Several threads may ask. */
  byte[] image(final int frame) throws IOException {
    final int length = length(frame);
    final byte[] image = new byte[length + SLACK_BYTES];
    final ByteBuffer target = ByteBuffer.wrap(image, 0, length);
    while (target.hasRemaining()) {
      if (channel.read(target, places.getLong(frame) + target.position()) < 0) {
        throw new IOException("frame " + frame + " ends behind the file");
      }
    }
    return image;
  }

  @Override
  public void close() throws IOException {
    channel.close();
  }
}
