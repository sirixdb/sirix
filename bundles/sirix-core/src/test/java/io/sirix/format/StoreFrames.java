/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.format;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.stream.Stream;

/**
 * The page frames of a stored data file, found with nothing but the frame layout: a little-endian
 * length word, that many bytes of image whose first byte is the page kind, padding to eight bytes.
 */
public final class StoreFrames {

  private static final int FIRST_PAGE = 3 * 4096;

  /** One frame: the offset of its length word, the length of its image and the page kind. */
  public record Frame(int offset, int length, int kind) {
    /** Offset of the first image byte. */
    public int image() {
      return offset + Integer.BYTES;
    }
  }

  private final Path file;
  private final byte[] stored;
  private final List<Frame> frames = new ArrayList<>();

  public StoreFrames(final Path resource) {
    try (Stream<Path> files = Files.list(resource.resolve("data"))) {
      file = files.filter(path -> path.getFileName().toString().endsWith("sirix.data")).findFirst().orElseThrow();
      stored = Files.readAllBytes(file);
    } catch (final IOException e) {
      throw new UncheckedIOException(e);
    }
    final ByteBuffer words = ByteBuffer.wrap(stored).order(ByteOrder.LITTLE_ENDIAN);
    int offset = FIRST_PAGE;
    while (offset + Integer.BYTES < stored.length) {
      final int length = words.getInt(offset);
      if (length > 0 && length <= stored.length - offset - Integer.BYTES) {
        frames.add(new Frame(offset, length, stored[offset + Integer.BYTES]));
        offset += Integer.BYTES + length + 7 & -8;
      } else {
        offset += 8; // unused bytes between two commits
      }
    }
  }

  /** All frames of one page kind in file order. */
  public List<Frame> ofKind(final int kind) {
    return frames.stream().filter(frame -> frame.kind() == kind).toList();
  }

  /** The stored bytes of an image. */
  public byte[] image(final Frame frame) {
    return Arrays.copyOfRange(stored, frame.image(), frame.image() + frame.length());
  }

  /** Writes the file with {@code bytes} at {@code offset}, and every other byte as it was stored. */
  public void damage(final int offset, final byte... bytes) {
    final byte[] damaged = stored.clone();
    System.arraycopy(bytes, 0, damaged, offset, bytes.length);
    write(damaged);
  }

  /** Clears the length word of each frame, which no reader accepts. */
  public void makeUnreadable(final List<Frame> which) {
    final byte[] damaged = stored.clone();
    for (final Frame frame : which) {
      Arrays.fill(damaged, frame.offset(), frame.image(), (byte) 0);
    }
    write(damaged);
  }

  /** Writes the file as it was stored. */
  public void restore() {
    write(stored);
  }

  private void write(final byte[] content) {
    try {
      Files.write(file, content);
    } catch (final IOException e) {
      throw new UncheckedIOException(e);
    }
  }
}
