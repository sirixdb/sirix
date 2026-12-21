/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.io;

import net.openhft.hashing.LongHashFunction;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Random;
import java.util.concurrent.Executors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.abort;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/** FMT-202. Admission checks must work even on hosts without a native checksum library. */
final class NativePageChecksumTest {
  private static final LongHashFunction JAVA = LongHashFunction.xx3();

  @Test
  void noSettingMalformedPathsAndUnavailableLibrariesLeaveJavaInCharge(@TempDir final Path directory) {
    assertNull(NativePageChecksum.load(null));
    assertNull(NativePageChecksum.load(""));
    assertNull(NativePageChecksum.load("   "));
    assertNull(NativePageChecksum.load("/invalid\0name"));
    assertNull(NativePageChecksum.load("libxxhash.so.0"));
    assertNull(NativePageChecksum.load(directory.resolve("missing.so").toString()));
  }

  @Test
  void aLoadableLibraryWithoutTheSymbolIsUnavailable() {
    final Path libc = Path.of("/usr/lib/x86_64-linux-gnu/libc.so.6");
    assumeTrue(Files.isRegularFile(libc));
    assertNull(NativePageChecksum.load(libc.toString()));
  }

  @Test
  void aRelativePathIsRejectedEvenWhenItResolvesToTheCorrectLibrary() {
    final Path library = installedLibrary();
    final Path relative = Path.of("").toAbsolutePath().relativize(library);
    assertTrue(Files.isRegularFile(relative));
    assertNull(NativePageChecksum.load(relative.toString()));
  }

  @Test
  void compatibilityRequiresTheSuppliedBytesAndEveryResultBit() {
    assertNull(NativePageChecksum.verified(range -> JAVA.hashBytes(new byte[Math.toIntExact(range.byteSize())])));
    assertNull(NativePageChecksum.verified(range -> javaHash(range) ^ Long.MIN_VALUE));
    // XXH3 uses a separate long-input algorithm above 240 bytes.
    assertNull(NativePageChecksum.verified(range -> javaHash(range) ^ (range.byteSize() <= 240
        ? 1L
        : 0L)));
    assertNull(NativePageChecksum.verified(range -> javaHash(range) ^ (range.byteSize() > 240
        ? 1L
        : 0L)));
    final NativePageChecksum accepted = NativePageChecksum.verified(NativePageChecksumTest::javaHash);
    assertNotNull(accepted);
    try (final Arena arena = Arena.ofConfined()) {
      final MemorySegment bytes = arena.allocate(21).fill((byte) 42);
      assertEquals(javaHash(bytes), accepted.hash(bytes));
    }
  }

  @Test
  void acceptsCandidateMatchingJavaXxh3() {
    assertNotNull(
        NativePageChecksum.verified(input -> LongHashFunction.xx3().hashBytes(input.toArray(ValueLayout.JAVA_BYTE))));
  }

  @Test
  void rejectsMismatchOnlyFor17To128Bytes() {
    assertRejectedForNonzeroInput(17, 128);
  }

  @Test
  void rejectsMismatchOnlyFor1To16Bytes() {
    assertRejectedForNonzeroInput(1, 16);
  }

  @Test
  void rejectsMismatchInEachShortInputBranch() {
    assertRejectedForNonzeroInput(1, 3);
    assertRejectedForNonzeroInput(4, 8);
    assertRejectedForNonzeroInput(9, 16);
  }

  @Test
  void installedLibraryHashesUnalignedReadOnlyRangesAcrossLengthBoundaries() {
    final NativePageChecksum checksum = installedChecksum();
    final byte[] data = new byte[65536 + 13];
    new Random(319).nextBytes(data);
    try (final Arena arena = Arena.ofConfined()) {
      final MemorySegment page = arena.allocate(data.length, 8);
      page.copyFrom(MemorySegment.ofArray(data));
      for (final int length : new int[] {1, 3, 4, 8, 9, 15, 16, 17, 31, 32, 63, 64, 65, 127, 128, 129, 239, 240, 241,
          1023, 1024, 1025, 4096, 65536}) {
        final MemorySegment range = page.asSlice(5, length).asReadOnly();
        assertEquals(JAVA.hashBytes(data, 5, length), checksum.hash(range), "length " + length);
      }
      data[4100] ^= 1;
      page.set(ValueLayout.JAVA_BYTE, 4100, data[4100]);
      assertEquals(JAVA.hashBytes(data, 5, 4096), checksum.hash(page.asSlice(5, 4096)));
    }
  }

  @Test
  void installedLibraryRespectsConfinedAndClosedSegments() throws Exception {
    final NativePageChecksum checksum = installedChecksum();
    final MemorySegment range;
    try (final Arena arena = Arena.ofConfined(); final var worker = Executors.newVirtualThreadPerTaskExecutor()) {
      range = arena.allocate(47);
      worker.submit(() -> assertThrows(WrongThreadException.class, () -> checksum.hash(range))).get();
    }
    assertThrows(IllegalStateException.class, () -> checksum.hash(range));
  }

  private static void assertRejectedForNonzeroInput(int minLength, int maxLength) {
    NativePageChecksum candidate = input -> {
      byte[] bytes = input.toArray(ValueLayout.JAVA_BYTE);
      long hash = LongHashFunction.xx3().hashBytes(bytes);
      if (bytes.length >= minLength && bytes.length <= maxLength) {
        for (byte value : bytes) {
          if (value != 0) {
            return hash ^ 1L;
          }
        }
      }
      return hash;
    };
    assertNull(NativePageChecksum.verified(candidate),
        "Accepted a checksum mismatch for nonzero inputs of " + minLength + " to " + maxLength + " bytes");
  }

  private static long javaHash(final MemorySegment segment) {
    return JAVA.hashBytes(segment.toArray(ValueLayout.JAVA_BYTE));
  }

  private static NativePageChecksum installedChecksum() {
    final Path path = installedLibrary();
    final NativePageChecksum checksum = NativePageChecksum.load(path.toString());
    assertNotNull(checksum, "could not use installed libxxhash at " + path);
    return checksum;
  }

  private static Path installedLibrary() {
    assumeTrue("Linux".equals(System.getProperty("os.name")) && ValueLayout.ADDRESS.byteSize() == Long.BYTES);
    for (final String location : new String[] {"/usr/lib/x86_64-linux-gnu/libxxhash.so.0",
        "/usr/lib/aarch64-linux-gnu/libxxhash.so.0", "/usr/lib64/libxxhash.so.0", "/usr/lib/libxxhash.so.0"}) {
      final Path library = Path.of(location);
      if (Files.isRegularFile(library)) {
        return library;
      }
    }
    return abort("libxxhash is unavailable");
  }
}
