/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.io;

import io.sirix.exception.SirixIOException;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.constraints.IntRange;
import net.openhft.hashing.LongHashFunction;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * FMT-226: the reserved header fields hold zero. Every image here is otherwise intact, with its
 * checksum computed by hand over the bytes it protects, so the reserved field alone decides.
 */
class ReservedHeaderFieldsPropertyTest {

  private static final long UUID_MSB = 0x0011223344556677L;
  private static final long UUID_LSB = 0x8899AABBCCDDEEFFL;

  /** FMT-102: the three spare bytes at offsets 13 to 15, the XXH3-64 of bytes [0, 56) at 56. */
  private static ByteBuffer superblock(final byte role, final int spare13, final int spare14, final int spare15) {
    final ByteBuffer bytes = Superblock.build(role, UUID_MSB, UUID_LSB).order(ByteOrder.LITTLE_ENDIAN);
    bytes.put(13, (byte) spare13).put(14, (byte) spare14).put(15, (byte) spare15);
    final byte[] prefix = new byte[56];
    bytes.duplicate().position(0).get(prefix);
    bytes.putLong(56, LongHashFunction.xx3().hashBytes(prefix));
    return bytes;
  }

  @Property(tries = 2000)
  void aSuperblockIsAcceptedExactlyWhenItsSpareBytesAreZero(@ForAll @IntRange(min = 0, max = 255) final int spare13,
      @ForAll @IntRange(min = 0, max = 255) final int spare14, @ForAll @IntRange(min = 0, max = 255) final int spare15,
      @ForAll final boolean revisionsFile) {
    final byte role = revisionsFile
        ? Superblock.ROLE_REVISIONS
        : Superblock.ROLE_DATA;
    final ByteBuffer bytes = superblock(role, spare13, spare14, spare15);
    if ((spare13 | spare14 | spare15) == 0) {
      assertDoesNotThrow(() -> Superblock.validate(bytes, role, "fixture"));
      return;
    }
    final SirixIOException refusal =
        assertThrows(SirixIOException.class, () -> Superblock.validate(bytes, role, "fixture"));
    assertTrue(refusal.getMessage().contains("spare bytes"), refusal.getMessage());
  }

  @Property
  void eachSpareByteAloneIsRefused(@ForAll @IntRange(min = 0, max = 2) final int which,
      @ForAll @IntRange(min = 1, max = 255) final int value) {
    final int[] spare = new int[3];
    spare[which] = value;
    final ByteBuffer bytes = superblock(Superblock.ROLE_DATA, spare[0], spare[1], spare[2]);
    final SirixIOException refusal =
        assertThrows(SirixIOException.class, () -> Superblock.validate(bytes, Superblock.ROLE_DATA, "fixture"));
    assertTrue(refusal.getMessage().contains("spare bytes"), refusal.getMessage());
  }

  private static long xxh3(final long... words) {
    final ByteBuffer bytes = ByteBuffer.allocate(words.length * Long.BYTES).order(ByteOrder.LITTLE_ENDIAN);
    for (final long word : words) {
      bytes.putLong(word);
    }
    return LongHashFunction.xx3().hashBytes(bytes.array());
  }

  /**
   * FMT-106: {@code [u32 revision][u32 reserved][i64 offset][i64 timestamp][i64 record checksum]
   * [i64 root hash][i64 entry checksum]}. The record checksum covers offset, timestamp and root hash;
   * the entry checksum covers the 40-byte prefix as a writer produces it, with a zero reserved word.
   */
  private static ByteBuffer tailLogEntry(final int base, final int revision, final int reservedWord, final long offset,
      final long timestampMicros, final long rootHash) {
    final long recordChecksum = xxh3(offset, timestampMicros, rootHash);
    final ByteBuffer writerPrefix = ByteBuffer.allocate(40).order(ByteOrder.LITTLE_ENDIAN);
    writerPrefix.putInt(revision)
                .putInt(0)
                .putLong(offset)
                .putLong(timestampMicros)
                .putLong(recordChecksum)
                .putLong(rootHash);
    final ByteBuffer slot = ByteBuffer.allocate(base + 48).order(ByteOrder.LITTLE_ENDIAN);
    slot.putInt(base, revision)
        .putInt(base + 4, reservedWord)
        .putLong(base + 8, offset)
        .putLong(base + 16, timestampMicros)
        .putLong(base + 24, recordChecksum)
        .putLong(base + 32, rootHash)
        .putLong(base + 40, LongHashFunction.xx3().hashBytes(writerPrefix.array()));
    return slot;
  }

  @Property(tries = 2000)
  void aTailLogEntryIsValidExactlyWhenItsReservedWordIsZero(
      @ForAll @IntRange(min = 0, max = Integer.MAX_VALUE) final int revision, @ForAll final int reservedWord,
      @ForAll final long offset, @ForAll final long timestampMicros, @ForAll final long rootHash,
      @ForAll @IntRange(min = 0, max = 64) final int base) {
    final ByteBuffer slot = tailLogEntry(base, revision, reservedWord, offset, timestampMicros, rootHash);
    assertEquals(reservedWord == 0, IOStorage.tailLogEntryValidAt(slot, base));
    // The same entry with a zero reserved word is the writer's image and is valid.
    assertTrue(IOStorage.tailLogEntryValidAt(tailLogEntry(base, revision, 0, offset, timestampMicros, rootHash), base));
  }

  @Property
  void aSingleBitOfTheReservedWordInvalidatesTheEntry(@ForAll @IntRange(min = 0, max = 31) final int bit) {
    final ByteBuffer slot = tailLogEntry(0, 7, 1 << bit, 4096L, 1_700_000_000_000_000L, 0x1234L);
    assertEquals(false, IOStorage.tailLogEntryValidAt(slot, 0));
  }
}
