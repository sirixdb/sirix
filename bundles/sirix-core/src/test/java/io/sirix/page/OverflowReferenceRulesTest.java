/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page;

import io.sirix.exception.SirixIOException;
import io.sirix.node.Bytes;
import io.sirix.node.MemorySegmentBytesOut;
import io.sirix.settings.Constants;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.DynamicTest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestFactory;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.HexFormat;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.DynamicTest.dynamicTest;

/**
 * What a reference to an overflow page may name and carry, before it is written and after it is
 * read.
 */
@Verifies("FMT-249")
final class OverflowReferenceRulesTest {
  private static final long XXH3_CHECKSUM = 0xFEDC_BA98_7654_3210L;

  /** Frame number 0 names no page: a page written with it could never be read again. */
  @ParameterizedTest
  @ValueSource(longs = {0, 1, 7, 9, -8, Long.MIN_VALUE, Long.MAX_VALUE})
  void anOffsetWithoutAFrameNumberIsNotWritten(final long offset) {
    assertThrows(IllegalStateException.class, () -> OverflowReferences.frameNumber(offset));
  }

  @Test
  void theLargestAndTheSmallestOffsetHaveAFrameNumber() {
    assertEquals(1, OverflowReferences.frameNumber(8));
    assertEquals(Long.MAX_VALUE / 8, OverflowReferences.frameNumber(Long.MAX_VALUE - 7));
  }

  @Test
  void theWidthMayBeTheLastByteOfTheSourceButNotBeMissing() {
    assertEquals(3, OverflowReferences.readKeyWidth(Bytes.wrapForRead(new byte[] {3}), "record page", 1));
    assertThrows(SirixIOException.class,
        () -> OverflowReferences.readKeyWidth(Bytes.wrapForRead(new byte[0]), "record page", 1));
  }

  @Test
  void theReferencesMayEndWithTheSourceButNotBehindIt() {
    assertDoesNotThrow(
        () -> OverflowReferences.requireKeyBytes(Bytes.wrapForRead(new byte[12]), 2, 6, "record page", 1));
    assertThrows(SirixIOException.class,
        () -> OverflowReferences.requireKeyBytes(Bytes.wrapForRead(new byte[11]), 2, 6, "record page", 1));
    assertThrows(SirixIOException.class,
        () -> OverflowReferences.requireKeyBytes(Bytes.wrapForRead(new byte[12]), 1 << 30, 12, "record page", 1));
  }

  @Test
  void aChecksumOfAnotherAlgorithmIsNotWrittenAsCrc32c() {
    final PageReference other = new PageReference().setKey(16);
    other.setHash(0x0102_0304L);
    try (MemorySegmentBytesOut out = new MemorySegmentBytesOut(16)) {
      assertThrows(IllegalStateException.class,
          () -> OverflowReferences.writeHash(out, SerializationType.HASH_FORM_CRC32C, other));
      assertEquals(0, out.writePosition());
    }
  }

  /**
   * A page may be serialized ahead of its commit, when only some of its overflow pages have a place.
   */
  @Test
  void aReferenceWithoutAPlaceIsZeroBesideWrittenOnes() {
    final PageReference written = new PageReference().setKey(16);
    written.setOverflowHash(0x0102_0304L);
    final PageReference unwritten = new PageReference();
    try (MemorySegmentBytesOut out = new MemorySegmentBytesOut(16)) {
      for (final PageReference reference : List.of(written, unwritten)) {
        OverflowReferences.writeKey(out, 1, reference.getKey());
        OverflowReferences.writeHash(out, SerializationType.HASH_FORM_CRC32C, reference);
      }
      assertArrayEquals(HexFormat.of().parseHex("02010203040000000000"), out.toByteArray());
    }
  }

  @ParameterizedTest
  @ValueSource(longs = {0x1_0000_0000L, -1, XXH3_CHECKSUM})
  void aChecksumWiderThanFourBytesIsRefusedAndChangesNothing(final long checksum) {
    final PageReference reference = new PageReference();
    reference.setOverflowHash(7);
    assertThrows(IllegalArgumentException.class, () -> reference.setOverflowHash(checksum));
    assertThrows(IllegalArgumentException.class, () -> reference.setWrittenHash(checksum));
    assertEquals(7, reference.getHashAsLong());

    try (OverflowPage page = new OverflowPage(new byte[] {1})) {
      final PageReference pending = pending(page);
      pending.requestOverflowChecksum();
      assertThrows(IllegalArgumentException.class, () -> pending.completePendingPageWrite(4096, checksum));
      assertTrue(pending.hasPendingPageWrite());
      assertSame(page, pending.getPage());
      assertEquals(Constants.NULL_ID_LONG, pending.getKey());
      assertFalse(pending.hasHash());
    }
  }

  @ParameterizedTest
  @ValueSource(longs = {0, 1, 0xFFFF_FFFFL})
  void aFourByteChecksumCompletesAPendingOverflowPage(final long checksum) {
    try (OverflowPage page = new OverflowPage(new byte[] {1})) {
      final PageReference pending = pending(page);
      pending.requestOverflowChecksum();
      pending.completePendingPageWrite(4096, checksum);
      assertFalse(pending.hasPendingPageWrite());
      assertNull(pending.getPage());
      assertEquals(4096, pending.getKey());
      assertTrue(pending.hasHash());
      assertTrue(pending.usesOverflowChecksum());
      assertEquals(checksum, pending.getHashAsLong());
    }
  }

  /** The value handed over with "no checksum" has no meaning and must not be looked at. */
  @Test
  void aStoreWithoutChecksumsCompletesAPendingOverflowPage() {
    try (OverflowPage page = new OverflowPage(new byte[] {1})) {
      final PageReference pending = pending(page);
      pending.requestOverflowChecksum();
      pending.completePendingPageWrite(4096, XXH3_CHECKSUM, false);
      assertEquals(4096, pending.getKey());
      assertFalse(pending.hasHash());
    }
  }

  @Test
  void aPendingPageOfAnotherKindKeepsItsEightByteChecksum() {
    try (OverflowPage page = new OverflowPage(new byte[] {1})) {
      final PageReference pending = pending(page);
      pending.completePendingPageWrite(4096, XXH3_CHECKSUM);
      assertTrue(pending.hasHash());
      assertFalse(pending.usesOverflowChecksum());
      assertEquals(XXH3_CHECKSUM, pending.getHashAsLong());
    }
  }

  @Test
  void anExistingEightByteChecksumIsNeverReadAsCrc32c() {
    final PageReference other = new PageReference();
    other.setHash(7);
    assertThrows(IllegalStateException.class, other::requestOverflowChecksum);
    assertFalse(other.usesOverflowChecksum());

    final PageReference overflow = new PageReference();
    overflow.setOverflowHash(7);
    overflow.requestOverflowChecksum();
    assertTrue(overflow.usesOverflowChecksum());
    assertEquals(7, overflow.getHashAsLong());
  }

  /**
   * The algorithm belongs to the reference: a writer result goes where the reference asked for it.
   */
  @Test
  void aWrittenChecksumTakesTheAlgorithmTheReferenceSelected() {
    final PageReference overflow = new PageReference();
    overflow.requestOverflowChecksum();
    assertFalse(overflow.hasHash());
    overflow.setWrittenHash(0xFFFF_FFFFL);
    assertTrue(overflow.usesOverflowChecksum());
    assertTrue(overflow.hasHash());
    assertEquals(0xFFFF_FFFFL, overflow.getHashAsLong());

    final PageReference other = new PageReference();
    other.setWrittenHash(XXH3_CHECKSUM);
    assertFalse(other.usesOverflowChecksum());
    assertTrue(other.hasHash());
    assertEquals(XXH3_CHECKSUM, other.getHashAsLong());
    overflow.setHash(XXH3_CHECKSUM);
    assertFalse(overflow.usesOverflowChecksum());
  }

  /** A serializer leaves out only a reference that never named anything. */
  @TestFactory
  List<DynamicTest> onlyAnUnusedReferenceIsAStructuralPlaceholder() {
    assertTrue(new PageReference().isVirginStructuralPlaceholder());
    final PageReference key = new PageReference().setKey(8);
    final PageReference logKey = new PageReference().setLogKey(1);
    final PageReference generation = new PageReference();
    generation.setActiveTilGeneration(1);
    final PageReference page = new PageReference();
    page.setPage(new OverflowPage(new byte[] {1}));
    final PageReference pending = pending(new OverflowPage(new byte[] {1}));
    final PageReference fragments = new PageReference();
    fragments.addPageFragment(new PageFragmentKeyImpl(1, 8));
    final PageReference hash = new PageReference();
    hash.setHash(0);
    final PageReference overflow = new PageReference();
    overflow.requestOverflowChecksum();
    return List.of(used("offset", key), used("log key", logKey), used("log generation", generation), used("page", page),
        used("pending write", pending), used("older fragment", fragments), used("checksum", hash),
        used("requested overflow checksum", overflow));
  }

  private static DynamicTest used(final String what, final PageReference reference) {
    return dynamicTest(what, () -> assertFalse(reference.isVirginStructuralPlaceholder()));
  }

  private static PageReference pending(final OverflowPage page) {
    final PageReference reference = new PageReference();
    reference.setPage(page);
    reference.replaceAndBindPendingPageWrite(page, page);
    return reference;
  }
}
