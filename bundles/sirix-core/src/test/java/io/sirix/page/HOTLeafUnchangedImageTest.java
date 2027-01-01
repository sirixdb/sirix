/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page;

import io.sirix.access.ResourceConfiguration;
import io.sirix.cache.Allocators;
import io.sirix.index.IndexType;
import io.sirix.index.hot.page.HOTLeafPage;
import io.sirix.node.ByteArrayBytesIn;
import io.sirix.node.Bytes;
import io.sirix.node.BytesOut;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * TXN-313, the check at the serializer: which leaves without a changed entry may be stored, and
 * what a leaf without one stops with while Java assertions are on. What a user's JVM, which runs
 * with them off, stores instead is in {@link HOTLeafUnchangedImageWithoutAssertionsTest}.
 */
@Verifies("TXN-313")
final class HOTLeafUnchangedImageTest {

  private static final int ENTRIES = 5;
  private static final long PAGE_KEY = 4711;

  private HOTLeafPage stored;

  @BeforeEach
  void storedLeaf() {
    Allocators.getInstance().init(1L << 30);
    stored = new HOTLeafPage(PAGE_KEY, 1, IndexType.PROJECTION);
    for (int i = 0; i < ENTRIES; i++) {
      assertTrue(stored.put(new byte[] {(byte) i}, new byte[] {1, 2, (byte) i}));
    }
    stored.setPageReference(7, new PageReference().setKey(123));
  }

  @AfterEach
  void closeLeaf() {
    stored.close();
  }

  private static ResourceConfiguration config(final VersioningType versioning) {
    return ResourceConfiguration.newBuilder("unchanged-image").versioningApproach(versioning).build();
  }

  /** The number of entries in the image that {@code leaf} stores. */
  private static int storedEntries(final VersioningType versioning, final HOTLeafPage leaf) {
    try (BytesOut<?> sink = Bytes.elasticHeapByteBuffer()) {
      PageKind.serializeHOTLeaf(config(versioning), sink, leaf);
      final ByteArrayBytesIn source = new ByteArrayBytesIn(sink.toByteArray());
      source.position(1);
      try (HOTLeafPage image =
          (HOTLeafPage) PageKind.HOT_LEAF_PAGE.deserializePage(config(versioning), source, SerializationType.DATA)) {
        return image.getEntryCount();
      }
    }
  }

  @ParameterizedTest
  @EnumSource(value = VersioningType.class, names = "FULL", mode = EnumSource.Mode.EXCLUDE)
  void aCopyInWhichNothingChangedStopsTheSerializerByName(final VersioningType versioning) {
    assumeTrue(PageKind.class.desiredAssertionStatus(), "the check is a Java assertion");
    try (HOTLeafPage copy = stored.copyForRevision(2); BytesOut<?> sink = Bytes.elasticHeapByteBuffer()) {
      final var configValue = config(versioning);
      final AssertionError stop =
          assertThrows(AssertionError.class, () -> PageKind.serializeHOTLeaf(configValue, sink, copy));
      assertTrue(stop.getMessage().contains("HOT leaf " + PAGE_KEY), stop::getMessage);
      assertEquals(0, sink.position(), "nothing of the leaf is written before the serializer stops");
    }
  }

  @ParameterizedTest
  @EnumSource(value = VersioningType.class, names = "FULL", mode = EnumSource.Mode.EXCLUDE)
  void theRemovalOfAnAbsentSegmentReferenceIsNoChange(final VersioningType versioning) {
    assumeTrue(PageKind.class.desiredAssertionStatus(), "the check is a Java assertion");
    try (HOTLeafPage copy = stored.copyForRevision(2); BytesOut<?> sink = Bytes.elasticHeapByteBuffer()) {
      assertNull(copy.removePageReference(8));
      final var configValue = config(versioning);
      assertThrows(AssertionError.class, () -> PageKind.serializeHOTLeaf(configValue, sink, copy));
    }
  }

  @ParameterizedTest
  @EnumSource(VersioningType.class)
  void aChangedSegmentReferenceStoresAllEntries(final VersioningType versioning) {
    try (HOTLeafPage added = stored.copyForRevision(2); HOTLeafPage removed = stored.copyForRevision(2)) {
      added.setPageReference(8, new PageReference().setKey(456));
      assertEquals(ENTRIES, storedEntries(versioning, added));
      assertEquals(123, removed.removePageReference(7).getKey(), "the caller gets the reference it removed");
      assertEquals(ENTRIES, storedEntries(versioning, removed));
    }
  }

  @ParameterizedTest
  @EnumSource(VersioningType.class)
  void aNewLeafAndAnImageOfAllEntriesAreStored(final VersioningType versioning) {
    try (HOTLeafPage moved = stored.copyAsFreshPage(PAGE_KEY + 1, 2); HOTLeafPage full = stored.copyForRevision(2)) {
      assertEquals(ENTRIES, storedEntries(versioning, stored));
      assertEquals(ENTRIES, storedEntries(versioning, moved));
      full.markAllEntriesDirty();
      assertEquals(ENTRIES, storedEntries(versioning, full));
    }
  }

  @ParameterizedTest
  @EnumSource(VersioningType.class)
  void aChangedEntryIsStoredAsTheVersioningTypeSays(final VersioningType versioning) {
    try (HOTLeafPage copy = stored.copyForRevision(2)) {
      assertTrue(copy.updateValue(3, new byte[] {9, 9, 9}));
      assertEquals(versioning == VersioningType.FULL
          ? ENTRIES
          : 1, storedEntries(versioning, copy));
    }
  }
}
