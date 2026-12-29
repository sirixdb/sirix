package io.sirix.page;

import io.sirix.access.ResourceConfiguration;
import io.sirix.cache.Allocators;
import io.sirix.index.IndexType;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * VER-301: a page that has to keep a record fails if the record is nowhere to be found, instead of
 * being written without it.
 */
@Verifies("VER-301")
final class SlotCopyRefusalTest {
  private static final int PAGE = 3;
  private static final int SLOT = 7;

  @BeforeAll
  static void initializeAllocator() {
    Allocators.getInstance().init(256L * 1024 * 1024);
  }

  @Test
  void copyingARecordTheSourceDoesNotHoldIsRefused() {
    final var config = ResourceConfiguration.newBuilder("slot-copy").build();
    final var source = page(config, 1);
    final var target = page(config, 2);
    try {
      final var refused = assertThrows(IllegalStateException.class, () -> target.copySlotFromPage(source, SLOT));

      assertEquals("Page 3 does not hold a record in slot 7", refused.getMessage());
      assertNull(target.getSlot(SLOT));
      assertTrue(target.getReferencesMap().isEmpty());
    } finally {
      target.close();
      source.close();
    }
  }

  @Test
  void aPageThatHasToKeepAMissingRecordIsNotWritten() {
    final var config = ResourceConfiguration.newBuilder("slot-copy").build();
    final var complete = page(config, 1);
    final var modified = page(config, 2);
    try {
      modified.setCompletePageRef(complete);
      modified.markSlotForPreservation(SLOT);

      assertThrows(IllegalStateException.class, () -> modified.addReferences(config));
      assertTrue(modified.isSlotMarkedForPreservation(SLOT), "the record is still owed");
    } finally {
      modified.close();
      complete.close();
    }
  }

  @Test
  void aRecordHeldByAReferenceAloneIsCopiedAsThatReference() {
    final var config = ResourceConfiguration.newBuilder("slot-copy").build();
    final var source = page(config, 1);
    final var target = page(config, 2);
    final long recordKey = PAGE * 1024L + SLOT;
    final var overflow = new PageReference().setKey(4_096);
    try {
      source.setPageReference(recordKey, overflow);
      target.markSlotForPreservation(SLOT);

      target.copySlotFromPage(source, SLOT);

      assertEquals(4_096, target.getPageReference(recordKey).getKey());
      assertEquals(1, target.getReferencesMap().size());
      assertFalse(target.isSlotMarkedForPreservation(SLOT));
    } finally {
      target.close();
      source.close();
    }
  }

  private static KeyValueLeafPage page(final ResourceConfiguration config, final int revision) {
    return new KeyValueLeafPage(PAGE, IndexType.DOCUMENT, config, revision, null, null, false);
  }
}
