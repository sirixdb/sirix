package io.sirix.page;

import io.sirix.exception.SirixIOException;
import io.sirix.node.NodeKind;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;

import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The refusals of FMT-253 for the templates of a record page, with pages of one record in slot 2. The
 * record is a text value: its kind, the number of its template, its fields.
 */
@Verifies("FMT-253")
final class RecordPageTemplatesConformanceTest {

  private static final byte TEXT = NodeKind.STRING_VALUE.getId();
  private static final int SLOT = 2;

  /** The fields parent, right, left, own revision, hash and value of a text with one byte for each of the first. */
  private static final byte[] TEMPLATE = {TEXT, 6, 0, 1, 2, 3, 4, 5};
  private static final byte[] STORED = {TEXT, 0, 11, 12, 13, 14, 15, 0, 4, 65, 66};
  private static final byte[] RECORD = {TEXT, 0, 1, 2, 3, 4, 5, 11, 12, 13, 14, 15, 0, 4, 65, 66};

  @Test
  @DisplayName("a record gets the offsets of its template back")
  void intact() {
    assertArrayEquals(RECORD, expand(state(1), TEMPLATE, 1, 0, STORED, TEXT));
  }

  @Test
  @DisplayName("a template number that the page does not have is refused, also if the page before had it")
  void unknownTemplate() {
    final PageKind.SlottedPageDecodeState state = state(256);
    final byte[] two = {TEXT, 6, 0, 1, 2, 3, 4, 5, TEXT, 6, 0, 1, 2, 3, 4, 5};
    assertArrayEquals(RECORD, expand(state, two, 2, 1, STORED, TEXT));
    for (final int template : new int[] {1, 2, 255}) {
      assertRefused("template", () -> expand(state, two, 1, template, STORED, TEXT));
    }
  }

  @Test
  @DisplayName("a template with more or fewer fields than its kind is refused")
  void numberOfFields() {
    assertRefused("template 0 has 5 fields", () -> expand(state(1), new byte[] {TEXT, 5, 0, 1, 2, 3, 4}, 1, 0, STORED, TEXT));
    assertRefused("template 0 has 7 fields",
        () -> expand(state(1), new byte[] {TEXT, 7, 0, 1, 2, 3, 4, 5, 6}, 1, 0, STORED, TEXT));
    assertRefused("template 0 has 0 fields", () -> expand(state(1), new byte[] {0, 0}, 1, 0, STORED, (byte) 0));
  }

  @Test
  @DisplayName("a template whose first offset is not 0 or that has an offset below the one before is refused")
  void offsets() {
    for (final int field : new int[] {0, 2, 3, 4, 5}) {
      final byte[] template = {TEXT, 6, 0, 5, 5, 5, 5, 5};
      template[2 + field] = (byte) (field == 0
          ? 1
          : 4);
      assertRefused("for field " + field + " ", () -> expand(state(1), template, 1, 0, STORED, TEXT));
    }
  }

  @Test
  @DisplayName("a record with another kind in front than in the directory is refused")
  void kindInFront() {
    final byte[] stored = STORED.clone();
    stored[0] = NodeKind.TEXT.getId();
    assertRefused("in front of its record", () -> expand(state(1), TEMPLATE, 1, 0, stored, TEXT));
    assertRefused("kind", () -> expand(state(1), TEMPLATE, 1, 0, stored, NodeKind.TEXT.getId()));
  }

  @Test
  @DisplayName("the bit of a left out hash is refused for a kind without one")
  void hashOfAKindWithoutOne() {
    final PageKind.SlottedPageDecodeState state = state(1);
    state.bindHashElision(true, new byte[] {1});
    assertRefused("hash", () -> expand(state, TEMPLATE, 1, 0, STORED, TEXT));
    state.bindHashElision(true, new byte[] {0});
    assertArrayEquals(RECORD, expand(state, TEMPLATE, 1, 0, STORED, TEXT));
  }

  private static PageKind.SlottedPageDecodeState state(final int templates) {
    return new PageKind.SlottedPageDecodeState(templates);
  }

  /** The record of a page in memory, by what the sections of its page say. */
  private static byte[] expand(final PageKind.SlottedPageDecodeState state, final byte[] pool, final int templates,
      final int template, final byte[] stored, final byte kind) {
    final int[] templateOffsets = new int[257];
    for (int number = 0, offset = 0; number < templates; number++) {
      templateOffsets[number] = offset;
      offset += 2 + pool[offset + 1];
    }
    final int[] lengths = new int[1];
    state.bindTemplates(new int[] {PageLayout.packCompactDirEntry(stored.length, kind)}, new byte[] {(byte) template},
        pool, templateOffsets, lengths);
    state.planTemplates(templates, false);
    final int length = state.inMemLengthOf(0, SLOT);
    assertEquals(length, lengths[0]);
    try (final Arena arena = Arena.ofConfined()) {
      final MemorySegment page = arena.allocate(PageLayout.HEAP_START + 64L);
      PageLayout.setDirEntry(page, SLOT, 0, length, kind);
      final MemorySegment source = arena.allocate(stored.length);
      MemorySegment.copy(stored, 0, source, ValueLayout.JAVA_BYTE, 0, stored.length);
      assertEquals(stored.length, state.expandEntryInto(page, 0, SLOT, source, 0, 0));
      final byte[] record = new byte[length];
      MemorySegment.copy(page, ValueLayout.JAVA_BYTE, PageLayout.HEAP_START, record, 0, length);
      return record;
    }
  }

  private static void assertRefused(final String named, final Executable read) {
    final String refusal = assertThrows(SirixIOException.class, read).getMessage();
    assertTrue(refusal.contains(named), refusal);
  }
}
