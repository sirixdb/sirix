/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */

package io.sirix.page;

import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.HashType;
import io.sirix.index.IndexType;
import io.sirix.node.interfaces.DataRecord;
import io.sirix.node.interfaces.FlyweightNode;
import io.sirix.node.interfaces.StructNode;
import io.sirix.node.json.ArrayNode;
import io.sirix.node.json.ObjectNamedArrayNode;
import io.sirix.node.json.ObjectNamedObjectNode;
import io.sirix.node.json.ObjectNode;
import io.sirix.node.json.StringNode;
import io.sirix.settings.Constants;
import io.sirix.settings.Fixed;
import net.openhft.hashing.LongHashFunction;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.util.Arrays;

import static io.sirix.cache.MemorySegmentAllocator.SIXTYFOUR_KB;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;

/**
 * FMT-501 on a full page: a container whose descendant count needs more bytes than before, on a
 * page whose heap has no room left for the longer record, keeps every field, the new count
 * included, when the page retains the record outside its heap.
 *
 * <p>
 * The count is the record's last field, so reading it needs the record's length. On the page the
 * slot directory states that length; the longer record is first built in scratch storage, where no
 * directory describes it. The four JSON container kinds are covered. Each case asserts that the
 * page did retain the record outside its heap, so a fixture that stops filling the page fails
 * instead of passing unexercised.
 *
 * <p>
 * A record without a count takes the same way off a full page; a string leaf whose sibling key
 * changes its width stands for those kinds.
 */
final class DetachedCountFieldOverflowTest {

  private static final long PARENT_KEY = 0L;
  private static final long CONTAINER_KEY = 1L;
  private static final long RIGHT_SIBLING_KEY = 900L;
  private static final long LEFT_SIBLING_KEY = Fixed.NULL_NODE_KEY.getStandardProperty();
  private static final long FIRST_CHILD_KEY = 2L;
  private static final long LAST_CHILD_KEY = 7L;
  private static final long CHILD_COUNT = 3L;
  private static final int NAME_KEY = 17;
  private static final long PATH_NODE_KEY = 4L;

  /** One LEB128 byte before, three after. */
  private static final long COUNT_BEFORE = 5L;
  private static final long COUNT_AFTER = 1_000_000L;

  /** Far more width changes than the room the fillers leave can hold. */
  private static final int MAX_CHANGES = 64;

  private Arena arena;
  private KeyValueLeafPage page;

  @BeforeEach
  @SuppressWarnings("MustBeClosedChecker") // fixture-scoped arena, closed in teardown
  void setUp() {
    arena = Arena.ofConfined();
    final ResourceConfiguration configuration =
        new ResourceConfiguration.Builder("overflow").hashKind(HashType.NONE).descendantCounts(true).build();
    page = new KeyValueLeafPage(0L, IndexType.DOCUMENT, configuration, 1, arena.allocate(SIXTYFOUR_KB), null);
  }

  @AfterEach
  void tearDown() {
    if (page != null) {
      page.close();
    }
    if (arena != null) {
      arena.close();
    }
  }

  @ParameterizedTest(name = "{0}")
  @ValueSource(strings = {"ARRAY", "OBJECT", "OBJECT_NAMED_OBJECT", "OBJECT_NAMED_ARRAY"})
  @DisplayName("FMT-501: a count that outgrows its bytes on a full page keeps the whole record")
  void countGrowsOnAFullPage(final String kind) {
    final LongHashFunction hash = LongHashFunction.xx3();
    final FlyweightNode container = switch (kind) {
      case "ARRAY" -> new ArrayNode(CONTAINER_KEY, PARENT_KEY, PATH_NODE_KEY, 0, 1, RIGHT_SIBLING_KEY, LEFT_SIBLING_KEY,
          FIRST_CHILD_KEY, LAST_CHILD_KEY, CHILD_COUNT, COUNT_BEFORE, 0L, hash, (byte[]) null);
      case "OBJECT" -> new ObjectNode(CONTAINER_KEY, PARENT_KEY, 0, 1, RIGHT_SIBLING_KEY, LEFT_SIBLING_KEY,
          FIRST_CHILD_KEY, LAST_CHILD_KEY, CHILD_COUNT, COUNT_BEFORE, 0L, hash, (byte[]) null);
      case "OBJECT_NAMED_OBJECT" ->
        new ObjectNamedObjectNode(CONTAINER_KEY, PARENT_KEY, RIGHT_SIBLING_KEY, LEFT_SIBLING_KEY, FIRST_CHILD_KEY,
            LAST_CHILD_KEY, NAME_KEY, PATH_NODE_KEY, 0, 1, 0L, CHILD_COUNT, COUNT_BEFORE, hash, (byte[]) null);
      default ->
        new ObjectNamedArrayNode(CONTAINER_KEY, PARENT_KEY, RIGHT_SIBLING_KEY, LEFT_SIBLING_KEY, FIRST_CHILD_KEY,
            LAST_CHILD_KEY, NAME_KEY, PATH_NODE_KEY, 0, 1, 0L, CHILD_COUNT, COUNT_BEFORE, hash, (byte[]) null);
    };
    container.setWriteSingleton(true);
    final int slot = (int) CONTAINER_KEY;
    page.serializeNewRecord(container, CONTAINER_KEY, slot);
    assertNull(page.getRecord(slot), "the container starts inside the page heap");

    fillHeap(slot + 1, hash);

    final MemorySegment slottedPage = page.getSlottedPage();
    container.bind(slottedPage, PageLayout.heapAbsoluteOffset(PageLayout.getDirHeapOffset(slottedPage, slot)),
        CONTAINER_KEY, slot);
    container.setOwnerPage(page);
    assertEquals(COUNT_BEFORE, ((StructNode) container).getDescendantCount());

    // The fillers stop at their size estimate, which leaves room for a few container records. Each
    // change of the count's width appends the record again, so alternating between a one-byte and
    // a three-byte count uses that room up; the change that no longer fits is the one under test.
    long expectedCount = COUNT_BEFORE;
    for (int change = 0; change < MAX_CHANGES && page.getRecord(slot) == null; change++) {
      expectedCount = expectedCount == COUNT_BEFORE
          ? COUNT_AFTER
          : COUNT_BEFORE;
      ((StructNode) container).setDescendantCount(expectedCount);
    }

    final DataRecord retained = page.getRecord(slot);
    assertNotNull(retained, "the fixture did not fill the heap: every changed record still fitted inside it");
    final StructNode record = assertInstanceOf(StructNode.class, retained);
    assertEquals(container.getClass(), retained.getClass());
    assertEquals(expectedCount, record.getDescendantCount(), "descendantCount");
    assertEquals(CHILD_COUNT, record.getChildCount(), "childCount");
    assertEquals(PARENT_KEY, record.getParentKey(), "parentKey");
    assertEquals(RIGHT_SIBLING_KEY, record.getRightSiblingKey(), "rightSiblingKey");
    assertEquals(LEFT_SIBLING_KEY, record.getLeftSiblingKey(), "leftSiblingKey");
    assertEquals(FIRST_CHILD_KEY, record.getFirstChildKey(), "firstChildKey");
    assertEquals(LAST_CHILD_KEY, record.getLastChildKey(), "lastChildKey");
    assertEquals(CONTAINER_KEY, record.getNodeKey(), "nodeKey");
  }

  @Test
  @DisplayName("a leaf record that outgrows its bytes on a full page keeps the whole record")
  void aLeafGrowsOnAFullPage() {
    final LongHashFunction hash = LongHashFunction.xx3();
    final byte[] value = {'l', 'e', 'a', 'f'};
    final int slot = (int) CONTAINER_KEY;
    final StringNode leaf = new StringNode(CONTAINER_KEY, PARENT_KEY, 0, 1, RIGHT_SIBLING_KEY, LEFT_SIBLING_KEY, 0L,
        value, hash, (byte[]) null);
    leaf.setWriteSingleton(true);
    page.serializeNewRecord(leaf, CONTAINER_KEY, slot);
    assertNull(page.getRecord(slot), "the leaf starts inside the page heap");

    fillHeap(slot + 1, hash);

    final MemorySegment slottedPage = page.getSlottedPage();
    leaf.bind(slottedPage, PageLayout.heapAbsoluteOffset(PageLayout.getDirHeapOffset(slottedPage, slot)), CONTAINER_KEY,
        slot);
    leaf.setOwnerPage(page);

    // Each change of the sibling key's width appends the record again, as for the containers above.
    long expectedSibling = RIGHT_SIBLING_KEY;
    for (int change = 0; change < MAX_CHANGES && page.getRecord(slot) == null; change++) {
      expectedSibling = expectedSibling == RIGHT_SIBLING_KEY
          ? CONTAINER_KEY + 1
          : RIGHT_SIBLING_KEY;
      leaf.setRightSiblingKey(expectedSibling);
    }

    final DataRecord retained = page.getRecord(slot);
    assertNotNull(retained, "the fixture did not fill the heap: every changed record still fitted inside it");
    final StringNode record = assertInstanceOf(StringNode.class, retained);
    assertEquals(expectedSibling, record.getRightSiblingKey(), "rightSiblingKey");
    assertEquals(LEFT_SIBLING_KEY, record.getLeftSiblingKey(), "leftSiblingKey");
    assertEquals(PARENT_KEY, record.getParentKey(), "parentKey");
    assertEquals(CONTAINER_KEY, record.getNodeKey(), "nodeKey");
    assertEquals("leaf", record.getValue(), "value");
  }

  /**
   * Fills the heap with string records from {@code firstSlot} on, large ones first and ever smaller
   * ones after, until not even an empty string fits: less room is then left than any container record
   * needs.
   */
  private void fillHeap(final int firstSlot, final LongHashFunction hash) {
    int slot = firstSlot;
    for (final int length : new int[] {300, 24, 0}) {
      final byte[] value = new byte[length];
      Arrays.fill(value, (byte) 'v');
      while (true) {
        if (slot == Constants.NDP_NODE_COUNT) {
          throw new AssertionError("the fixture ran out of slots before the heap was full");
        }
        final StringNode filler =
            new StringNode(slot, PARENT_KEY, 0, 1, slot + 1L, slot - 1L, 0L, value, hash, (byte[]) null);
        page.serializeNewRecord(filler, slot, slot);
        if (page.getRecord(slot++) != null) {
          break; // this one no longer fitted inside the heap
        }
      }
    }
  }
}
