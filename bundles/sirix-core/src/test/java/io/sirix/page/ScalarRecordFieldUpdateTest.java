/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */

package io.sirix.page;

import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.HashType;
import io.sirix.index.IndexType;
import io.sirix.node.NodeKind;
import io.sirix.node.interfaces.FlyweightNode;
import io.sirix.node.interfaces.StructNode;
import io.sirix.node.json.BooleanNode;
import io.sirix.node.json.NullNode;
import io.sirix.settings.Fixed;
import net.openhft.hashing.LongHashFunction;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.util.List;
import java.util.function.ObjLongConsumer;
import java.util.function.ToLongFunction;
import static io.sirix.cache.MemorySegmentAllocator.SIXTYFOUR_KB;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A JSON boolean or null value that is updated in its page: changing one field of the record
 * changes that field and no other, whatever the widths of the old and the new value, and leaves the
 * other records of the page alone.
 *
 * <p>
 * These two kinds are the scalar records without a payload of variable size: parent key, right and
 * left sibling key, the two revisions, and for the boolean one value byte. A sibling key of such a
 * record is rewritten by every insert, removal and move beside it, and the left one is part of the
 * record's hash (TXN-909), so a write that lands in the wrong field changes a hash silently.
 *
 * <p>
 * A record of the kind is written to a page between two records of the same kind, and every field
 * is set to a value of the same encoded width, to a wider one, to the null key where the field is a
 * key, and back. After each step every field of the record and of both neighbours is read twice:
 * through the object that made the change and through a second one bound to the slot afterwards,
 * which sees only what the page holds. A value of the same width is written in place, so the page
 * heap does not grow; a value of another width appends the record once.
 */
final class ScalarRecordFieldUpdateTest {

  private static final long NULL_KEY = Fixed.NULL_NODE_KEY.getStandardProperty();
  private static final LongHashFunction HASH = LongHashFunction.xx3();

  /** Index of each field in the expected-values array. */
  private static final int PARENT = 0;
  private static final int RIGHT = 1;
  private static final int LEFT = 2;
  private static final int PREVIOUS = 3;
  private static final int MODIFIED = 4;
  private static final int VALUE = 5;
  private static final int FIELDS = 6;

  private static final String[] NAMES =
      {"parentKey", "rightSiblingKey", "leftSiblingKey", "previousRevision", "lastModifiedRevision", "value"};

  private record Field(int index, ToLongFunction<StructNode> get, ObjLongConsumer<StructNode> set) {
  }

  /** The fields both kinds have; the boolean's value is added by {@link #fields(NodeKind)}. */
  private static final List<Field> LINKS_AND_REVISIONS =
      List.of(new Field(PARENT, StructNode::getParentKey, StructNode::setParentKey),
          new Field(RIGHT, StructNode::getRightSiblingKey, StructNode::setRightSiblingKey),
          new Field(LEFT, StructNode::getLeftSiblingKey, StructNode::setLeftSiblingKey),
          new Field(PREVIOUS, StructNode::getPreviousRevisionNumber,
              (node, value) -> node.setPreviousRevision((int) value)),
          new Field(MODIFIED, StructNode::getLastModifiedRevisionNumber,
              (node, value) -> node.setLastModifiedRevision((int) value)));

  private static final Field BOOLEAN_VALUE = new Field(VALUE, node -> ((BooleanNode) node).getValue()
      ? 1
      : 0, (node, value) -> ((BooleanNode) node).setValue(value != 0));

  private Arena arena;
  private KeyValueLeafPage page;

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
  @EnumSource(value = NodeKind.class, names = {"BOOLEAN_VALUE", "NULL_VALUE"})
  @DisplayName("updating one field of a boolean or null record in its page changes that field only")
  void everyFieldUpdatesAlone(final NodeKind kind) {
    newPage();
    final List<Field> fields = fields(kind);

    // Three records of the kind in slots 10, 11 and 12; the middle one is updated.
    final long[][] expected = new long[3][];
    final StructNode[] records = new StructNode[3];
    for (int i = 0; i < 3; i++) {
      final long key = 10L + i;
      expected[i] = initialValues(key);
      records[i] = write(kind, key, expected[i]);
    }
    final int target = 1;
    final StructNode updated = records[target];
    assertAll(kind, fields, expected, records, "after writing");

    for (final Field field : fields) {
      final long initial = expected[target][field.index];
      final long[] steps = field.index <= LEFT
          ? new long[] {initial + 1, initial + 100_000, NULL_KEY, initial}
          : field.index == VALUE
              ? new long[] {1 - initial, initial}
              : new long[] {initial + 1, initial + 100_000, 0, initial};
      long previous = initial;
      for (final long value : steps) {
        final int heapEndBefore = PageLayout.getHeapEnd(page.getSlottedPage());
        field.set.accept(updated, value);
        final int heapEndAfter = PageLayout.getHeapEnd(page.getSlottedPage());
        final String step = NAMES[field.index] + " " + previous + " -> " + value;

        expected[target][field.index] = value;
        if (sameWidth(field.index, previous, value, 10L + target)) {
          assertEquals(heapEndBefore, heapEndAfter, step + ": a value of the same width is written in place");
        } else {
          assertTrue(heapEndAfter > heapEndBefore, step + ": a value of another width appends the record");
        }
        previous = value;
        assertNull(page.getRecord(10 + target), step + ": the record stays inside the page heap");
        assertAll(kind, fields, expected, records, step);
      }
    }
  }

  @ParameterizedTest(name = "{0}")
  @EnumSource(value = NodeKind.class, names = {"BOOLEAN_VALUE", "NULL_VALUE"})
  @DisplayName("a snapshot of a boolean or null record holds every field and survives later updates")
  void aSnapshotHoldsEveryField(final NodeKind kind) {
    newPage();
    final List<Field> fields = fields(kind);
    final long key = 11L; // a true value for the boolean: a zeroed page does not hold one by itself
    final long[] expected = initialValues(key);
    final StructNode written = write(kind, key, expected);

    // Of a record in its page, and of one that is not in a page.
    final StructNode snapshot = (StructNode) ((FlyweightNode) written).toSnapshot();
    final StructNode detached = (StructNode) ((FlyweightNode) create(kind, key, expected)).toSnapshot();
    for (final StructNode copy : List.of(snapshot, detached)) {
      assertEquals(written.getClass(), copy.getClass());
      assertFalse(((FlyweightNode) copy).isBound(), "a snapshot is not bound to a page");
      assertEquals(key, copy.getNodeKey(), "nodeKey");
      for (final Field field : fields) {
        assertEquals(expected[field.index], field.get.applyAsLong(copy), "snapshot " + NAMES[field.index]);
      }
    }

    // The snapshot is a record of its own: later updates of the page do not reach it.
    for (final Field field : fields) {
      field.set.accept(written, field.index == VALUE
          ? 1 - expected[VALUE]
          : expected[field.index] + 100_000);
    }
    for (final Field field : fields) {
      assertEquals(expected[field.index], field.get.applyAsLong(snapshot), "snapshot " + NAMES[field.index]);
    }
  }

  @Test
  @DisplayName("null records are the same node when key and parent agree")
  void nullRecordsAreTheSameNodeWhenKeyAndParentAgree() {
    final long key = 10L;
    final long[] values = initialValues(key);
    final StructNode node = create(NodeKind.NULL_VALUE, key, values);

    final long[] relinked = initialValues(key);
    relinked[RIGHT] += 5;
    relinked[LEFT] += 5;
    final StructNode sameNode = create(NodeKind.NULL_VALUE, key, relinked);
    assertEquals(node, sameNode, "siblings and revisions are not part of the identity");
    assertEquals(node.hashCode(), sameNode.hashCode());

    assertNotEquals(node, create(NodeKind.NULL_VALUE, key + 1, values), "another key");
    final long[] moved = initialValues(key);
    moved[PARENT] += 1;
    assertNotEquals(node, create(NodeKind.NULL_VALUE, key, moved), "another parent");
    assertNotEquals(node, create(NodeKind.BOOLEAN_VALUE, key, values), "a record of another kind");
  }

  @Test
  @DisplayName("boolean records are the same node when key, parent and value agree")
  void booleanRecordsAreTheSameNodeWhenKeyParentAndValueAgree() {
    final long key = 10L;
    final long[] values = initialValues(key);
    final StructNode node = create(NodeKind.BOOLEAN_VALUE, key, values);

    final long[] relinked = initialValues(key);
    relinked[RIGHT] += 5;
    relinked[LEFT] += 5;
    final StructNode sameNode = create(NodeKind.BOOLEAN_VALUE, key, relinked);
    assertEquals(node, sameNode, "siblings and revisions are not part of the identity");
    assertEquals(node.hashCode(), sameNode.hashCode());

    assertNotEquals(node, create(NodeKind.BOOLEAN_VALUE, key + 1, values), "another key");
    final long[] moved = initialValues(key);
    moved[PARENT] += 1;
    assertNotEquals(node, create(NodeKind.BOOLEAN_VALUE, key, moved), "another parent");
    final long[] flipped = initialValues(key);
    flipped[VALUE] = 1 - flipped[VALUE];
    assertNotEquals(node, create(NodeKind.BOOLEAN_VALUE, key, flipped), "another value");
    assertNotEquals(node, create(NodeKind.NULL_VALUE, key, values), "a record of another kind");
  }

  @SuppressWarnings("MustBeClosedChecker") // test-scoped arena, closed in teardown
  private void newPage() {
    arena = Arena.ofConfined();
    final ResourceConfiguration configuration =
        new ResourceConfiguration.Builder("fields").hashType(HashType.ROLLING).build();
    page = new KeyValueLeafPage(0L, IndexType.DOCUMENT, configuration, 1, arena.allocate(SIXTYFOUR_KB), null);
  }

  private static List<Field> fields(final NodeKind kind) {
    if (kind != NodeKind.BOOLEAN_VALUE) {
      return LINKS_AND_REVISIONS;
    }
    return List.of(LINKS_AND_REVISIONS.get(PARENT), LINKS_AND_REVISIONS.get(RIGHT), LINKS_AND_REVISIONS.get(LEFT),
        LINKS_AND_REVISIONS.get(PREVIOUS), LINKS_AND_REVISIONS.get(MODIFIED), BOOLEAN_VALUE);
  }

  /** Whether two values of a field take the same number of bytes, by the field's encoding rule. */
  private static boolean sameWidth(final int field, final long before, final long after, final long nodeKey) {
    if (field == VALUE) {
      return true; // one byte, always
    }
    if (field <= LEFT) {
      // A key is stored as its zigzag distance from the record's own key; the null key as zero.
      return leb128Width(keyCode(before, nodeKey)) == leb128Width(keyCode(after, nodeKey));
    }
    // Revisions are zigzag varints.
    return leb128Width(zigzag(before)) == leb128Width(zigzag(after));
  }

  private static long keyCode(final long key, final long nodeKey) {
    return key == NULL_KEY
        ? 0
        : zigzag(key - nodeKey) + 1;
  }

  private static long zigzag(final long value) {
    return (value << 1) ^ (value >> 63);
  }

  /** Seven value bits per byte. */
  private static int leb128Width(final long unsigned) {
    int width = 1;
    for (long rest = unsigned >>> 7; rest != 0; rest >>>= 7) {
      width++;
    }
    return width;
  }

  private static long[] initialValues(final long key) {
    final long[] values = new long[FIELDS];
    values[PARENT] = key - 5;
    values[RIGHT] = key + 1;
    values[LEFT] = key - 1;
    values[PREVIOUS] = 1;
    values[MODIFIED] = 2;
    values[VALUE] = key % 2;
    return values;
  }

  /** Writes a record of the kind into slot {@code key} and binds it to the page. */
  private StructNode write(final NodeKind kind, final long key, final long[] values) {
    final StructNode node = create(kind, key, values);
    final FlyweightNode flyweight = (FlyweightNode) node;
    flyweight.setWriteSingleton(true);
    final int slot = (int) key;
    page.serializeNewRecord(flyweight, key, slot);
    assertNull(page.getRecord(slot), "the record is written into the page heap");
    bind(flyweight, key);
    flyweight.setOwnerPage(page);
    return node;
  }

  private void bind(final FlyweightNode node, final long key) {
    final MemorySegment slotted = page.getSlottedPage();
    final int slot = (int) key;
    node.bind(slotted, PageLayout.heapAbsoluteOffset(PageLayout.getDirHeapOffset(slotted, slot)), key, slot);
  }

  private static StructNode create(final NodeKind kind, final long key, final long[] v) {
    return kind == NodeKind.BOOLEAN_VALUE
        ? new BooleanNode(key, v[PARENT], (int) v[PREVIOUS], (int) v[MODIFIED], v[RIGHT], v[LEFT], 0L, v[VALUE] != 0,
            HASH, (byte[]) null)
        : new NullNode(key, v[PARENT], (int) v[PREVIOUS], (int) v[MODIFIED], v[RIGHT], v[LEFT], 0L, HASH,
            (byte[]) null);
  }

  private static StructNode unbound(final NodeKind kind, final long key) {
    return kind == NodeKind.BOOLEAN_VALUE
        ? new BooleanNode(key, HASH)
        : new NullNode(key, HASH);
  }

  /** Every field of all three records, through the bound objects and through fresh ones. */
  private void assertAll(final NodeKind kind, final List<Field> fields, final long[][] expected,
      final StructNode[] records, final String step) {
    for (int i = 0; i < records.length; i++) {
      final long key = 10L + i;
      final StructNode fresh = unbound(kind, key);
      bind((FlyweightNode) fresh, key);
      for (final Field field : fields) {
        final String what = step + ": " + NAMES[field.index] + " of record " + key;
        assertEquals(expected[i][field.index], field.get.applyAsLong(records[i]), what);
        assertEquals(expected[i][field.index], field.get.applyAsLong(fresh), what + ", read from the page");
      }
    }
  }
}
