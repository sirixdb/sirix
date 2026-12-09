/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */

package io.sirix.page;

import io.brackit.query.atomic.QNm;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.HashType;
import io.sirix.index.IndexType;
import io.sirix.node.NodeKind;
import io.sirix.node.interfaces.FlyweightNode;
import io.sirix.node.interfaces.StructNode;
import io.sirix.node.json.ArrayNode;
import io.sirix.node.json.JsonDocumentRootNode;
import io.sirix.node.json.ObjectNamedArrayNode;
import io.sirix.node.json.ObjectNamedObjectNode;
import io.sirix.node.json.ObjectNode;
import io.sirix.node.xml.ElementNode;
import io.sirix.node.xml.XmlDocumentRootNode;
import io.sirix.settings.Fixed;
import it.unimi.dsi.fastutil.longs.LongArrayList;
import net.openhft.hashing.LongHashFunction;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.util.ArrayList;
import java.util.List;
import java.util.function.ObjLongConsumer;
import java.util.function.ToLongFunction;

import static io.sirix.cache.MemorySegmentAllocator.SIXTYFOUR_KB;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * FMT-501 for a record that is updated in its page: changing one field of a container record
 * changes that field and no other, whatever the widths of the old and the new value, and leaves the
 * other records of the page alone. This holds on a resource that stores descendant counts and on
 * one that does not, where the record ends one field earlier.
 *
 * <p>
 * The count is the record's last field and has no length of its own: it ends where the record ends.
 * Every update that changes a field's width rewrites the record, so each of them has to carry the
 * count, or its absence, across.
 *
 * <p>
 * Each of the four JSON container kinds is written to a page between two records of the same kind,
 * and every field is set to a value of the same encoded width, to a wider one, to the null key
 * where the field is a key, and back. After each step every field of the record and of both
 * neighbours is read twice: through the object that made the change and through a second one bound
 * to the slot afterwards, which sees only what the page holds. The expected values are kept in a
 * plain array that the test updates itself.
 *
 * <p>
 * Two costs are part of the contract. A value of the same width is written in place, so the page
 * heap does not grow; a value of another width appends the record once.
 *
 * <p>
 * The other three kinds that store a count, the XML element and the two document roots, get the
 * same check for their count field: every width of it, in place while the width stays, with every
 * other field of the record read back unchanged after each step.
 */
final class ContainerRecordFieldUpdateTest {

  private static final long NULL_KEY = Fixed.NULL_NODE_KEY.getStandardProperty();
  private static final LongHashFunction HASH = LongHashFunction.xx3();

  /** Index of each field in the expected-values array. */
  private static final int PARENT = 0;
  private static final int RIGHT = 1;
  private static final int LEFT = 2;
  private static final int FIRST = 3;
  private static final int LAST = 4;
  private static final int CHILDREN = 5;
  private static final int DESCENDANTS = 6;
  private static final int PREVIOUS = 7;
  private static final int MODIFIED = 8;
  private static final int HASH_VALUE = 9;
  private static final int PATH = 10;
  private static final int NAME = 11;
  private static final int FIELDS = 12;

  private static final String[] NAMES =
      {"parentKey", "rightSiblingKey", "leftSiblingKey", "firstChildKey", "lastChildKey", "childCount",
          "descendantCount", "previousRevision", "lastModifiedRevision", "hash", "pathNodeKey", "nameKey"};

  private record Field(int index, ToLongFunction<StructNode> get, ObjLongConsumer<StructNode> set) {
  }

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

  @ParameterizedTest(name = "{0} counts={1} hashes={2}")
  @CsvSource({"ARRAY,true,ROLLING", "ARRAY,true,NONE", "ARRAY,false,NONE", "OBJECT,true,ROLLING", "OBJECT,true,NONE",
      "OBJECT,false,NONE", "OBJECT_NAMED_OBJECT,true,ROLLING", "OBJECT_NAMED_OBJECT,true,NONE",
      "OBJECT_NAMED_OBJECT,false,NONE", "OBJECT_NAMED_ARRAY,true,ROLLING", "OBJECT_NAMED_ARRAY,true,NONE",
      "OBJECT_NAMED_ARRAY,false,NONE"})
  @DisplayName("FMT-501: updating one field of a container record in its page changes that field only")
  @SuppressWarnings("MustBeClosedChecker") // test-scoped arena, closed in teardown
  void everyFieldUpdatesAlone(final String kind, final boolean counts, final HashType hashes) {
    arena = Arena.ofConfined();
    final ResourceConfiguration configuration =
        new ResourceConfiguration.Builder("fields").hashKind(hashes).descendantCounts(counts).build();
    page = new KeyValueLeafPage(0L, IndexType.DOCUMENT, configuration, 1, arena.allocate(SIXTYFOUR_KB), null);
    final List<Field> fields = fields(kind);

    // Three records of the kind in slots 10, 11 and 12; the middle one is updated.
    final long[][] expected = new long[3][];
    final StructNode[] records = new StructNode[3];
    for (int i = 0; i < 3; i++) {
      final long key = 10L + i;
      expected[i] = initialValues(key, counts);
      records[i] = write(kind, key, expected[i]);
    }
    final int target = 1;
    final StructNode record = records[target];
    assertAll(kind, fields, expected, records, "after writing");

    for (final Field field : fields) {
      final long initial = expected[target][field.index];
      final boolean absentCount = field.index == DESCENDANTS && !counts;
      final boolean key = field.index <= LAST;
      final long[] steps = key
          ? new long[] {initial + 1, initial + 100_000, NULL_KEY, initial}
          : field.index == HASH_VALUE
              ? new long[] {0x0123456789ABCDEFL, -1L, 0L, initial}
              : field.index == DESCENDANTS
                  ? new long[] {initial + 1, 127, 128, 16_383, 16_384, Long.MAX_VALUE, 0, initial}
                  : new long[] {initial + 1, initial + 100_000, 0, initial};
      long previous = initial;
      for (final long value : steps) {
        final int heapEndBefore = PageLayout.getHeapEnd(page.getSlottedPage());
        field.set.accept(record, value);
        final int heapEndAfter = PageLayout.getHeapEnd(page.getSlottedPage());
        final String step = NAMES[field.index] + " " + previous + " -> " + value;

        if (absentCount) {
          // No count field exists: nothing is stored and the page does not change.
          assertEquals(heapEndBefore, heapEndAfter, step + ": the page heap did not grow");
        } else {
          expected[target][field.index] = value;
          if (sameWidth(field.index, previous, value, 10L + target)) {
            assertEquals(heapEndBefore, heapEndAfter, step + ": a value of the same width is written in place");
          } else {
            assertTrue(heapEndAfter > heapEndBefore, step + ": a value of another width appends the record");
          }
          previous = value;
        }
        assertNull(page.getRecord(10 + target), step + ": the record stays inside the page heap");
        assertAll(kind, fields, expected, records, step);
      }
    }
  }

  @ParameterizedTest(name = "{0} counts={1}")
  @CsvSource({"ARRAY,true", "ARRAY,false", "OBJECT,true", "OBJECT,false", "OBJECT_NAMED_OBJECT,true",
      "OBJECT_NAMED_OBJECT,false", "OBJECT_NAMED_ARRAY,true", "OBJECT_NAMED_ARRAY,false"})
  @DisplayName("FMT-501: a snapshot of a container record in its page holds every field and survives later updates")
  @SuppressWarnings("MustBeClosedChecker") // test-scoped arena, closed in teardown
  void aSnapshotHoldsEveryField(final String kind, final boolean counts) {
    arena = Arena.ofConfined();
    final ResourceConfiguration configuration =
        new ResourceConfiguration.Builder("snapshot").hashKind(HashType.NONE).descendantCounts(counts).build();
    page = new KeyValueLeafPage(0L, IndexType.DOCUMENT, configuration, 1, arena.allocate(SIXTYFOUR_KB), null);
    final List<Field> fields = fields(kind);
    final long key = 10L;
    final long[] expected = initialValues(key, counts);
    final StructNode record = write(kind, key, expected);

    final StructNode snapshot = (StructNode) ((FlyweightNode) record).toSnapshot();
    assertEquals(record.getClass(), snapshot.getClass());
    assertEquals(key, snapshot.getNodeKey(), "nodeKey");
    for (final Field field : fields) {
      assertEquals(expected[field.index], field.get.applyAsLong(snapshot), "snapshot " + NAMES[field.index]);
    }

    // The snapshot is a record of its own: later updates of the page do not reach it.
    for (final Field field : fields) {
      field.set.accept(record, field.index == HASH_VALUE
          ? 77L
          : expected[field.index] + 100_000);
    }
    for (final Field field : fields) {
      assertEquals(expected[field.index], field.get.applyAsLong(snapshot), "snapshot " + NAMES[field.index]);
    }

    // Records are the same node when key and parent agree, whatever else they hold.
    final long[] other = initialValues(key, counts);
    other[CHILDREN] += 5;
    final StructNode sameNode = create(kind, key, other);
    assertEquals(snapshot, sameNode);
    assertEquals(snapshot.hashCode(), sameNode.hashCode());
    assertNotEquals(snapshot, create(kind, key + 1, expected), "another key");
    final long[] moved = initialValues(key, counts);
    moved[PARENT] += 1;
    assertNotEquals(snapshot, create(kind, key, moved), "another parent");
    // A record of the kind that hashes the same fields is another node all the same: it agrees on
    // every field the two kinds compare, so only the type guard in equals tells the two apart.
    final StructNode anotherKind = create(sameHashKind(kind), key, expected);
    assertEquals(snapshot.hashCode(), anotherKind.hashCode(), "the two kinds hash the same fields");
    assertNotEquals(snapshot, anotherKind, "a record of another kind");

    final String text = snapshot.toString();
    assertTrue(text.contains("nodeKey=" + key), text);
    assertTrue(text.contains("descendantCount=" + expected[DESCENDANTS]), text);
  }

  @ParameterizedTest(name = "{0} counts={1}")
  @CsvSource({"ELEMENT,true", "ELEMENT,false", "JSON_DOCUMENT,true", "JSON_DOCUMENT,false", "XML_DOCUMENT,true",
      "XML_DOCUMENT,false"})
  @DisplayName("FMT-501: the count of an element or a document root is written in place while its width stays")
  @SuppressWarnings("MustBeClosedChecker") // test-scoped arena, closed in teardown
  void theCountOfAnElementOrADocumentRootUpdatesAlone(final NodeKind kind, final boolean counts) {
    arena = Arena.ofConfined();
    final ResourceConfiguration configuration =
        new ResourceConfiguration.Builder("count").hashKind(HashType.NONE).descendantCounts(counts).build();
    page = new KeyValueLeafPage(0L, IndexType.DOCUMENT, configuration, 1, arena.allocate(SIXTYFOUR_KB), null);
    // A document root is record 0; the element sits beside two leaves that must stay as they are.
    final long key = kind == NodeKind.ELEMENT
        ? 10L
        : 0L;
    final long initial = counts
        ? 9
        : 0;
    final StructNode record = switch (kind) {
      case ELEMENT ->
        new ElementNode(key, 5L, 1, 2, 11L, 9L, 30L, 35L, 3L, initial, 0x1111111111111111L, 4L, 11, 17, 13, HASH,
            (byte[]) null, new LongArrayList(new long[] {40L}), new LongArrayList(new long[] {41L}), new QNm("e"));
      case JSON_DOCUMENT -> new JsonDocumentRootNode(key, 1L, 1L, 1L, initial, HASH);
      default -> new XmlDocumentRootNode(key, 1L, 1L, 1L, initial, HASH);
    };
    final FlyweightNode flyweight = (FlyweightNode) record;
    flyweight.setWriteSingleton(true);
    page.serializeNewRecord(flyweight, key, (int) key);
    assertNull(page.getRecord((int) key), "the record is written into the page heap");
    bind(flyweight, key);
    flyweight.setOwnerPage(page);
    final long[] others = image(kind, key);

    long previous = initial;
    for (final long value : new long[] {initial + 1, 127, 128, 16_383, 16_384, Long.MAX_VALUE, 0, initial}) {
      final int heapEndBefore = PageLayout.getHeapEnd(page.getSlottedPage());
      record.setDescendantCount(value);
      final int heapEndAfter = PageLayout.getHeapEnd(page.getSlottedPage());
      final String step = kind + " descendantCount " + previous + " -> " + value;

      final StructNode fresh = fresh(kind, key);
      bind((FlyweightNode) fresh, key);
      if (!counts) {
        // No count field exists: nothing is stored and the page does not change.
        assertEquals(heapEndBefore, heapEndAfter, step + ": the page heap did not grow");
        assertEquals(0L, record.getDescendantCount(), step);
        assertEquals(0L, fresh.getDescendantCount(), step + ", read from the page");
      } else {
        if (leb128Width(previous) == leb128Width(value)) {
          assertEquals(heapEndBefore, heapEndAfter, step + ": a value of the same width is written in place");
        } else {
          assertTrue(heapEndAfter > heapEndBefore, step + ": a value of another width appends the record");
        }
        assertEquals(value, record.getDescendantCount(), step);
        assertEquals(value, fresh.getDescendantCount(), step + ", read from the page");
        previous = value;
      }
      assertNull(page.getRecord((int) key), step + ": the record stays inside the page heap");
      assertArrayEquals(others, image(kind, key), step + ": every other field is unchanged");
    }
  }

  /** Every field but the count, read from the page through a record object bound for the purpose. */
  private long[] image(final NodeKind kind, final long key) {
    final StructNode fresh = fresh(kind, key);
    bind((FlyweightNode) fresh, key);
    return kind == NodeKind.ELEMENT
        ? new long[] {fresh.getParentKey(), fresh.getRightSiblingKey(), fresh.getLeftSiblingKey(),
            fresh.getFirstChildKey(), fresh.getLastChildKey(), fresh.getChildCount(), fresh.getHash(),
            fresh.getPreviousRevisionNumber(), fresh.getLastModifiedRevisionNumber(),
            ((ElementNode) fresh).getPathNodeKey(), ((ElementNode) fresh).getPrefixKey(),
            ((ElementNode) fresh).getLocalNameKey(), ((ElementNode) fresh).getURIKey(),
            ((ElementNode) fresh).getAttributeCount(), ((ElementNode) fresh).getNamespaceCount()}
        : new long[] {fresh.getFirstChildKey(), fresh.getLastChildKey(), fresh.getChildCount(), fresh.getHash()};
  }

  private static StructNode fresh(final NodeKind kind, final long key) {
    return switch (kind) {
      case ELEMENT -> new ElementNode(key, HASH);
      case JSON_DOCUMENT -> new JsonDocumentRootNode(key, HASH);
      default -> new XmlDocumentRootNode(key, HASH);
    };
  }

  /** Whether two values of a field take the same number of bytes, by the field's encoding rule. */
  private static boolean sameWidth(final int field, final long before, final long after, final long nodeKey) {
    if (field == HASH_VALUE) {
      return true; // eight bytes, always
    }
    if (field == DESCENDANTS) {
      return leb128Width(before) == leb128Width(after);
    }
    if (field <= LAST || field == PATH) {
      // A key is stored as its zigzag distance from the record's own key; the null key as zero.
      return leb128Width(keyCode(before, nodeKey)) == leb128Width(keyCode(after, nodeKey));
    }
    // Revisions, the child count and the name key are zigzag varints.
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

  private static long[] initialValues(final long key, final boolean counts) {
    final long[] values = new long[FIELDS];
    values[PARENT] = key - 5;
    values[RIGHT] = key + 1;
    values[LEFT] = key - 1;
    values[FIRST] = key + 20;
    values[LAST] = key + 25;
    values[CHILDREN] = 3;
    values[DESCENDANTS] = counts
        ? 9
        : 0;
    values[PREVIOUS] = 1;
    values[MODIFIED] = 2;
    values[HASH_VALUE] = 0x1111111111111111L * (key % 7 + 1);
    values[PATH] = 4;
    values[NAME] = 17;
    return values;
  }

  /** Writes a record of the kind into slot {@code key} and binds it to the page. */
  private StructNode write(final String kind, final long key, final long[] values) {
    final long[] stored = values.clone();
    final StructNode node = create(kind, key, stored);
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

  private static StructNode create(final String kind, final long key, final long[] v) {
    return switch (kind) {
      case "ARRAY" -> new ArrayNode(key, v[PARENT], v[PATH], (int) v[PREVIOUS], (int) v[MODIFIED], v[RIGHT], v[LEFT],
          v[FIRST], v[LAST], v[CHILDREN], v[DESCENDANTS], v[HASH_VALUE], HASH, (byte[]) null);
      case "OBJECT" -> new ObjectNode(key, v[PARENT], (int) v[PREVIOUS], (int) v[MODIFIED], v[RIGHT], v[LEFT], v[FIRST],
          v[LAST], v[CHILDREN], v[DESCENDANTS], v[HASH_VALUE], HASH, (byte[]) null);
      case "OBJECT_NAMED_OBJECT" ->
        new ObjectNamedObjectNode(key, v[PARENT], v[RIGHT], v[LEFT], v[FIRST], v[LAST], (int) v[NAME], v[PATH],
            (int) v[PREVIOUS], (int) v[MODIFIED], v[HASH_VALUE], v[CHILDREN], v[DESCENDANTS], HASH, (byte[]) null);
      case "OBJECT_NAMED_ARRAY" ->
        new ObjectNamedArrayNode(key, v[PARENT], v[RIGHT], v[LEFT], v[FIRST], v[LAST], (int) v[NAME], v[PATH],
            (int) v[PREVIOUS], (int) v[MODIFIED], v[HASH_VALUE], v[CHILDREN], v[DESCENDANTS], HASH, (byte[]) null);
      default -> throw new IllegalArgumentException(kind);
    };
  }

  private static StructNode unbound(final String kind, final long key) {
    return switch (kind) {
      case "ARRAY" -> new ArrayNode(key, HASH);
      case "OBJECT" -> new ObjectNode(key, HASH);
      case "OBJECT_NAMED_OBJECT" -> new ObjectNamedObjectNode(key, HASH);
      case "OBJECT_NAMED_ARRAY" -> new ObjectNamedArrayNode(key, HASH);
      default -> throw new IllegalArgumentException(kind);
    };
  }

  /**
   * The other kind whose records hash the same fields as this one's and compare the same fields. A
   * record of it at the same key, parent and name agrees with this kind's on everything
   * {@code equals} reads beyond the type guard, so it is the nearest miss another kind can offer.
   */
  private static String sameHashKind(final String kind) {
    return switch (kind) {
      case "ARRAY" -> "OBJECT";
      case "OBJECT" -> "ARRAY";
      case "OBJECT_NAMED_OBJECT" -> "OBJECT_NAMED_ARRAY";
      case "OBJECT_NAMED_ARRAY" -> "OBJECT_NAMED_OBJECT";
      default -> throw new IllegalArgumentException(kind);
    };
  }

  private static List<Field> fields(final String kind) {
    final List<Field> fields = new ArrayList<>(FIELDS);
    fields.add(new Field(PARENT, StructNode::getParentKey, StructNode::setParentKey));
    fields.add(new Field(RIGHT, StructNode::getRightSiblingKey, StructNode::setRightSiblingKey));
    fields.add(new Field(LEFT, StructNode::getLeftSiblingKey, StructNode::setLeftSiblingKey));
    fields.add(new Field(FIRST, StructNode::getFirstChildKey, StructNode::setFirstChildKey));
    fields.add(new Field(LAST, StructNode::getLastChildKey, StructNode::setLastChildKey));
    fields.add(new Field(CHILDREN, StructNode::getChildCount, StructNode::setChildCount));
    fields.add(new Field(DESCENDANTS, StructNode::getDescendantCount, StructNode::setDescendantCount));
    fields.add(new Field(PREVIOUS, StructNode::getPreviousRevisionNumber,
        (node, value) -> node.setPreviousRevision((int) value)));
    fields.add(new Field(MODIFIED, StructNode::getLastModifiedRevisionNumber,
        (node, value) -> node.setLastModifiedRevision((int) value)));
    fields.add(new Field(HASH_VALUE, StructNode::getHash, StructNode::setHash));
    switch (kind) {
      case "ARRAY" -> fields.add(new Field(PATH, node -> ((ArrayNode) node).getPathNodeKey(),
          (node, value) -> ((ArrayNode) node).setPathNodeKey(value)));
      case "OBJECT_NAMED_OBJECT" -> {
        fields.add(new Field(PATH, node -> ((ObjectNamedObjectNode) node).getPathNodeKey(),
            (node, value) -> ((ObjectNamedObjectNode) node).setPathNodeKey(value)));
        fields.add(new Field(NAME, node -> ((ObjectNamedObjectNode) node).getNameKey(),
            (node, value) -> ((ObjectNamedObjectNode) node).setNameKey((int) value)));
      }
      case "OBJECT_NAMED_ARRAY" -> {
        fields.add(new Field(PATH, node -> ((ObjectNamedArrayNode) node).getPathNodeKey(),
            (node, value) -> ((ObjectNamedArrayNode) node).setPathNodeKey(value)));
        fields.add(new Field(NAME, node -> ((ObjectNamedArrayNode) node).getNameKey(),
            (node, value) -> ((ObjectNamedArrayNode) node).setNameKey((int) value)));
      }
      default -> {
        // OBJECT has neither a path node key nor a name.
      }
    }
    return fields;
  }

  /** Every field of all three records, through the bound objects and through fresh ones. */
  private void assertAll(final String kind, final List<Field> fields, final long[][] expected,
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
