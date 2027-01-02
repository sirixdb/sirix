/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page;

import io.sirix.access.ResourceConfiguration;
import io.sirix.node.Bytes;
import io.sirix.node.BytesIn;
import io.sirix.node.NodeKind;
import io.sirix.node.interfaces.FlyweightNode;
import io.sirix.node.interfaces.NameNode;
import io.sirix.node.interfaces.Node;
import io.sirix.node.interfaces.NumericValueNode;
import io.sirix.node.interfaces.StructNode;
import io.sirix.node.interfaces.ValueNode;
import io.sirix.node.interfaces.immutable.ImmutableNameNode;
import io.sirix.node.json.ArrayNode;
import io.sirix.node.json.BooleanNode;
import io.sirix.node.json.ObjectNamedBooleanNode;
import io.sirix.node.xml.ElementNode;
import io.sirix.page.row.RowLanes;
import io.sirix.page.row.RowPage;
import io.sirix.page.row.RowRecord;
import io.sirix.page.row.RowRecordFixture;
import io.sirix.page.row.ShapeAppender;
import io.sirix.page.row.ShapeTable;
import io.sirix.spec.Verifies;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;

import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.nio.charset.StandardCharsets;
import org.jspecify.annotations.Nullable;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.BitSet;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.function.IntToLongFunction;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** FMT-272, rules 1 to 5 and 11, for arbitrary pages: a reader sees the records that were stored. */
@Verifies("FMT-272")
final class RowPageReaderPropertyTest {

  private static final long[] PAGE_KEYS = {0, 1, 7, 300_000, RowPageImage.MAX_PAGE_KEY};
  /** The kinds of the fields of an object. */
  private static final Set<Integer> NAMED = Set.of(48, 49, 50, 51, 52, 53);
  private static final Set<Integer> QUALIFIED = Set.of(1, 2, 7, 13);
  private static final Set<Integer> CONTAINERS = Set.of(1, 9, 24, 25, 31, 52, 53);

  @Property(tries = 1_500)
  void aReaderSeesTheRecordsThatWereStored(@ForAll final long seed) {
    requireRecordsAsStored(seed, false);
  }

  @Property(tries = 1_500)
  void aReaderSeesTheRecordsOfXmlThatWereStored(@ForAll final long seed) {
    requireRecordsAsStored(seed, true);
  }

  private static void requireRecordsAsStored(final long seed, final boolean xml) {
    final Random random = new Random(seed);
    final long pageKey = PAGE_KEYS[random.nextInt(PAGE_KEYS.length)];
    final List<RowRecordFixture> records = RowPageFixture.randomWithLabels(random, pageKey, xml);
    final KeyValueLeafPage slotted = RowPageFixture.page(pageKey, random.nextInt() >>> 1, records);
    try {
      RowPageFixture.addRecordsInOverflowPages(random, slotted, records);
      final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
      final byte[] image = RowPageRoundTrip.encode(slotted, shapes);
      final KeyValueLeafPage page = open(RowPageFixture.config(records), image, shapes.table());
      try {
        assertEquals(slotted.size(), page.size());
        requireRecords(page, records, random);
        assertNotNull(page.rows(), "reading made slots of the rows");
        requireSideSlots(slotted, page);
        requireSlots(slotted, page);
        assertNull(page.rows());
        requireSideSlots(slotted, page);
      } finally {
        page.close();
      }
    } finally {
      slotted.close();
    }
  }

  /**
   * A page that is opened for one scan answers as one that is opened for everybody: which slots it covers, and which records of a field
   * are left when newer fragments hide some. So it does also when another page was opened in between.
   */
  @Property(tries = 1_000)
  @Verifies("FMT-279")
  void aPageOpenedForAScanHasTheRecordsThatWereStored(@ForAll final long seed) {
    final Random random = new Random(seed);
    final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
    final List<List<RowRecordFixture>> records = new ArrayList<>();
    final List<KeyValueLeafPage> pages = new ArrayList<>();
    try {
      final List<byte[]> images = new ArrayList<>();
      for (int i = 0; i < 2; i++) {
        records.add(RowPageFixture.randomWithLabels(random, i));
        final KeyValueLeafPage slotted = RowPageFixture.page(i, 3, records.get(i));
        try {
          images.add(RowPageRoundTrip.encode(slotted, shapes));
        } finally {
          slotted.close();
        }
      }
      for (final byte[] image : images) {
        final KeyValueLeafPage page = read(image);
        pages.add(page);
        page.openRowsForScan(shapes.table());
      }
      for (int i = 0; i < 6; i++) {
        final int which = random.nextInt(2);
        requireScan(pages.get(which).rows(), records.get(which), random);
      }
    } finally {
      pages.forEach(KeyValueLeafPage::close);
    }
  }

  private static void requireScan(final RowPage page, final List<RowRecordFixture> records, final Random random) {
    // A scan of the oldest fragment does not ask which slots it covers.
    if (random.nextBoolean()) {
      final BitSet covered = new BitSet();
      records.forEach(fixture -> covered.set(fixture.slot()));
      final long[] says = new long[PageLayout.SLOT_COUNT >>> 6];
      page.addCoveredTo(says);
      assertEquals(covered, BitSet.valueOf(says));
    }

    final BitSet hidden = new BitSet();
    for (int i = random.nextInt(3) * random.nextInt(200); i > 0; i--) {
      hidden.set(random.nextInt(PageLayout.SLOT_COUNT));
    }
    final int name = records.get(random.nextInt(records.size())).name();
    final BitSet expected = new BitSet();
    for (final RowRecordFixture fixture : records) {
      if (fixture.name() == name && NAMED.contains(fixture.kind())
          && !hidden.get(fixture.slot())) {
        expected.set(fixture.slot());
      }
    }
    final RowLanes lanes = RowLanes.ofField(name, -1);
    final int groups = lanes.open(page, Arrays.copyOf(hidden.toLongArray(), PageLayout.SLOT_COUNT >>> 6));
    final BitSet found = new BitSet();
    for (int i = 0; i < lanes.otherCount(); i++) {
      found.set(lanes.others()[i]);
    }
    final int[] slots = new int[PageLayout.SLOT_COUNT];
    for (int group = 0; group < groups; group++) {
      lanes.slots(group, 0, slots);
      int live = 0;
      for (int row = 0; row < lanes.rows(group); row++) {
        if (slots[row] >= 0) {
          assertFalse(found.get(slots[row]), "slot " + slots[row] + " twice");
          found.set(slots[row]);
          live++;
        }
      }
      assertEquals(live, lanes.liveCount(group));
    }
    assertEquals(expected, found);
  }

  static KeyValueLeafPage open(final byte[] image, final ShapeTable table) {
    return open(RowPageFixture.CONFIG, image, table);
  }

  static KeyValueLeafPage open(final ResourceConfiguration config, final byte[] image, final ShapeTable table) {
    final KeyValueLeafPage page = read(config, image);
    page.openRows(table);
    return page;
  }

  static KeyValueLeafPage read(final byte[] image) {
    return read(RowPageFixture.CONFIG, image);
  }

  static KeyValueLeafPage read(final ResourceConfiguration config, final byte[] image) {
    final BytesIn<?> source = Bytes.wrapForRead(image);
    assertEquals(PageKind.ROW_PAGE, PageKind.getKind(source.readByte()));
    return (KeyValueLeafPage) PageKind.ROW_PAGE.deserializePage(config, source, SerializationType.DATA);
  }

  /** Ask for every slot in any order, with one reader. */
  private static void requireRecords(final KeyValueLeafPage page, final List<RowRecordFixture> records,
      final Random random) {
    final Map<Integer, RowRecordFixture> bySlot = new HashMap<>();
    records.forEach(fixture -> bySlot.put(fixture.slot(), fixture));
    final List<Integer> slots = new ArrayList<>();
    for (int slot = 0; slot < PageLayout.SLOT_COUNT; slot++) {
      slots.add(slot);
    }
    if (random.nextBoolean()) {
      Collections.shuffle(slots, random);
    }
    final RowPage rows = page.rows();
    final RowRecord reader = new RowRecord();
    assertEquals(records.size(), rows.coveredSlots());
    for (final int slot : slots) {
      final RowRecordFixture expected = bySlot.get(slot);
      assertEquals(expected != null, rows.covers(slot));
      if (expected == null) {
        assertEquals(RowRecord.NO_ROW, reader.moveTo(rows, slot));
      } else {
        requireRecord(rows, reader, expected, page.getPageKey() << 10);
      }
    }
  }

  static void requireRecord(final RowPage rows, final RowRecord reader, final RowRecordFixture expected,
      final long firstKey) {
    assertEquals(expected.kind(), rows.kind(expected.slot()));
    requireLabel(expected, rows.labelOfSlot(expected.slot()));
    final boolean overflow = RowPageFixture.isOverflow(expected);
    assertEquals(overflow, rows.hasOverflowValue(expected.slot()));
    assertEquals(overflow
        ? RowRecord.OVERFLOW
        : expected.kind(), reader.moveTo(rows, expected.slot()));
    if (overflow || expected.kind() == RowRecord.REMOVED) {
      return; // the reader stands where it stood
    }
    assertEquals(expected.kind(), reader.kind());
    requireLabel(expected, reader.label());
    assertEquals(firstKey + expected.slot(), reader.nodeKey());
    assertEquals(expected.previous(), reader.previousRevision());
    assertEquals(expected.last(), reader.lastModifiedRevision());
    if (!isDocumentRoot(expected)) {
      assertEquals(expected.links()[0], reader.parentKey());
      assertEquals(expected.links()[1], reader.rightSiblingKey());
      assertEquals(expected.links()[2], reader.leftSiblingKey());
    }
    if (isContainer(expected)) {
      assertEquals(expected.links()[3], reader.firstChildKey());
      assertEquals(expected.links()[4], reader.lastChildKey());
      assertEquals(expected.children(), reader.childCount());
      assertEquals(expected.descendants(), reader.descendantCount());
    }
    if (expected.kind() >= 48 || QUALIFIED.contains(expected.kind())) {
      assertEquals(expected.name(), reader.nameKey());
    }
    if (expected.kind() >= 48 || expected.kind() == 25 || QUALIFIED.contains(expected.kind())) {
      assertEquals(expected.path(), reader.pathNodeKey());
    }
    if (QUALIFIED.contains(expected.kind())) {
      assertEquals(expected.xml().prefix(), reader.prefixKey());
      assertEquals(expected.xml().uri(), reader.uriKey());
    }
    if (expected.kind() == 1) {
      requireKeys(expected.xml().namespaces(), reader.namespaceCount(), reader::namespaceKey);
      requireKeys(expected.xml().attributes(), reader.attributeCount(), reader::attributeKey);
    }
    if (isContainer(expected) || expected.kind() == 13) {
      assertEquals(expected.hash(), reader.hash());
    }
    if (expected.value() != null) {
      requireValue(rows, reader, expected);
    }
    requireCopy(FlyweightNodeFactory.createForRow(reader, null), expected, firstKey);
    final FlyweightNode free = FlyweightNodeFactory.createForRow(reader, null);
    free.unbind();
    assertFalse(free.isBound());
    requireCopy(free, expected, firstKey);
    requireCopy(FlyweightNodeFactory.createFromRow(reader, null), expected, firstKey);
  }

  private static boolean isDocumentRoot(final RowRecordFixture fixture) {
    return fixture.kind() == 31 || fixture.kind() == 9;
  }

  private static boolean isContainer(final RowRecordFixture fixture) {
    return CONTAINERS.contains(fixture.kind());
  }

  private static void requireKeys(final long[] expected, final int count, final IntToLongFunction key) {
    assertArrayEquals(expected, IntStream.range(0, count).mapToLong(key).toArray());
  }

  /** FMT-262: a record without a label has none or one without a byte. */
  static void requireLabel(final RowRecordFixture expected, final byte @Nullable [] label) {
    assertArrayEquals(expected.labelBytes(), label == null
        ? new byte[0]
        : label, "the label of slot " + expected.slot());
  }

  /** Rule 8: a copy says what the record is, by the page or by itself. */
  private static void requireCopy(final FlyweightNode copy, final RowRecordFixture expected, final long firstKey) {
    assertEquals(expected.kind(), ((NodeKind) copy.getKind()).getId());
    assertEquals(firstKey + expected.slot(), copy.getNodeKey());
    if (!isDocumentRoot(expected)) { // the document root as a node has neither
      assertEquals(expected.previous(), copy.getPreviousRevisionNumber());
      assertEquals(expected.last(), copy.getLastModifiedRevisionNumber());
      assertEquals(expected.links()[0], ((Node) copy).getParentKey());
    }
    if (copy instanceof StructNode node) {
      requireStructure(node, expected);
    }
    if (copy instanceof ImmutableNameNode named && QUALIFIED.contains(expected.kind())) {
      assertEquals(expected.xml().prefix(), named.getPrefixKey());
      assertEquals(expected.xml().uri(), named.getURIKey());
    }
    if (copy instanceof ElementNode element) {
      requireKeys(expected.xml().namespaces(), element.getNamespaceCount(), element::getNamespaceKey);
      requireKeys(expected.xml().attributes(), element.getAttributeCount(), element::getAttributeKey);
    }
    if (copy instanceof NameNode named) {
      assertEquals(expected.name(), named.getLocalNameKey());
      assertEquals(expected.path(), named.getPathNodeKey());
    }
    if (copy instanceof ArrayNode array) {
      assertEquals(expected.path(), array.getPathNodeKey());
    }
    final byte[] stored = expected.value();
    if (stored == null) {
      return;
    }
    switch (copy) {
      case BooleanNode value -> assertEquals(stored[0] != 0, value.getValue());
      case ObjectNamedBooleanNode value -> assertEquals(stored[0] != 0, value.getValue());
      case ValueNode text -> assertArrayEquals(RowRecordFixture.textOf(stored), text.getRawValue());
      case NumericValueNode number -> {
        if (stored[0] != 1 && stored[0] != 4 && stored[0] != 5) { // see requireNumber
          assertEquals(NodeKind.deserializeNumber(Bytes.wrapForRead(stored)), number.getValue());
        }
      }
      default -> throw new AssertionError("a value of " + copy.getKind());
    }
  }

  private static void requireStructure(final StructNode node, final RowRecordFixture expected) {
    if (!isDocumentRoot(expected)) {
      assertEquals(expected.links()[1], node.getRightSiblingKey());
      assertEquals(expected.links()[2], node.getLeftSiblingKey());
    }
    if (isContainer(expected)) {
      assertEquals(expected.links()[3], node.getFirstChildKey());
      assertEquals(expected.links()[4], node.getLastChildKey());
      assertEquals(expected.children(), node.getChildCount());
      assertEquals(expected.descendants(), node.getDescendantCount());
    }
  }

  private static void requireValue(final RowPage rows, final RowRecord reader, final RowRecordFixture expected) {
    final byte[] stored = expected.value();
    final long reference = reader.valueReference();
    switch (expected.kind()) {
      case 27, 48 -> {
        assertEquals(stored[0] != 0, reader.booleanValue());
        assertNull(reader.textAsString());
      }
      case 30, 50, 2, 3, 7, 8 -> {
        final byte[] text = RowRecordFixture.textOf(stored);
        assertArrayEquals(text, rows.text(reference));
        // The reader has a shorter way to the texts of some columns.
        assertArrayEquals(text, reader.text());
        assertEquals(new String(text, StandardCharsets.UTF_8), reader.textAsString());
        final byte[] target = new byte[text.length + 1];
        target[text.length] = 77;
        assertEquals(text.length, rows.copyText(reference, target));
        assertEquals(77, target[text.length]);
        if (text.length > 0) {
          assertEquals(-1 - text.length, rows.copyText(reference, new byte[text.length - 1]));
          final byte[] other = text.clone();
          other[text.length - 1]++;
          assertFalse(rows.isText(reference, other));
          assertFalse(reader.isText(other));
        }
        assertTrue(rows.isText(reference, text));
        assertTrue(reader.isText(text));
        assertFalse(rows.isText(reference, target));
        assertEquals(text.length, reader.copyText(target));
      }
      default -> {
        requireNumber(rows, reference, stored);
        assertNull(reader.textAsString());
      }
    }
  }

  private static void requireNumber(final RowPage rows, final long reference, final byte[] stored) {
    if (stored[0] == 1 || stored[0] == 4 || stored[0] == 5) {
      return; // random bytes behind these tags are no number; the slots compare them
    }
    final Number expected = NodeKind.deserializeNumber(Bytes.wrapForRead(stored));
    final Number number = rows.numberValue(reference);
    assertEquals(expected.getClass(), number.getClass());
    assertEquals(expected, number);
    final long[] primitive = {77, 77};
    final byte type = rows.readPrimitive(reference, primitive, 1);
    assertEquals(77, primitive[0]);
    if (stored[0] == 0) {
      assertEquals(0, type);
      assertEquals(77, primitive[1]);
    } else {
      assertTrue(type != 0);
      assertEquals(expected.longValue(), primitive[1]);
    }
  }

  /** Who needs slots gets the slots that were stored, byte for byte. */
  /** What a page has beside its records, as the page in the slotted form that it was made of says it. */
  static void requireSideSlots(final KeyValueLeafPage slotted, final KeyValueLeafPage page) {
    assertEquals(slotted.getSideSlotCount(), page.getSideSlotCount());
    final long[] expected = new long[PageLayout.BITMAP_WORDS];
    final long[] found = new long[PageLayout.BITMAP_WORDS];
    Arrays.fill(found, -1);
    slotted.copySideSlotBitmapTo(expected);
    page.copySideSlotBitmapTo(found);
    assertArrayEquals(expected, found);
    for (int slot = 0; slot < PageLayout.SLOT_COUNT; slot++) {
      assertEquals(slotted.hasSideSlot(slot), page.hasSideSlot(slot));
      assertEquals(slotted.getSideSlotNodeKindId(slot), page.getSideSlotNodeKindId(slot));
      assertArrayEquals(bytes(slotted.getSideSlotImage(slot)), bytes(page.getSideSlotImage(slot)));
      assertArrayEquals(slotted.getDeweyIdAsByteArray(slot), page.getDeweyIdAsByteArray(slot));
    }
  }

  private static byte @Nullable [] bytes(final @Nullable MemorySegment image) {
    return image == null
        ? null
        : image.toArray(ValueLayout.JAVA_BYTE);
  }

  static void requireSlots(final KeyValueLeafPage slotted, final KeyValueLeafPage page) {
    assertArrayEquals(slotted.populatedSlots(), page.populatedSlots());
    assertEquals(slotted.populatedSlotCount(), page.populatedSlotCount());
    assertEquals(slotted.size(), page.size());
    for (final int slot : slotted.populatedSlots()) {
      assertArrayEquals(slotted.getSlotAsByteArray(slot), page.getSlotAsByteArray(slot));
      assertEquals(slotted.getSlotNodeKindId(slot), page.getSlotNodeKindId(slot));
      assertArrayEquals(slotted.getDeweyIdAsByteArray(slot), page.getDeweyIdAsByteArray(slot));
    }
    assertEquals(slotted.getReferencesMap().keySet(), page.getReferencesMap().keySet());
  }
}
