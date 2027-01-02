/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page;

import io.sirix.cache.Allocators;
import io.sirix.cache.MemorySegmentAllocator;
import io.sirix.node.NodeKind;
import io.sirix.page.pax.NumberRegion;
import io.sirix.page.pax.StringRegion;
import io.sirix.page.row.RowRecordFixture;
import io.sirix.page.row.ShapeAppender;
import io.sirix.page.row.ShapeEntry;
import io.sirix.page.row.ShapeTable;
import io.sirix.settings.Constants;
import io.sirix.spec.Verifies;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.function.Supplier;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * FMT-272, rules 10 to 12, and FMT-279, rule 1: whoever reads slots of a page of rows gets those of the slotted
 * form, whichever method of the page is the first that is asked, and a scan gets them without that form.
 */
@Verifies("FMT-272")
@Verifies("FMT-279")
final class RowLeafConformanceTest {

  private static final int REVISION = 5;
  private static final int NONE = -1;

  /** The first node key of the page that is written by hand. */
  private static final long KEY = 6L << Constants.NDP_NODE_COUNT_EXPONENT;

  /** So many of the questions with buffers are those of a scan. */
  private static final int SCAN_QUESTIONS = 6;

  /** They change the page, its place in a cache or what a writer keeps with it. */
  private static final Set<String> CHANGES = Set.of("acquireGuard", "addReferences", "clearHot", "clearRecordsForGC",
      "clearSideSlots", "close", "commit", "compactForFinalEncoding", "completeDirectWrite", "compressStringValues",
      "copyDecompressedStringSlotFrom", "copyNodeHistoryRuns", "copySideSlotFrom", "copyRows", "copySlotFromPage",
      "copySlottedPageFrom", "ensureAllChunks", "ensureChunkFor", "ensureColumnRegions", "ensureNumberRegion",
      "ensureRegionsFor", "ensureSlottedPage", "getOrCreateReference", "incrementVersion", "markAccessed",
      "markAdoptedImmutableForFlush", "markOrphaned", "markSlotForPreservation", "materializePendingRecords",
      "newInstance", "noteFlushDeferral", "openRows", "prepareHeapForDirectWrite", "prepareHeapForDirectWriteOrOverflow",
      "prepareSideSlot", "propagateFsstSymbolTableToNodes", "publishSideSlot", "releaseGuard", "removeSideSlot", "reset",
      "resetFlushDeferralsIfCarriersResolved", "resizeRecord", "resizeRecordField", "serializeNewRecord",
      "setBytes", "setCompletePageRef", "setCompressedSegment", "setDeweyId", "setDocumentPageForms", "setFsstSymbolTable",
      "setFsstSymbolTableId", "setGlobalStringDictionaries", "setHasGlobalStringTags", "setHashCode", "setLastCacheKey", "setNewRecord",
      "setOlderFragmentChecksums", "setOrCreateReference", "setPageReference", "setRecord", "setRegionTable", "setResolvedGlobalStrings", "setSlot",
      "setSlotDirect", "setSlotWithNodeKind", "setSlottedPage", "tryAcquireGuard");

  /** They say which form the page has, where its memory is, how it was made and filled, or who holds it. */
  private static final Set<String> ABOUT_THE_FORM = Set.of("equals", "getActualMemorySize", "getClass", "getCloseSite",
      "getCreationStackTrace", "getGuardCount", "getLastSlotIndex", "hashCode", "holdsFrameOfClass", "holdsRows", "holdsRowsAlone", "isHot", "isReadable",
      "needsShapes", "nonFrameRetainedBytes", "notify", "notifyAll", "overflowReferenceState", "readStamp",
      "readStampBinding", "rows", "slottedPageIfPresent", "slottedRest", "validateStamp", "wait");

  /** They ask for a region, of which a page of rows has none. */
  private static final Set<String> REGIONS = Set.of("getBooleanRegionPayload", "getNumberRegionHeader",
      "getNumberRegionPayload", "getRegionTable", "getStringRegionHeader", "getStringRegionPayload");

  /** Tested below, or in {@link RowCopyConformanceTest}, for they need more than a slot. */
  private static final Set<String> WITH_ARGUMENTS = Set.of("addRowSlotsTo", "bulkDecodeObjectKeyColumns",
      "bulkDecodeObjectKeyParentAndChildKeys", "collectFsstStringSamples", "copySideSlotBitmapTo", "decodeRawIfCompressed",
      "deepCopy", "forEachPopulatedSlot", "getFusedObjectNamedNumberValueDecimalFromSlot",
      "getObjectKeySlotsForNameKey", "readNodeHistory", "readValueKinds", "refuseUnresolvedGlobalTags",
      "regionPayload");

  /** Overloads that get an address in the slotted form. Only who has asked for that form knows one. */
  private static final Set<String> WITH_AN_ADDRESS = Set.of(
      "public boolean io.sirix.page.KeyValueLeafPage.isFusedOverflowDescriptor(int,long,boolean)");

  /** They read a record in the slotted page itself, for who knows that there is one. Tested below. */
  private static final Set<String> IN_THE_SLOTTED_PAGE =
      Set.of("getInlineRecords", "getSlotNameKey", "getSlotSiblingKey");

  /** FMT-279, rule 1: a scan asks these of a page of rows, and the page does not make its slots for it. */
  private static final Set<String> FOR_SCANS = Set.of("bulkDecodeObjectKeyColumns",
      "bulkDecodeObjectKeyParentAndChildKeys", "forEachPopulatedSlot", "getCachedPopulatedCount",
      "getDistinctObjectKeyNameKeys", "getFusedObjectNamedBooleanValueFromSlot", "getFusedObjectNamedNameKeyFromSlot",
      "getFusedObjectNamedNumberValueDecimalFromSlot", "getFusedObjectNamedNumberValueDoubleFromSlot",
      "getFusedObjectNamedNumberValueLongFromSlot", "getFusedObjectNamedStructuralChildCountFromSlot",
      "getFusedObjectNamedStructuralFirstChildKeyFromSlot", "getFusedObjectNamedStructuralLastChildKeyFromSlot",
      "getFusedStructuralNameKeyFromSlot", "getInlineSlotNodeKindId", "getObjectKeyFirstChildKeyFromSlot",
      "getObjectKeyNameKeyFromSlot", "getObjectKeyParentKeyFromSlot", "getObjectKeyPathNodeKeyFromSlot",
      "getObjectKeySlotsForNameKey", "getSlotBitmap", "getSlotNodeKindId", "getSlotParentKey", "hasSlot",
      "isFullyPopulated", "isFusedObjectNamedNumberDecimalSlot", "isFusedObjectNamedNumberOverflowDescriptor",
      "isFusedObjectNamedStringOverflowDescriptor", "isFusedObjectNamedStringValueCompressed",
      "isFusedOverflowDescriptor", "isSlotSet", "logicalSlotBitmapWord", "populatedSlotCount", "populatedSlots",
      "readFusedObjectNamedStringBytes", "readFusedObjectNamedStringStoredBytes", "readStringValueBytes", "size");

  /** Methods that read a field which only these kinds have. For another one they say nothing. */
  private static final Map<String, Set<Integer>> KINDS = kinds();

  private static Map<String, Set<Integer>> kinds() {
    final Set<Integer> booleans = Set.of(NodeKind.OBJECT_NAMED_BOOLEAN.getId() & 0xFF);
    final Set<Integer> numbers = Set.of(NodeKind.OBJECT_NAMED_NUMBER.getId() & 0xFF);
    final Set<Integer> containers =
        Set.of(NodeKind.OBJECT_NAMED_OBJECT.getId() & 0xFF, NodeKind.OBJECT_NAMED_ARRAY.getId() & 0xFF);
    final Set<Integer> named = new TreeSet<>(containers);
    named.addAll(booleans);
    named.addAll(numbers);
    named.add(NodeKind.OBJECT_NAMED_STRING.getId() & 0xFF);
    named.add(NodeKind.OBJECT_NAMED_NULL.getId() & 0xFF);
    final Map<String, Set<Integer>> kinds = new HashMap<>();
    kinds.put("getFusedObjectNamedBooleanValueFromSlot", booleans);
    kinds.put("getFusedObjectNamedNumberValueLongFromSlot", numbers);
    kinds.put("getFusedObjectNamedNumberValueDoubleFromSlot", numbers);
    kinds.put("isFusedObjectNamedNumberDecimalSlot", numbers);
    kinds.put("getFusedObjectNamedStructuralChildCountFromSlot", containers);
    kinds.put("getFusedObjectNamedStructuralFirstChildKeyFromSlot", containers);
    kinds.put("getFusedObjectNamedStructuralLastChildKeyFromSlot", containers);
    kinds.put("getFusedStructuralNameKeyFromSlot", containers);
    // Its place in a named object or array is another one, which getFusedStructuralNameKeyFromSlot knows.
    final Set<Integer> fields = new TreeSet<>(named);
    fields.removeAll(containers);
    kinds.put("getFusedObjectNamedNameKeyFromSlot", fields);
    kinds.put("getObjectKeyNameKeyFromSlot", named);
    kinds.put("getObjectKeyFirstChildKeyFromSlot", named);
    kinds.put("getObjectKeyParentKeyFromSlot", named);
    kinds.put("getObjectKeyPathNodeKeyFromSlot", named);
    final Set<Integer> texts = Set.of(NodeKind.OBJECT_NAMED_STRING.getId() & 0xFF);
    kinds.put("isFusedObjectNamedStringValueCompressed", texts);
    kinds.put("readFusedObjectNamedStringBytes", texts);
    kinds.put("readFusedObjectNamedStringStoredBytes", texts);
    return kinds;
  }

  private static Stream<Method> methods() {
    return Stream.of(KeyValueLeafPage.class.getMethods())
                 .filter(method -> !Modifier.isStatic(method.getModifiers()) && !method.isBridge()
                     && !CHANGES.contains(method.getName()) && !ABOUT_THE_FORM.contains(method.getName())
                      && !REGIONS.contains(method.getName()) && !WITH_ARGUMENTS.contains(method.getName())
                      && !IN_THE_SLOTTED_PAGE.contains(method.getName())
                      && !WITH_AN_ADDRESS.contains(method.toString()))
                 .sorted(Comparator.comparing(Method::getName));
  }

  private interface Pages {
    /** @param rows opens the page of rows with the same records again; the caller closes it */
    void compare(KeyValueLeafPage slotted, Supplier<KeyValueLeafPage> rows, Random random);
  }

  /** The memory of a page, in which only a part is written. */
  private static final int FRAME = 64 * 1_024;

  /**
   * Leave a value in the memory that the next pages get, as other pages of a process do. A method that reads what no record
   * of the page has then answers something else, and not the same by chance. Tags and flags are small numbers.
   */
  private static void useMemory(final int value) {
    final MemorySegmentAllocator allocator = Allocators.getInstance();
    final MemorySegment first = allocator.allocate(FRAME);
    final MemorySegment second = allocator.allocate(FRAME);
    first.fill((byte) (value & 0xF));
    second.fill((byte) (value & 0xF));
    allocator.release(first);
    allocator.release(second);
  }

  private static void forPages(final Pages comparison) {
    for (int seed = 1; seed <= 6; seed++) {
      final Random random = new Random(seed);
      useMemory(0);
      forPage(List.of(RowPageFixture.random(random, (long) seed - 1)), NONE, (long) seed - 1, comparison, random);
    }
    forPage(List.of(objects(400, 1, 90), longRow(), withOverflowValues()), NONE, 6, comparison, new Random(7));
    forPage(List.of(objects(400, 1, 90), longRow(), withOverflowValues()), 1, 6, comparison, new Random(7));
    for (int seed = 8; seed <= 12; seed++) {
      final Random ofFragments = new Random(seed);
      final List<List<RowRecordFixture>> fragments = new ArrayList<>();
      for (int i = 0; i < 3; i++) {
        fragments.add(RowPageFixture.random(ofFragments, (long) seed - 1));
      }
      forPage(fragments, seed - 9, (long) seed - 1, comparison, ofFragments);
    }
    for (int seed = 13; seed <= 18; seed++) {
      final Random ofColumns = new Random(seed);
      forPage(List.of(PackedColumnFixture.random(ofColumns)), NONE, (long) seed - 1, comparison, ofColumns);
    }
  }

  /**
   * The page that has these fragments, the newest first, once in the slotted form and once in rows.
   *
   * @param slottedOne the fragment that stays in the slotted form beside the rows, if there is one
   */
  private static void forPage(final List<List<RowRecordFixture>> fragments, final int slottedOne, final long pageKey,
      final Pages comparison, final Random random) {
    final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
    final List<Supplier<KeyValueLeafPage>> pages = new ArrayList<>();
    final Map<Integer, RowRecordFixture> newest = new TreeMap<>();
    for (final List<RowRecordFixture> records : fragments) {
      if (pages.size() == slottedOne) {
        pages.add(() -> RowPageFixture.page(pageKey, REVISION, records));
      } else {
        final KeyValueLeafPage fragment = RowPageFixture.page(pageKey, REVISION, records);
        final byte[] image = RowPageRoundTrip.encode(RowPageFixture.CONFIG, fragment, shapes);
        fragment.close();
        pages.add(() -> RowPageReaderPropertyTest.open(image, shapes.table()));
      }
      records.forEach(fixture -> newest.putIfAbsent(fixture.slot(), fixture));
    }
    final KeyValueLeafPage slotted = RowPageFixture.page(pageKey, REVISION, List.copyOf(newest.values()));
    try {
      comparison.compare(slotted, () -> open(pages, shapes.table()), random);
    } finally {
      slotted.close();
    }
  }

  private static KeyValueLeafPage open(final List<Supplier<KeyValueLeafPage>> fragments, final ShapeTable shapes) {
    if (fragments.size() == 1) {
      return fragments.getFirst().get();
    }
    final List<KeyValueLeafPage> pages = fragments.stream().map(Supplier::get).toList();
    final KeyValueLeafPage merged = RowLeaf.merge(pages, REVISION, shapes);
    pages.forEach(KeyValueLeafPage::close);
    return merged;
  }

  /** Objects with two fields, whose names are {@code name} and the next one. */
  private static List<RowRecordFixture> objects(final int from, final int count, final int name) {
    final List<RowRecordFixture> records = new ArrayList<>();
    for (int slot = from; slot < from + 3 * count; slot += 3) {
      final long object = KEY + slot;
      records.add(new RowRecordFixture(slot, 24, new long[] {90_000, -1, -1, object + 1, object + 2}, 2, 2, -1, -1, -1,
          1, null));
      records.add(new RowRecordFixture(slot + 1, 49, new long[] {object, object + 2, -1, -1, -1}, 0, 0, name, 2, -1, 1,
          RowRecordFixture.number(2, slot)));
      records.add(new RowRecordFixture(slot + 2, 49, new long[] {object, -1, object + 1, -1, -1}, 0, 0, name + 1, 3, -1,
          1, RowRecordFixture.number(2, 7L * slot)));
    }
    return records;
  }

  /** Twenty objects with a list that has more children than a shape can say. */
  private static List<RowRecordFixture> longLists(final int from) {
    final List<RowRecordFixture> records = new ArrayList<>();
    for (int slot = from; slot < from + 40; slot += 2) {
      records.add(new RowRecordFixture(slot, 24, new long[] {90_000, -1, -1, KEY + slot + 1, KEY + slot + 1}, 1, 9_001,
          -1, -1, -1, 1, null));
      records.add(new RowRecordFixture(slot + 1, 53, new long[] {KEY + slot, -1, -1, 70_000, 80_000}, 5_000L + slot,
          9_000, 7, 8, -1, 1, null));
    }
    return records;
  }

  /**
   * Lists, an object whose 150 fields cover more than a word of a bitmap, and objects of which a newer
   * fragment replaces the first one but for its last field.
   */
  private static List<RowRecordFixture> longRow() {
    final List<RowRecordFixture> records = longLists(0);
    final int object = 40;
    final int last = object + 150;
    records.add(new RowRecordFixture(object, 24, new long[] {90_000, -1, -1, KEY + object + 1, KEY + last}, 150, 150,
        -1, -1, -1, 1, null));
    for (int slot = object + 1; slot <= last; slot++) {
      final long next = slot == last
          ? -1
          : KEY + slot + 1;
      final long previous = slot == object + 1
          ? -1
          : KEY + slot - 1;
      records.add(new RowRecordFixture(slot, 49, new long[] {KEY + object, next, previous, -1, -1}, 0, 0, slot % 40,
          slot, -1, 1, RowRecordFixture.number(2, slot)));
    }
    records.addAll(objects(401, 5, 95));
    return records;
  }

  /** Lists, and objects with a text and a number that are in overflow pages. */
  private static List<RowRecordFixture> withOverflowValues() {
    final List<RowRecordFixture> records = longLists(200);
    for (int slot = 240; slot < 360; slot += 3) {
      final long object = KEY + slot;
      records.add(new RowRecordFixture(slot, 24, new long[] {90_000, -1, -1, object + 1, object + 2}, 2, 2, -1, -1, -1,
          1, null));
      records.add(new RowRecordFixture(slot + 1, 50, new long[] {object, object + 2, -1, -1, -1}, 0, 0, 1, 2, -1, 1,
          new byte[] {2, 0}));
      records.add(new RowRecordFixture(slot + 2, 49, new long[] {object, -1, object + 1, -1, -1}, 0, 0, 2, 3, -1, 1,
          new byte[] {0x7F}));
    }
    return records;
  }

  /** Values only: two pages have different objects and different memory. */
  private static Object value(final Object answer) {
    return switch (answer) {
      case null -> "null";
      case byte[] bytes -> Arrays.toString(bytes);
      case int[] ints -> Arrays.toString(ints);
      case long[] longs -> Arrays.toString(longs);
      case Object[] objects -> Arrays.deepToString(objects);
      case MemorySegment segment -> Arrays.toString(segment.toArray(ValueLayout.JAVA_BYTE));
      case PageReference reference -> "reference " + reference.getKey() + ' ' + Arrays.toString(reference.getHash());
      case Map.Entry<?, ?> entry -> entry.getKey() + "=" + value(entry.getValue());
      case Map<?, ?> map -> new TreeSet<>(map.entrySet().stream().map(RowLeafConformanceTest::value)
                                             .map(Object::toString).toList());
      case Iterable<?> all -> {
        final Set<String> values = new TreeSet<>();
        all.forEach(one -> values.add(value(one).toString()));
        yield values;
      }
      case NumberRegion.Header header -> "numbers " + header.count;
      case StringRegion.Header header -> "strings " + header.count;
      default -> answer;
    };
  }

  private static Object call(final Method method, final KeyValueLeafPage page, final Object... arguments) {
    try {
      final Object answer = method.invoke(page, arguments);
      if (method.getName().equals("getDistinctObjectKeyNameKeys")) {
        Arrays.sort((int[]) answer); // no order is promised
      }
      return value(answer);
    } catch (final InvocationTargetException e) {
      return e.getCause().getClass() + ": " + e.getCause().getMessage();
    } catch (final IllegalAccessException e) {
      throw new AssertionError(e);
    }
  }

  /** A slot for each parameter, as a number or as the key of its node. */
  private static Object[] arguments(final Method method, final long pageKey, final int slot) {
    final Class<?>[] types = method.getParameterTypes();
    final Object[] arguments = new Object[types.length];
    for (int i = 0; i < types.length; i++) {
      if (types[i] == int.class) {
        arguments[i] = slot;
      } else if (types[i] == long.class) {
        arguments[i] = (pageKey << Constants.NDP_NODE_COUNT_EXPONENT) + slot;
      } else {
        throw new AssertionError(method + " is not classified: does it read slots?");
      }
    }
    return arguments;
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("methods")
  void aMethodThatReadsThePageAnswersAsOnTheSlottedForm(final Method method) {
    forPages((slotted, open, random) -> {
      final int[] populated = slotted.populatedSlots();
      final List<Integer> slots = new ArrayList<>();
      for (int i = 0; i < 40; i++) {
        slots.add(random.nextInt(4) == 0
            ? random.nextInt(PageLayout.SLOT_COUNT)
            : populated[random.nextInt(populated.length)]);
      }
      if (method.getParameterCount() == 0) {
        slots.subList(1, slots.size()).clear();
      } else if (method.getName().equals("logicalSlotBitmapWord")) {
        slots.replaceAll(slot -> slot >>> 6);
      }
      final Set<Integer> kinds = KINDS.get(method.getName());
      if (kinds != null) {
        slots.clear();
        for (final int slot : populated) {
          if (kinds.contains(slotted.getSlotNodeKindId(slot)) && slots.size() < 40) {
            slots.add(slot);
          }
        }
      }
      int used = 0;
      for (final int slot : slots) {
        useMemory(++used);
        final KeyValueLeafPage page = open.get();
        try {
          final Object[] arguments = arguments(method, slotted.getPageKey(), slot);
          final Object expected = call(method, slotted, arguments);
          final long expanded = RowLeaf.expandedPages();
          final Object actual = call(method, page, arguments);
          if (FOR_SCANS.contains(method.getName())) {
            assertEquals(expanded, RowLeaf.expandedPages(), "the page made its slots");
          }
          if (method.getReturnType() == MemorySegment.class && arguments.length == 0 && !expected.equals("null")
              && (method.getName().equals("getSlottedPage") || method.getName().equals("slots"))) {
            // The order of the records in the heap is not part of the form.
            RowPageReaderPropertyTest.requireSlots(slotted, page);
          } else {
            assertEquals(expected, actual, "page " + slotted.getPageKey() + ", slot " + slot);
          }
        } finally {
          page.close();
        }
      }
    });
  }

  /** TXN-915 reads the pages of the log, which hold no rows. On a page of rows nobody gets a wrong answer from it. */
  @Test
  void whoReadsInTheSlottedPageIsRefusedOnRowsAndNeverMisled() {
    final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
    final List<RowRecordFixture> records = RowPageReaderConformanceTest.objects(3, 2);
    final KeyValueLeafPage slotted = RowPageFixture.page(0, 1, records);
    final KeyValueLeafPage rows =
        RowPageReaderPropertyTest.open(RowPageReaderConformanceTest.image(0, records, shapes), shapes.table());
    try {
      assertTrue(rows.holdsRowsAlone(), "the control");
      for (final RowRecordFixture record : records) {
        final int slot = record.slot();
        assertEquals(1L, slotted.getInlineRecords(slot >>> 6) >>> slot & 1L, "the control");
        assertEquals(0L, rows.getInlineRecords(slot >>> 6), "no record lies in a slotted page");
        assertThrows(IllegalStateException.class, () -> rows.getSlotNameKey(slot));
        assertThrows(IllegalStateException.class, () -> rows.getSlotSiblingKey(slot, true));
        assertThrows(IllegalStateException.class, () -> rows.getSlotSiblingKey(slot, false));
      }
      assertNotNull(rows.getSlottedPage(), "now there is one, with the same records");
      for (final RowRecordFixture record : records) {
        final int slot = record.slot();
        assertEquals(slotted.getInlineRecords(slot >>> 6), rows.getInlineRecords(slot >>> 6));
        assertEquals(slotted.getSlotSiblingKey(slot, true), rows.getSlotSiblingKey(slot, true));
        assertEquals(slotted.getSlotSiblingKey(slot, false), rows.getSlotSiblingKey(slot, false));
      }
    } finally {
      slotted.close();
      rows.close();
    }
  }

  /** The question that a cursor asks first: a slotted page gives its frame, a page of rows has none until one is made. */
  @Test
  void theFrameOfSlotsIsGivenWhenThereIsOne() {
    final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
    final List<RowRecordFixture> records = RowPageReaderConformanceTest.objects(3, 2);
    final KeyValueLeafPage slotted = RowPageFixture.page(0, 1, records);
    assertNotNull(slotted.slottedPageIfPresent());
    assertSame(slotted.getSlottedPage(), slotted.slottedPageIfPresent());
    final KeyValueLeafPage rows =
        RowPageReaderPropertyTest.open(RowPageReaderConformanceTest.image(0, records, shapes), shapes.table());
    assertNull(rows.slottedPageIfPresent());
    final MemorySegment made = rows.getSlottedPage();
    assertNotNull(made);
    assertSame(made, rows.slottedPageIfPresent());
    slotted.close();
    rows.close();
  }

  @Test
  void aMethodWithBuffersAnswersAsOnTheSlottedForm() {
    forPages((slotted, open, random) -> {
      final int[] slots = Arrays.stream(slotted.populatedSlots())
                                .filter(slot -> KeyValueLeafPage.isFusedAnyObjectNamedKindId(
                                    slotted.getSlotNodeKindId(slot)))
                                .toArray();
      final long base = slotted.getPageKey() << Constants.NDP_NODE_COUNT_EXPONENT;
      final List<List<Object>> answers = new ArrayList<>();
      for (final boolean rows : new boolean[] {false, true}) {
        final List<Object> all = new ArrayList<>();
        answers.add(all);
        final List<Runnable> questions = new ArrayList<>();
        final KeyValueLeafPage[] page = new KeyValueLeafPage[1];
        questions.add(() -> {
          final long[] first = new long[slots.length];
          final long[] second = new long[slots.length];
          page[0].bulkDecodeObjectKeyParentAndChildKeys(slots, slots.length, base, first, second);
          all.add(Arrays.toString(first));
          all.add(Arrays.toString(second));
        });
        questions.add(() -> {
          final long[] paths = new long[slots.length];
          final long[] first = new long[slots.length];
          final long[] second = new long[slots.length];
          page[0].bulkDecodeObjectKeyColumns(slots, slots.length, base, paths, first, second);
          all.add(Arrays.toString(paths));
          all.add(Arrays.toString(first));
          all.add(Arrays.toString(second));
        });
        questions.add(() -> {
          final List<Integer> seen = new ArrayList<>();
          all.add(page[0].forEachPopulatedSlot(slot -> seen.add(slot)));
          all.add(seen);
        });
        questions.add(() -> {
          for (final int slot : slots) {
            final int[] scale = new int[1];
            if (slotted.getSlotNodeKindId(slot) == (NodeKind.OBJECT_NAMED_NUMBER.getId() & 0xFF)
                && page[0].isFusedObjectNamedNumberDecimalSlot(slot)) {
              all.add(page[0].getFusedObjectNamedNumberValueDecimalFromSlot(slot, scale));
              all.add(scale[0]);
            }
          }
        });
        questions.add(() -> {
          for (final int name : slotted.getDistinctObjectKeyNameKeys()) {
            all.add(Arrays.toString(page[0].getObjectKeySlotsForNameKey(name)));
          }
        });
        questions.add(() -> {
          for (final int slot : slots) {
            if (slotted.getSlotNodeKindId(slot) == (NodeKind.OBJECT_NAMED_STRING.getId() & 0xFF)) {
              final byte[] stored = slotted.readFusedObjectNamedStringStoredBytes(slot);
              final int length = stored == null
                  ? 0
                  : stored.length;
              for (final int room : new int[] {0, Math.max(0, length - 1), length, length + 1}) {
                final byte[] buffer = new byte[room];
                all.add(page[0].copyFusedObjectNamedStringStoredBytes(slot, buffer));
                all.add(Arrays.toString(buffer));
              }
            }
          }
        });
        assertEquals(SCAN_QUESTIONS, questions.size());
        questions.add(() -> {
          final KeyValueLeafPage copy = page[0].deepCopy();
          RowPageReaderPropertyTest.requireSlots(slotted, copy);
          copy.close();
        });
        for (final Runnable question : questions) {
          page[0] = rows
              ? open.get()
              : slotted;
          final long expanded = RowLeaf.expandedPages();
          question.run();
          if (questions.indexOf(question) < SCAN_QUESTIONS) {
            assertEquals(expanded, RowLeaf.expandedPages(), "the page made its slots");
          }
          if (rows) {
            page[0].close();
          }
        }
      }
      assertTrue(slots.length > 0, "a page without a field asks nothing");
      assertEquals(answers.getFirst(), answers.getLast());
    });
  }

  /**
   * Fields one by one, whose values {@code values} has. Once they are in rows, once in a slotted
   * fragment beside rows.
   */
  private static void forFields(final int kind, final List<byte[]> values, final Fields comparison) {
    final List<RowRecordFixture> records = new ArrayList<>();
    for (int i = 0; i < values.size(); i++) {
      final long object = KEY + 2 * i;
      records.add(new RowRecordFixture(2 * i, 24, new long[] {90_000, -1, -1, object + 1, object + 1}, 1, 1, -1, -1, -1,
          1, null));
      records.add(new RowRecordFixture(2 * i + 1, kind, new long[] {object, -1, -1, -1, -1}, 0, 0, 1, 1, -1, 1,
          values.get(i)));
    }
    for (final int slottedOne : new int[] {NONE, 1}) {
      forPage(slottedOne == NONE
          ? List.of(records)
          : List.of(objects(400, 5, 90), records), slottedOne, 6, (slotted, open, _) -> {
            final KeyValueLeafPage page = open.get();
            try {
              final long expanded = RowLeaf.expandedPages();
              for (int i = 0; i < values.size(); i++) {
                comparison.compare(slotted, page, 2 * i + 1, i);
              }
              assertEquals(expanded, RowLeaf.expandedPages(), "the page made its slots");
            } finally {
              page.close();
            }
          }, new Random(1));
    }
  }

  private interface Fields {
    void compare(KeyValueLeafPage slotted, KeyValueLeafPage page, int slot, int value);
  }

  /** The columns of decimals ask for the digits and the scale, or hear that the value has none that fit. */
  @Test
  void aNumberOfAFieldIsTheDecimalOfTheSlottedForm() {
    final List<Number> numbers = List.of(new BigDecimal("2.25"), new BigDecimal("-0.01"), new BigDecimal("0.0"),
        new BigDecimal("7"), new BigDecimal(BigInteger.valueOf(Long.MAX_VALUE), 14),
        new BigDecimal(BigInteger.valueOf(Long.MIN_VALUE), 3), new BigDecimal(BigInteger.ONE.shiftLeft(63), 2),
        new BigDecimal(BigInteger.valueOf(125), 15), new BigDecimal(BigInteger.valueOf(125), -2),
        new BigDecimal(BigInteger.ONE.shiftLeft(90), 5), 2.25, 2.25f, 3, 4L, BigInteger.TEN);
    requireDecimalsOfTheSlottedForm(numbers);
    final int[] scale = new int[1];
    forFields(49, List.of(RowPageFixture.stored(numbers.getFirst())), (_, page, slot, _) -> {
      assertEquals(225, page.getFusedObjectNamedNumberValueDecimalFromSlot(slot, scale));
      assertEquals(2, scale[0]);
    });
  }

  /** The same for columns that are packed: with one number of digits behind the point or several, and with a dictionary. */
  @Test
  void aPackedNumberOfAFieldIsTheDecimalOfTheSlottedForm() {
    final List<Number> prices = new ArrayList<>();
    final List<Number> scales = new ArrayList<>();
    final List<Number> repeated = new ArrayList<>();
    for (int row = 0; row < 200; row++) {
      prices.add(BigDecimal.valueOf(40_009L * row - 1_000_000, 2));
      scales.add(BigDecimal.valueOf(40_009L * row, row % 4));
      repeated.add(BigDecimal.valueOf(1_234_567_891L * (1 + row % 5), 3));
    }
    requireDecimalsOfTheSlottedForm(prices);
    requireDecimalsOfTheSlottedForm(scales);
    requireDecimalsOfTheSlottedForm(repeated);
  }

  private static void requireDecimalsOfTheSlottedForm(final List<Number> numbers) {
    final int[] expectedScale = new int[1];
    final int[] scale = new int[1];
    forFields(49, numbers.stream().map(RowPageFixture::stored).toList(), (slotted, page, slot, i) -> {
      final String message = numbers.get(i) + " of type " + numbers.get(i).getClass().getSimpleName();
      assertEquals(numbers.get(i) instanceof BigDecimal, page.isFusedObjectNamedNumberDecimalSlot(slot), message);
      assertEquals(slotted.getFusedObjectNamedNumberValueDecimalFromSlot(slot, expectedScale),
          page.getFusedObjectNamedNumberValueDecimalFromSlot(slot, scale), message);
      assertEquals(expectedScale[0], scale[0], message);
      assertEquals(slotted.getFusedObjectNamedNumberValueDoubleFromSlot(slot),
          page.getFusedObjectNamedNumberValueDoubleFromSlot(slot), message);
    });
  }

  /** Slot 1 has no record. The rows behind it have a decimal as the record after their first one. */
  @Test
  void aSlotWithoutARecordHasNoDecimal() {
    final List<RowRecordFixture> records = new ArrayList<>();
    for (int slot = 2; slot < 12; slot += 2) {
      final long object = KEY + slot;
      records.add(new RowRecordFixture(slot, 24, new long[] {90_000, -1, -1, object + 1, object + 1}, 1, 1, -1, -1, -1,
          1, null));
      records.add(new RowRecordFixture(slot + 1, 49, new long[] {object, -1, -1, -1, -1}, 0, 0, 1, 1, -1, 1,
          RowPageFixture.stored(new BigDecimal("2.25"))));
    }
    forPage(List.of(records), NONE, 6, (slotted, open, _) -> {
      final KeyValueLeafPage page = open.get();
      final int[] scale = new int[1];
      for (final KeyValueLeafPage form : List.of(slotted, page)) {
        assertEquals(0, form.getFusedObjectNamedNumberValueDecimalFromSlot(1, scale));
        assertEquals(KeyValueLeafPage.DECIMAL_SCALE_UNAVAILABLE, scale[0]);
        assertEquals(225, form.getFusedObjectNamedNumberValueDecimalFromSlot(3, scale));
      }
      page.close();
    }, new Random(1));
  }

  /** An empty text has a length, which is not that of a text on an overflow page. */
  @Test
  void aTextOfAFieldHasTheStoredBytesOfTheSlottedForm() {
    final List<byte[]> texts = List.of(RowRecordFixture.text(""), RowRecordFixture.text("ab"), new byte[] {2, 0},
        RowRecordFixture.text("a longer text of a field"));
    final int[] lengths = {0, 2, -1, 24};
    forFields(50, texts, (slotted, page, slot, i) -> {
      for (final int room : new int[] {0, 1, 2, 24, 30}) {
        final byte[] expected = new byte[room];
        final byte[] buffer = new byte[room];
        assertEquals(lengths[i], page.copyFusedObjectNamedStringStoredBytes(slot, buffer));
        assertEquals(lengths[i], slotted.copyFusedObjectNamedStringStoredBytes(slot, expected));
        assertArrayEquals(expected, buffer);
      }
      assertArrayEquals(slotted.readFusedObjectNamedStringStoredBytes(slot),
          page.readFusedObjectNamedStringStoredBytes(slot));
      assertFalse(page.isFusedObjectNamedStringValueCompressed(slot));
    });
  }

  /** A page with coded texts stays slotted, and as a fragment it can be beside rows. */
  @Test
  void aCodedTextBesideTheRowsIsKnownAsCoded() {
    final long object = KEY + 20;
    final List<RowRecordFixture> records = new ArrayList<>(objects(0, 3, 95));
    records.add(new RowRecordFixture(20, 24, new long[] {90_000, -1, -1, object + 1, object + 1}, 1, 1, -1, -1, -1, 1,
        null));
    records.add(new RowRecordFixture(21, 50, new long[] {object, -1, -1, -1, -1}, 0, 0, 1, 1, -1, 1,
        new byte[] {1, 4, 7, 8}));
    forPage(List.of(objects(400, 5, 90), records), 1, 6, (slotted, open, _) -> {
      final KeyValueLeafPage page = open.get();
      assertTrue(slotted.isFusedObjectNamedStringValueCompressed(21));
      assertTrue(page.isFusedObjectNamedStringValueCompressed(21));
      assertFalse(page.isFusedObjectNamedStringValueCompressed(401));
      page.close();
    }, new Random(1));
  }

  /** The texts of an array, and for a record of another kind that it has none. */
  @Test
  void anElementOfAnArrayHasTheTextOfTheSlottedForm() {
    final List<RowRecordFixture> records = new ArrayList<>(objects(0, 3, 95));
    final long array = KEY + 20;
    records.add(new RowRecordFixture(20, 25, new long[] {90_000, -1, -1, array + 1, array + 12}, 12, 12, -1, 1, -1, 1,
        null));
    for (int slot = 21; slot <= 32; slot++) {
      records.add(new RowRecordFixture(slot, 30, new long[] {array, slot == 32
          ? -1
          : KEY + slot + 1,
          slot == 21
              ? -1
              : KEY + slot - 1,
          -1, -1}, 0, 0, -1, -1, -1, 1, RowRecordFixture.text("e".repeat(slot - 21))));
    }
    for (final int slottedOne : new int[] {NONE, 1}) {
      forPage(List.of(objects(400, 5, 90), records), slottedOne, 6, (slotted, open, _) -> {
        final KeyValueLeafPage page = open.get();
        for (final int slot : slotted.populatedSlots()) {
          assertArrayEquals(slotted.readStringValueBytes(slot), page.readStringValueBytes(slot), "slot " + slot);
        }
        assertEquals("eee", new String(page.readStringValueBytes(24), StandardCharsets.UTF_8));
        page.close();
      }, new Random(1));
    }
  }

  /** The names are looked for in the records of the shape, also where nothing follows it in the table. */
  @Test
  void aNameThatNoShapeHasIsInNoSlot() {
    int full = 0;
    for (int size = 1; size < 1_024; size = 2 * size + 1) {
      final List<RowRecordFixture> records = RowPageReaderConformanceTest.objects(1, size);
      final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
      final KeyValueLeafPage page =
          RowPageReaderPropertyTest.open(RowPageReaderConformanceTest.image(0, records, shapes), shapes.table());
      final KeyValueLeafPage slotted = RowPageFixture.page(0, 1, records);
      full += shapes.table().firstLong(0) + records.size() * ShapeEntry.LONGS == shapes.table().entries().length
          ? 1
          : 0;
      assertEquals(0, page.getObjectKeySlotsForNameKey(77_777).length);
      // Each record has the names 1 to size, and the value of a name is in the slot of that number.
      final int[] names = new int[size];
      for (int name = 1; name <= size; name++) {
        names[name - 1] = name;
        assertArrayEquals(new int[] {name}, page.getObjectKeySlotsForNameKey(name), "in rows");
        assertArrayEquals(new int[] {name}, slotted.getObjectKeySlotsForNameKey(name), "in slots");
      }
      assertArrayEquals(names, page.getDistinctObjectKeyNameKeys(), "in rows");
      assertArrayEquals(names, slotted.getDistinctObjectKeyNameKeys(), "in slots");
      page.close();
      slotted.close();
    }
    assertTrue(full > 0, "no table of shapes was full");
  }

  /** Rule 12: a page of rows has no regions, says so, and does not make its slots to find out. */
  @Test
  void aPageOfRowsHasNoRegions() {
    forPages((slotted, open, random) -> {
      final KeyValueLeafPage page = open.get();
      try {
        final long expanded = RowLeaf.expandedPages();
        page.ensureColumnRegions();
        page.ensureRegionsFor(-1);
        for (byte kind = 0; kind < 8; kind++) {
          assertNull(page.regionPayload(kind), "region " + kind);
        }
        assertNull(page.getNumberRegionHeader());
        assertNull(page.getNumberRegionPayload());
        assertNull(page.getStringRegionHeader());
        assertNull(page.getStringRegionPayload());
        assertNull(page.getBooleanRegionPayload());
        assertEquals(expanded, RowLeaf.expandedPages(), "the page made its slots");
      } finally {
        page.close();
      }
    });
  }

  /** Rule 10: the first change of a page of rows leaves every other record as it was. */
  @Test
  void aChangedPageHasAllOtherRecordsAsTheyWere() {
    forPages((slotted, open, random) -> {
      final KeyValueLeafPage page = open.get();
      final KeyValueLeafPage target = RowPageFixture.page(slotted.getPageKey(), slotted.getRevision(), List.of());
      try {
        final int[] populated = slotted.populatedSlots();
        final int changed = populated[random.nextInt(populated.length)];
        final int other = populated[random.nextInt(populated.length)];
        final byte[] recordBytes = slotted.getSlotAsByteArray(other);
        page.setSlotWithNodeKind(MemorySegment.ofArray(recordBytes), changed, slotted.getSlotNodeKindId(other));
        assertFalse(page.rows() != null, "a changed page still says that its rows are the records");
        for (final int slot : populated) {
          assertArrayEquals(slotted.getSlotAsByteArray(slot == changed
              ? other
              : slot), page.getSlotAsByteArray(slot), "slot " + slot);
        }
        final KeyValueLeafPage source = open.get();
        try {
          for (final int slot : populated) {
            target.copySlotFromPage(source, slot);
            assertArrayEquals(slotted.getSlotAsByteArray(slot), target.getSlotAsByteArray(slot), "slot " + slot);
          }
        } finally {
          source.close();
        }
      } finally {
        page.close();
        target.close();
      }
    });
  }

  /** Few pages of the other tests are large; the slotted form of one may be four times as large as those. */
  @Test
  void theSlottedFormOfALargePageHasEveryRecord() {
    for (final int bytes : new int[] {40, 63, 64, 65, 130, 230}) {
      final List<RowRecordFixture> records = new ArrayList<>();
      final Random random = new Random(bytes);
      final long firstKey = 3L * PageLayout.SLOT_COUNT;
      for (int slot = 0; slot < PageLayout.SLOT_COUNT; slot++) {
        final byte[] text = new byte[bytes];
        random.nextBytes(text);
        records.add(new RowRecordFixture(slot, NodeKind.STRING_VALUE.getId(),
            new long[] {0, firstKey + slot + 1, firstKey + slot - 1, -1, -1}, 0, 0, 0, 0, 1, 1,
            RowRecordFixture.text(text)));
      }
      final KeyValueLeafPage slotted = RowPageFixture.page(3, 1, records);
      final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
      final KeyValueLeafPage page = RowPageReaderPropertyTest.open(
          RowPageRoundTrip.encode(RowPageFixture.CONFIG, slotted, shapes), shapes.table());
      try {
        assertEquals(PageLayout.SLOT_COUNT, page.populatedSlotCount());
        for (int slot = 0; slot < PageLayout.SLOT_COUNT; slot++) {
          assertArrayEquals(slotted.getSlotAsByteArray(slot), page.getSlotAsByteArray(slot), bytes + " slot " + slot);
        }
      } finally {
        page.close();
        slotted.close();
      }
    }
  }

  /** The slotted form is made once, belongs to the memory of the page and is released with it. */
  @Test
  void theSlottedFormIsMadeOnceAndCounted() {
    forPages((slotted, open, random) -> {
      final KeyValueLeafPage page = open.get();
      try {
        final long before = page.getActualMemorySize();
        final long made = RowLeaf.expandedPages();
        page.size();
        page.populatedSlots();
        page.isReadable();
        assertEquals(made, RowLeaf.expandedPages());
        final MemorySegment frame = page.getSlottedPage();
        assertEquals(made + 1, RowLeaf.expandedPages());
        assertEquals(before + frame.byteSize(), page.getActualMemorySize());
        assertEquals(frame.address(), page.getSlottedPage().address());
        assertArrayEquals(slotted.populatedSlots(), page.populatedSlots());
        assertEquals(made + 1, RowLeaf.expandedPages());
      } finally {
        page.close();
      }
      assertFalse(page.isReadable());
    });
  }

  /** A page that is used again is an empty one: nothing of the rows it had is left, whether they had been expanded or not. */
  @Test
  void aPageThatIsUsedAgainHasNoneOfItsRows() {
    forPages((slotted, open, random) -> {
      final int slot = slotted.populatedSlots()[0];
      final byte[] recordBytes = slotted.getSlotAsByteArray(slot);
      for (final boolean expanded : new boolean[] {false, true}) {
        final KeyValueLeafPage page = open.get();
        try {
          if (expanded) {
            page.getSlottedPage();
          }
          page.reset();
          assertEquals(0, page.populatedSlotCount());
          assertEquals(0, page.populatedSlots().length);
          assertFalse(page.holdsRows(), "the rows are still there");
          assertNull(page.rows());
          assertFalse(page.hasSlot(slot));
          page.setSlotWithNodeKind(MemorySegment.ofArray(recordBytes), slot, slotted.getSlotNodeKindId(slot));
          assertArrayEquals(new int[] {slot}, page.populatedSlots());
          assertArrayEquals(recordBytes, page.getSlotAsByteArray(slot));
        } finally {
          page.close();
        }
      }
    });
  }

  /** A page is full when each of its slots has a record, whatever its form is, and not when one is missing. */
  @Test
  void aPageIsFullWithARecordInEachSlot() {
    final List<RowRecordFixture> records = new ArrayList<>();
    for (int slot = 0; slot < 1_024; slot++) {
      records.add(new RowRecordFixture(slot, 49, new long[] {5_000 + slot, -1, -1, -1, -1}, 0, 0, 1, 1, -1, 1,
          RowRecordFixture.number(2, slot)));
    }
    for (final boolean full : new boolean[] {true, false}) {
      final List<RowRecordFixture> stored = full
          ? records
          : records.subList(0, 1_023);
      final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
      try (KeyValueLeafPage slotted = RowPageFixture.page(0, 1, stored);
          KeyValueLeafPage ofRows =
              RowPageReaderPropertyTest.open(RowPageReaderConformanceTest.image(0, stored, shapes), shapes.table())) {
        assertEquals(full, slotted.isFullyPopulated());
        assertEquals(full, ofRows.isFullyPopulated());
        assertTrue(ofRows.holdsRows());
      }
    }
  }
}
