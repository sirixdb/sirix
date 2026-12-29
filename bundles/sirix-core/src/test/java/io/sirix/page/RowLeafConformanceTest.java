/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page;

import io.sirix.node.NodeKind;
import io.sirix.page.pax.NumberRegion;
import io.sirix.page.pax.StringRegion;
import io.sirix.page.row.RowRecordFixture;
import io.sirix.page.row.ShapeAppender;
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
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.TreeSet;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * FMT-272, rules 10 to 12, and FMT-274, rule 1: whoever reads slots of a page of rows gets those of the slotted
 * form, whichever method of the page is the first that is asked, and a scan gets them without that form.
 */
@Verifies("FMT-272")
@Verifies("FMT-274")
final class RowLeafConformanceTest {

  /** So many of the questions with buffers are those of a scan. */
  private static final int SCAN_QUESTIONS = 5;

  /** They change the page, its place in a cache or what a writer keeps with it. */
  private static final Set<String> CHANGES = Set.of("acquireGuard", "addReferences", "clearHot", "clearRecordsForGC",
      "clearSideSlots", "close", "commit", "compactForFinalEncoding", "completeDirectWrite", "compressStringValues",
      "copyDecompressedStringSlotFrom", "copyNodeHistoryRuns", "copySideSlotFrom", "copySlotFromPage",
      "copySlottedPageFrom", "ensureAllChunks", "ensureChunkFor", "ensureColumnRegions", "ensureNumberRegion",
      "ensureRegionsFor", "ensureSlottedPage", "getOrCreateReference", "incrementVersion", "markAccessed",
      "markAdoptedImmutableForFlush", "markOrphaned", "markSlotForPreservation", "materializePendingRecords",
      "newInstance", "noteFlushDeferral", "openRows", "prepareHeapForDirectWrite", "prepareHeapForDirectWriteOrOverflow",
      "prepareSideSlot", "propagateFsstSymbolTableToNodes", "publishSideSlot", "releaseGuard", "removeSideSlot", "reset",
      "resetFlushDeferralsIfCarriersResolved", "resizeRecord", "resizeRecordField", "serializeNewRecord",
      "setBytes", "setCompletePageRef", "setCompressedSegment", "setDeweyId", "setFsstSymbolTable",
      "setFsstSymbolTableId", "setGlobalStringDictionaries", "setHasGlobalStringTags", "setHashCode", "setLastCacheKey", "setNewRecord",
      "setOrCreateReference", "setPageReference", "setRecord", "setRegionTable", "setResolvedGlobalStrings", "setSlot",
      "setSlotDirect", "setSlotWithNodeKind", "setSlottedPage", "tryAcquireGuard");

  /** They say which form the page has, where its memory is, how it was made and filled, or who holds it. */
  private static final Set<String> ABOUT_THE_FORM = Set.of("equals", "getActualMemorySize", "getClass", "getCloseSite",
      "getCreationStackTrace", "getGuardCount", "getLastSlotIndex", "hashCode", "holdsFrameOfClass", "holdsRows", "isHot", "isReadable",
      "needsShapes", "nonFrameRetainedBytes", "notify", "notifyAll", "overflowReferenceState", "readStamp",
      "readStampBinding", "rows", "slottedPageIfPresent", "slottedRest", "validateStamp", "wait");

  /** They ask for a region, of which a page of rows has none. */
  private static final Set<String> REGIONS = Set.of("getBooleanRegionPayload", "getNumberRegionHeader",
      "getNumberRegionPayload", "getRegionTable", "getStringRegionHeader", "getStringRegionPayload");

  /** Tested below, for they need more than a slot. */
  private static final Set<String> WITH_ARGUMENTS = Set.of("bulkDecodeObjectKeyColumns",
      "bulkDecodeObjectKeyParentAndChildKeys", "collectFsstStringSamples", "copySideSlotBitmapTo", "decodeRawIfCompressed",
      "deepCopy", "forEachPopulatedSlot", "getFusedObjectNamedNumberValueDecimalFromSlot",
      "getObjectKeySlotsForNameKey", "readNodeHistory", "refuseUnresolvedGlobalTags", "regionPayload");

  /** FMT-274, rule 1: a scan asks these of a page of rows, and the page does not make its slots for it. */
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
    kinds.put("isFusedObjectNamedNumberDecimalSlot", numbers);
    kinds.put("isFusedObjectNamedStringValueCompressed", texts);
    kinds.put("readFusedObjectNamedStringBytes", texts);
    kinds.put("readFusedObjectNamedStringStoredBytes", texts);
    return kinds;
  }

  private static Stream<Method> methods() {
    return Stream.of(KeyValueLeafPage.class.getMethods())
                 .filter(method -> !Modifier.isStatic(method.getModifiers()) && !method.isBridge()
                     && !CHANGES.contains(method.getName()) && !ABOUT_THE_FORM.contains(method.getName())
                     && !REGIONS.contains(method.getName()) && !WITH_ARGUMENTS.contains(method.getName()))
                 .sorted(Comparator.comparing(Method::getName));
  }

  private interface Pages {
    void compare(KeyValueLeafPage slotted, byte[] image, ShapeTable shapes, Random random);
  }

  private static void forPages(final Pages comparison) {
    for (int seed = 1; seed <= 6; seed++) {
      final Random random = new Random(seed);
      final long pageKey = seed - 1;
      final List<RowRecordFixture> records = RowPageFixture.random(random, pageKey);
      final KeyValueLeafPage slotted = RowPageFixture.page(pageKey, seed, records);
      try {
        final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
        final byte[] image = RowPageRoundTrip.encode(RowPageFixture.CONFIG, slotted, shapes);
        comparison.compare(slotted, image, shapes.table(), random);
      } finally {
        slotted.close();
      }
    }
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
      return value(method.invoke(page, arguments));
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
    forPages((slotted, image, shapes, random) -> {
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
      for (final int slot : slots) {
        final KeyValueLeafPage page = RowPageReaderPropertyTest.open(image, shapes);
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
    forPages((slotted, image, shapes, random) -> {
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
            if (page[0].isFusedObjectNamedNumberDecimalSlot(slot)) {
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
        assertEquals(SCAN_QUESTIONS, questions.size());
        questions.add(() -> {
          final KeyValueLeafPage copy = page[0].deepCopy();
          RowPageReaderPropertyTest.requireSlots(slotted, copy);
          copy.close();
        });
        for (final Runnable question : questions) {
          page[0] = rows
              ? RowPageReaderPropertyTest.open(image, shapes)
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
      assertTrue(answers.getFirst().size() > 10);
      assertEquals(answers.getFirst(), answers.getLast());
    });
  }

  /** Rule 12: a page of rows has no regions, says so, and does not make its slots to find out. */
  @Test
  void aPageOfRowsHasNoRegions() {
    forPages((slotted, image, shapes, random) -> {
      final KeyValueLeafPage page = RowPageReaderPropertyTest.open(image, shapes);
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
    forPages((slotted, image, shapes, random) -> {
      final KeyValueLeafPage page = RowPageReaderPropertyTest.open(image, shapes);
      final KeyValueLeafPage target = RowPageFixture.page(slotted.getPageKey(), slotted.getRevision(), List.of());
      try {
        final int[] populated = slotted.populatedSlots();
        final int changed = populated[random.nextInt(populated.length)];
        final int other = populated[random.nextInt(populated.length)];
        final byte[] record = slotted.getSlotAsByteArray(other);
        page.setSlotWithNodeKind(MemorySegment.ofArray(record), changed, slotted.getSlotNodeKindId(other));
        assertFalse(page.rows() != null, "a changed page still says that its rows are the records");
        for (final int slot : populated) {
          assertArrayEquals(slotted.getSlotAsByteArray(slot == changed
              ? other
              : slot), page.getSlotAsByteArray(slot), "slot " + slot);
        }
        final KeyValueLeafPage source = RowPageReaderPropertyTest.open(image, shapes);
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
    forPages((slotted, image, shapes, random) -> {
      final KeyValueLeafPage page = RowPageReaderPropertyTest.open(image, shapes);
      try {
        final long before = page.getActualMemorySize();
        final long made = RowLeaf.expandedPages();
        page.size();
        page.isReadable();
        assertEquals(made, RowLeaf.expandedPages());
        final MemorySegment frame = page.getSlottedPage();
        assertEquals(made + 1, RowLeaf.expandedPages());
        assertEquals(before + frame.byteSize(), page.getActualMemorySize());
        assertEquals(frame.address(), page.getSlottedPage().address());
        page.populatedSlots();
        assertEquals(made + 1, RowLeaf.expandedPages());
      } finally {
        page.close();
      }
      assertFalse(page.isReadable());
    });
  }
}
