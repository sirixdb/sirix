/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.format;

import io.brackit.query.atomic.QNm;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.NodeCursor;
import io.sirix.api.NodeReadOnlyTrx;
import io.sirix.api.NodeTrx;
import io.sirix.api.ResourceSession;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.counts.CountModel;
import io.sirix.counts.CountOracle;
import io.sirix.counts.CountPlanned;
import io.sirix.counts.CountSeam;
import io.sirix.counts.CountSteps;
import io.sirix.index.IndexType;
import io.sirix.index.path.summary.PathNode;
import io.sirix.index.path.summary.PathSummaryReader;
import io.sirix.node.Bytes;
import io.sirix.node.BytesOut;
import io.sirix.node.NodeKind;
import io.sirix.node.interfaces.DataRecord;
import io.sirix.node.interfaces.StructNode;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.EnumMap;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * FMT-501 (descendant-count field of container records), DescendantCountRecordLayoutConformance of
 * the Verify entry.
 *
 * <p>
 * The golden vectors of the count field are written here by hand from the requirement, never
 * produced by the encoder under test: an unsigned LEB128 varint of minimal length, seven value bits
 * per byte, least significant group first, the high bit set on every byte but the last
 * ({@link #FIELD}). For every container kind and each legal setting pair, the record image holding
 * count <i>v</i> must be the image holding count 0 with its one-byte field {@code 00} replaced by
 * the hand-written vector of <i>v</i>, at one offset that is the same for every <i>v</i>; under
 * {@code descendantCounts} false the image is the counts-on image without that byte. Leaf images
 * carry no field under either setting (true and false byte-identical). A path-summary record
 * ({@code NodeKind.PATH}) follows the same gate, and its image is identical for {@code hashKind}
 * NONE and ROLLING under the same setting.
 *
 * <p>
 * The rest of each record image is not restated here: FMT-501 changes only the count field ("the
 * 8-byte stored-hash field is not changed by this requirement"), and the frozen-corpus members of
 * FMT-208 pin whole images. {@link GoldenFormatTest#descendantCountFieldVectorsArePinned} joins the
 * field vectors to the golden-file suite.
 *
 * <p>
 * Written from {@code spec/FMT-disk-format.md} alone, before the implementation (CONV-103); planned
 * at descendant-count step 2 ({@link CountSteps#COUNTS}).
 */
final class DescendantCountRecordLayoutConformanceTest {

  /** The hand-written unsigned LEB128 images of the counts FMT-501's Verify entry names. */
  static final Map<Long, String> FIELD = new LinkedHashMap<>();

  static {
    FIELD.put(0L, "00");
    FIELD.put(127L, "7f");
    FIELD.put(128L, "8001");
    FIELD.put(16_383L, "ff7f");
    FIELD.put(16_384L, "808001");
    FIELD.put(Long.MAX_VALUE, "ffffffffffffffff7f");
  }

  /** Eleven bytes: longer than the ten FMT-501 allows. */
  static final String ELEVEN_BYTES = "8080808080808080808001";

  /** Ten bytes encoding 2^63, one above the largest legal count. */
  static final String TWO_TO_THE_63 = "80808080808080808001";

  /** A JSON document holding every container and leaf kind of FMT-501. */
  static final String JSON =
      "{\"o\":{\"a\":[1]},\"arr\":[{},[],\"s\",2,true,null],\"s\":\"x\",\"n\":1,\"t\":false," + "\"z\":null}";

  /** An XML document holding every container and leaf kind of FMT-501. */
  static final String XML = "<r xmlns:p=\"urn:p\" a=\"1\"><e>t</e><!--c--><?pi d?></r>";

  @TempDir
  Path temporary;

  private static final HexFormat HEX = HexFormat.of();

  /** One record of each kind present in the fixture: kind to node key. */
  static Map<NodeKind, Long> recordsByKind(final CountModel model, final NodeReadOnlyTrx reader) {
    final Map<NodeKind, Long> keys = new EnumMap<>(NodeKind.class);
    final NodeCursor cursor = (NodeCursor) reader;
    cursor.moveToDocumentRoot();
    do {
      if (reader instanceof JsonNodeReadOnlyTrx json && json.isFusedSyntheticChild()) {
        continue;
      }
      keys.putIfAbsent((NodeKind) cursor.getKind(), cursor.getNodeKey());
      if (reader instanceof XmlNodeReadOnlyTrx xml && xml.isElement()) {
        final long element = xml.getNodeKey();
        if (xml.getAttributeCount() > 0) {
          xml.moveToAttribute(0);
          keys.putIfAbsent(NodeKind.ATTRIBUTE, xml.getNodeKey());
          xml.moveTo(element);
        }
        if (xml.getNamespaceCount() > 0) {
          xml.moveToNamespace(0);
          keys.putIfAbsent(NodeKind.NAMESPACE, xml.getNodeKey());
          xml.moveTo(element);
        }
      }
    } while (next(cursor));
    if (reader instanceof NodeTrx writer) {
      final PathSummaryReader paths = writer.getPathSummary();
      final long saved = paths.getNodeKey();
      paths.moveToDocumentRoot();
      assertTrue(paths.moveToFirstChild());
      keys.put(NodeKind.PATH, paths.getNodeKey());
      paths.moveTo(saved);
    }
    return keys;
  }

  static boolean carriesCount(final NodeKind kind) {
    return kind == NodeKind.PATH || CountOracle.isContainer(kind);
  }

  static DataRecord record(final NodeTrx writer, final Map.Entry<NodeKind, Long> entry) {
    return writer.getStorageEngineWriter().prepareRecordForModification(entry.getValue(),
        entry.getKey() == NodeKind.PATH ? IndexType.PATH_SUMMARY : IndexType.DOCUMENT,
        entry.getKey() == NodeKind.PATH ? 0 : -1);
  }

  private static boolean next(final NodeCursor cursor) {
    if (cursor.moveToFirstChild()) {
      return true;
    }
    do {
      if (cursor.moveToRightSibling()) {
        return true;
      }
    } while (cursor.moveToParent());
    return false;
  }

  /**
   * The record codec's image of {@code record} (kind byte excluded) under the resource's settings.
   */
  static byte[] image(final DataRecord record, final ResourceConfiguration configuration) {
    final BytesOut<?> sink = Bytes.elasticOffHeapByteBuffer();
    ((NodeKind) record.getKind()).serialize(sink, record, configuration);
    return sink.toByteArray();
  }

  /**
   * The offset at which {@code withCount} equals {@code withZero} with "00" replaced by
   * {@code field}, or -1.
   */
  static int spliceOffset(final byte[] withZero, final byte[] withCount, final byte[] field) {
    for (int offset = 0; offset < withZero.length; offset++) {
      if (fieldAt(withZero, withCount, field, offset)) {
        return offset;
      }
    }
    return -1;
  }

  static boolean fieldAt(final byte[] zero, final byte[] withCount, final byte[] field, final int offset) {
    if (offset < 0 || offset >= zero.length || zero[offset] != 0
        || withCount.length != zero.length - 1 + field.length) {
      return false;
    }
    for (int i = 0; i < offset; i++) {
      if (zero[i] != withCount[i]) return false;
    }
    for (int i = 0; i < field.length; i++) {
      if (field[i] != withCount[offset + i]) return false;
    }
    for (int i = offset + 1; i < zero.length; i++) {
      if (zero[i] != withCount[i - 1 + field.length]) return false;
    }
    return true;
  }

  @Test
  void zeroVectorUsesTheOffsetLocatedByANonzeroVector() {
    final byte[] zero = HEX.parseHex("01000009");
    final byte[] with128 = HEX.parseHex("0100800109");
    final int offset = spliceOffset(zero, with128, HEX.parseHex("8001"));
    assertEquals(2, offset);
    assertTrue(fieldAt(zero, zero, HEX.parseHex("00"), offset));
    assertTrue(fieldAt(zero, with128, HEX.parseHex("8001"), offset));
  }

  /** A fixture resource under {@code settings} with the document committed. */
  static Path fixture(final Path directory, final CountModel model, final CountModel.Settings settings) throws Exception {
    final Path database = model.create(Files.createTempDirectory(directory, model + "-" + settings + "-"), settings);
    try (final Database<?> db = model.open(database);
        final ResourceSession<?, ?> session = model.session(db);
        final NodeTrx writer = session.beginNodeTrx()) {
      model.importAsFirstChild(writer, model == CountModel.JSON
          ? JSON
          : XML);
      writer.commit();
    }
    return database;
  }

  static Stream<Arguments> pairs() {
    final List<Arguments> cases = new ArrayList<>();
    for (final CountModel model : CountModel.values()) {
      for (final CountModel.Settings settings : CountModel.Settings.values()) {
        cases.add(Arguments.of(model, settings));
      }
    }
    return cases.stream();
  }

  /** The count-0 image and, per vector, the image holding it, for every container of the fixture. */
  private Map<NodeKind, List<byte[]>> containerImages(final CountModel model, final CountModel.Settings settings)
      throws Exception {
    final Map<NodeKind, List<byte[]>> images = new EnumMap<>(NodeKind.class);
    final Path database = fixture(temporary, model, settings);
    try (final Database<?> db = model.open(database);
        final ResourceSession<?, ?> session = model.session(db);
        final NodeTrx writer = session.beginNodeTrx()) {
      final ResourceConfiguration configuration = session.getResourceConfig();
      for (final Map.Entry<NodeKind, Long> entry : recordsByKind(model, writer).entrySet()) {
        if (!carriesCount(entry.getKey())) {
          continue;
        }
        final List<byte[]> perCount = new ArrayList<>();
        for (final long count : FIELD.keySet()) {
          final DataRecord record = record(writer, entry);
          ((StructNode) record).setDescendantCount(count);
          perCount.add(image(record, configuration));
        }
        images.put(entry.getKey(), perCount);
      }
      writer.rollback();
    }
    return images;
  }

  @ParameterizedTest(name = "{0} {1}")
  @MethodSource("pairs")
  @CountPlanned(step = CountSteps.COUNTS, value = "FMT-501")
  @DisplayName("FMT-501: every container image holds exactly one minimal unsigned LEB128 count field, golden vectors")
  void containerImagesCarryTheHandWrittenField(final CountModel model, final CountModel.Settings settings)
      throws Exception {
    final Map<NodeKind, List<byte[]>> images = containerImages(model, settings);
    final List<NodeKind> expectedKinds = model == CountModel.JSON
        ? List.of(NodeKind.JSON_DOCUMENT, NodeKind.OBJECT, NodeKind.ARRAY, NodeKind.OBJECT_NAMED_OBJECT,
            NodeKind.OBJECT_NAMED_ARRAY, NodeKind.PATH)
        : List.of(NodeKind.XML_DOCUMENT, NodeKind.ELEMENT, NodeKind.PATH);
    assertTrue(images.keySet().containsAll(expectedKinds),
        "the fixture holds every container kind: " + images.keySet());
    for (final Map.Entry<NodeKind, List<byte[]>> entry : images.entrySet()) {
      final byte[] zero = entry.getValue().get(0);
      final int offset = settings.counts
          ? spliceOffset(zero, entry.getValue().get(2), HEX.parseHex(FIELD.get(128L)))
          : -1;
      if (settings.counts) assertTrue(offset >= 0, entry.getKey() + ": the nonzero vector locates the field");
      int index = 0;
      for (final Map.Entry<Long, String> vector : FIELD.entrySet()) {
        final byte[] withCount = entry.getValue().get(index++);
        if (!settings.counts) {
          assertArrayEquals(zero, withCount,
              entry.getKey() + ": with descendantCounts false no byte of the image holds a count");
          continue;
        }
        assertTrue(fieldAt(zero, withCount, HEX.parseHex(vector.getValue()), offset),
            entry.getKey() + " count " + vector.getKey() + ": the image must carry exactly the field "
                + vector.getValue() + " at " + offset);
      }
    }
  }

  @ParameterizedTest
  @EnumSource(CountModel.class)
  @CountPlanned(step = CountSteps.COUNTS, value = "FMT-501")
  @DisplayName("FMT-501: a counts-off container image is the counts-on image without the field; leaves carry no field")
  void countsOffDropsTheFieldAndLeavesNeverCarryIt(final CountModel model) throws Exception {
    final Map<NodeKind, byte[]> on = firstImages(model, CountModel.Settings.COUNTS_NONE);
    final Map<NodeKind, byte[]> off = firstImages(model, CountModel.Settings.NO_COUNTS);
    assertEquals(on.keySet(), off.keySet());
    for (final NodeKind kind : on.keySet()) {
      if (carriesCount(kind)) {
        assertTrue(on.get(kind).length > off.get(kind).length, kind + ": the counts-on container image is longer");
      } else {
        assertArrayEquals(on.get(kind), off.get(kind),
            kind + ": a leaf image carries no count field, so true and false are byte-identical");
      }
    }
    final Map<NodeKind, List<byte[]>> zeroOn = containerImages(model, CountModel.Settings.COUNTS_NONE);
    final Map<NodeKind, List<byte[]>> zeroOff = containerImages(model, CountModel.Settings.NO_COUNTS);
    for (final NodeKind kind : zeroOn.keySet()) {
      final byte[] withZero = zeroOn.get(kind).get(0);
      final byte[] without = zeroOff.get(kind).get(0);
      boolean found = false;
      for (int offset = 0; offset < withZero.length && !found; offset++) {
        if (withZero[offset] == 0 && withZero.length == without.length + 1) {
          final byte[] removed = new byte[without.length];
          System.arraycopy(withZero, 0, removed, 0, offset);
          System.arraycopy(withZero, offset + 1, removed, offset, without.length - offset);
          found = Arrays.equals(removed, without);
        }
      }
      assertTrue(found, kind + ": the counts-off image is the counts-on image without its one count byte");
    }
  }

  private Map<NodeKind, byte[]> firstImages(final CountModel model, final CountModel.Settings settings)
      throws Exception {
    final Map<NodeKind, byte[]> images = new EnumMap<>(NodeKind.class);
    final Path database = fixture(temporary, model, settings);
    try (final Database<?> db = model.open(database);
        final ResourceSession<?, ?> session = model.session(db);
        final NodeTrx writer = session.beginNodeTrx()) {
      for (final Map.Entry<NodeKind, Long> entry : recordsByKind(model, writer).entrySet()) {
        final DataRecord record = record(writer, entry);
        images.put(entry.getKey(), image(record, session.getResourceConfig()));
      }
      writer.rollback();
    }
    return images;
  }

  @ParameterizedTest
  @EnumSource(CountModel.class)
  @CountPlanned(step = CountSteps.COUNTS, value = "FMT-501")
  @DisplayName("FMT-501: each image decodes under its own setting and every field round-trips")
  void imagesRoundTrip(final CountModel model) throws Exception {
    for (final CountModel.Settings settings : CountModel.Settings.values()) {
      final Path database = fixture(temporary, model, settings);
      try (final Database<?> db = model.open(database);
          final ResourceSession<?, ?> session = model.session(db);
          final NodeTrx writer = session.beginNodeTrx()) {
        final ResourceConfiguration configuration = session.getResourceConfig();
        for (final Map.Entry<NodeKind, Long> entry : recordsByKind(model, writer).entrySet()) {
          for (final long count : carriesCount(entry.getKey())
              ? FIELD.keySet()
              : List.of(0L)) {
            final DataRecord record =
                record(writer, entry);
            if (carriesCount(entry.getKey())) {
              ((StructNode) record).setDescendantCount(count);
            }
            final byte[] bytes = image(record, configuration);
            final DataRecord decoded =
                entry.getKey().deserialize(Bytes.wrapForRead(bytes), entry.getValue(), null, configuration);
            assertNotNull(decoded);
            assertArrayEquals(bytes, image(decoded, configuration),
                entry.getKey() + " count " + count + ": every field round-trips (" + settings + ")");
            if (settings.counts && decoded instanceof StructNode struct && carriesCount(entry.getKey())) {
              assertEquals(count, struct.getDescendantCount());
            }
          }
        }
        writer.rollback();
      }
    }
  }

  static Stream<Arguments> malformed() {
    return Stream.of(Arguments.of("eleven bytes", ELEVEN_BYTES, false), Arguments.of("2^63", TWO_TO_THE_63, false),
        Arguments.of("nonminimal zero", "8000", false), Arguments.of("past the record end", "8080", true));
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("malformed")
  @CountPlanned(step = CountSteps.COUNTS, value = {"FMT-501", "FMT-207"})
  @DisplayName("FMT-501: document and PATH decoders refuse overlong, overflowing, nonminimal and truncated counts")
  void decoderRefusesMalformedCounts(final String name, final String field, final boolean truncate) throws Exception {
    for (final CountModel model : CountModel.values()) {
      for (final CountModel.Settings settings : CountModel.Settings.withCounts()) {
        final Path database = fixture(temporary, model, settings);
        try (final Database<?> db = model.open(database);
            final ResourceSession<?, ?> session = model.session(db);
            final NodeTrx writer = session.beginNodeTrx()) {
          final ResourceConfiguration configuration = session.getResourceConfig();
          for (final Map.Entry<NodeKind, Long> container : recordsByKind(model, writer).entrySet()) {
            if (!carriesCount(container.getKey())) continue;
            final DataRecord record = record(writer, container);
            ((StructNode) record).setDescendantCount(0);
            final byte[] zero = image(record, configuration);
            ((StructNode) record).setDescendantCount(128);
            final int offset = spliceOffset(zero, image(record, configuration), HEX.parseHex("8001"));
            assertTrue(offset >= 0, "the field is found");
            final byte[] bad = HEX.parseHex(field);
            final byte[] corrupt;
            if (truncate) {
              corrupt = new byte[offset + bad.length];
              System.arraycopy(zero, 0, corrupt, 0, offset);
              System.arraycopy(bad, 0, corrupt, offset, bad.length);
            } else {
              corrupt = new byte[zero.length - 1 + bad.length];
              System.arraycopy(zero, 0, corrupt, 0, offset);
              System.arraycopy(bad, 0, corrupt, offset, bad.length);
              System.arraycopy(zero, offset + 1, corrupt, offset + bad.length, zero.length - offset - 1);
            }
            assertThrows(RuntimeException.class,
                () -> container.getKey()
                               .deserialize(Bytes.wrapForRead(corrupt), container.getValue(), null, configuration),
                container.getKey() + ": a count field " + name + " is refused (FMT-207)");
          }
          writer.rollback();
        }
      }
    }
  }

  @ParameterizedTest
  @EnumSource(CountModel.class)
  @CountPlanned(step = CountSteps.COUNTS, value = "FMT-501")
  @DisplayName("FMT-501: the writer refuses a negative count before it changes any page state")
  void writerRefusesNegativeCounts(final CountModel model) throws Exception {
    final Path database = fixture(temporary, model, CountModel.Settings.COUNTS_NONE);
    try (final Database<?> db = model.open(database);
        final ResourceSession<?, ?> session = model.session(db);
        final NodeTrx writer = session.beginNodeTrx()) {
      final ResourceConfiguration configuration = session.getResourceConfig();
      for (final Map.Entry<NodeKind, Long> entry : recordsByKind(model, writer).entrySet()) {
        if (!carriesCount(entry.getKey())) {
          continue;
        }
        final DataRecord record = record(writer, entry);
        final byte[] before = image(record, configuration);
        assertThrows(IllegalArgumentException.class, () -> ((StructNode) record).setDescendantCount(-1),
            entry.getKey() + ": a negative count is refused");
        assertArrayEquals(before, image(record, configuration), entry.getKey() + ": the record is unchanged");
        assertArrayEquals(before,
            image(record(writer, entry), configuration),
            entry.getKey() + ": the page is unchanged");
      }
      writer.rollback();
    }
  }

  @ParameterizedTest
  @EnumSource(CountModel.class)
  @CountPlanned(step = CountSteps.COUNTS, value = "FMT-501")
  @DisplayName("FMT-501: growing a count across 127->128 and 16383->16384 preserves every other field and record")
  void inPlaceGrowthPreservesNeighbours(final CountModel model) throws Exception {
    for (final int boundary : new int[] {127, 16_383}) {
      final String document = model == CountModel.JSON
          ? "[0,[" + "1,".repeat(boundary - 1) + "1],2]"
          : "<r><a/><p>" + "<c/>".repeat(boundary) + "</p><b/></r>";
      final Path database = model.create(Files.createDirectories(temporary.resolve("grow-" + model + boundary)),
          CountModel.Settings.COUNTS_NONE);
      try (final Database<?> db = model.open(database); final ResourceSession<?, ?> session = model.session(db)) {
        try (final NodeTrx writer = session.beginNodeTrx()) {
          model.importAsFirstChild(writer, document);
          writer.commit();
        }
        final Map<Long, RecordFields> before;
        try (final NodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx()) {
          before = fields(reader);
        }
        final long p;
        final long oldFirst;
        final long inserted;
        try (final NodeTrx writer = session.beginNodeTrx()) {
          CountModel.moveToTopLevel(writer);
          assertTrue(((NodeCursor) writer).moveToFirstChild());
          assertTrue(((NodeCursor) writer).moveToRightSibling());
          p = writer.getNodeKey();
          oldFirst = ((NodeCursor) writer).getFirstChildKey();
          assertEquals(boundary, writer.getDescendantCount(), "the fixture sits at the varint width boundary");
          if (model == CountModel.JSON) {
            ((JsonNodeTrx) writer).insertNumberValueAsFirstChild(9);
          } else {
            ((XmlNodeTrx) writer).insertElementAsFirstChild(new QNm("n"));
          }
          inserted = writer.getNodeKey();
          writer.commit();
        }
        Databases.clearGlobalCaches();
        try (final Database<?> again = model.open(database);
            final ResourceSession<?, ?> reopened = model.session(again);
            final NodeReadOnlyTrx reader = reopened.beginNodeReadOnlyTrx()) {
          final Map<Long, RecordFields> after = fields(reader);
          for (final Map.Entry<Long, RecordFields> entry : before.entrySet()) {
            final RecordFields value = entry.getValue();
            final RecordFields expected = entry.getKey() == p
                ? new RecordFields(value.kind(), value.parent(), value.left(), value.right(), inserted,
                    value.children() + 1, value.value())
                : entry.getKey() == oldFirst
                    ? new RecordFields(value.kind(), value.parent(), inserted, value.right(), value.first(),
                        value.children(), value.value())
                : value;
            assertEquals(expected, after.get(entry.getKey()),
                "record " + entry.getKey() + " is preserved, apart from counts on the grown chain");
          }
          assertTrue(reader.moveTo(p));
          assertEquals(boundary + 1, reader.getDescendantCount(), "the grown count reads back across the boundary");
          model.assertExact(reader, "after growth across " + boundary);
        }
      }
    }
  }

  /** Every record's structural fields and value, counts excluded (they change on the grown chain). */
  private record RecordFields(NodeKind kind, long parent, long left, long right, long first, long children,
      String value) {
  }

  private static Map<Long, RecordFields> fields(final NodeReadOnlyTrx reader) {
    final Map<Long, RecordFields> fields = new LinkedHashMap<>();
    final NodeCursor cursor = (NodeCursor) reader;
    cursor.moveToDocumentRoot();
    do {
      fields.put(cursor.getNodeKey(),
          new RecordFields((NodeKind) cursor.getKind(), cursor.getParentKey(), cursor.getLeftSiblingKey(),
              cursor.getRightSiblingKey(), cursor.getFirstChildKey(), reader.getChildCount(), reader.getValue()));
    } while (next(cursor));
    return fields;
  }

  @Test
  @CountPlanned(step = CountSteps.COUNTS, value = "FMT-501")
  @DisplayName("FMT-501: path-summary images differ only by the count field; NONE and ROLLING images are identical")
  void pathSummaryRecordsFollowTheSameGate() throws Exception {
    for (final CountModel model : CountModel.values()) {
      final Map<CountModel.Settings, byte[]> images = new EnumMap<>(CountModel.Settings.class);
      for (final CountModel.Settings settings : CountModel.Settings.values()) {
        final Path database = fixture(temporary, model, settings);
        try (final Database<?> db = model.open(database);
            final ResourceSession<?, ?> session = model.session(db);
            final PathSummaryReader paths = session.openPathSummary()) {
          paths.moveToDocumentRoot();
          assertTrue(paths.moveToFirstChild(), "the fixture has a path");
          final PathNode node = paths.getPathNode();
          images.put(settings, image(node, session.getResourceConfig()));
        }
      }
      assertArrayEquals(images.get(CountModel.Settings.COUNTS_NONE), images.get(CountModel.Settings.COUNTS_ROLLING),
          model + ": hashKind MUST NOT influence the path-summary image");
      final byte[] on = images.get(CountModel.Settings.COUNTS_NONE);
      final byte[] off = images.get(CountModel.Settings.NO_COUNTS);
      assertTrue(on.length > off.length, model + ": the counts-on path image carries the field");
      final Map<NodeKind, List<byte[]>> vectors = containerImages(model, CountModel.Settings.COUNTS_NONE);
      final byte[] zero = vectors.get(NodeKind.PATH).get(0);
      final int offset = spliceOffset(zero, vectors.get(NodeKind.PATH).get(2), HEX.parseHex("8001"));
      assertTrue(offset >= 0);
      final byte[] removed = new byte[zero.length - 1];
      System.arraycopy(zero, 0, removed, 0, offset);
      System.arraycopy(zero, offset + 1, removed, offset, zero.length - offset - 1);
      assertArrayEquals(off, removed, model + ": the PATH image differs only by the unsigned count field");
    }
  }

  @ParameterizedTest(name = "{0} {1}")
  @MethodSource("pairs")
  @CountPlanned(step = CountSteps.COUNTS, value = {"FMT-501", "JAPI-112"})
  @DisplayName("FMT-501: after commit, close and cold reopen every container reads its count, or refuses when off")
  void coldReopenRoundTrip(final CountModel model, final CountModel.Settings settings) throws Exception {
    final Path database = fixture(temporary, model, settings);
    Databases.clearGlobalCaches();
    try (final Database<?> db = model.open(database);
        final ResourceSession<?, ?> session = model.session(db);
        final NodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx()) {
      if (settings.counts) {
        assertTrue(CountSeam.hasDescendantCounts(session.getResourceConfig()));
        model.assertExact(reader, "cold reopen under " + settings);
      } else {
        ((NodeCursor) reader).moveToDocumentRoot();
        assertThrows(UnsupportedOperationException.class, reader::getDescendantCount,
            "JAPI-112: a resource without counts refuses");
      }
    }
  }

  /**
   * Field vectors for {@link GoldenFormatTest}: the OBJECT or ELEMENT image per count under (true,
   * NONE).
   */
  static Map<Long, byte[]> topLevelContainerImages(final CountModel model, final Path directory) throws Exception {
    final Map<Long, byte[]> images = new LinkedHashMap<>();
    final Path database = model.create(directory, CountModel.Settings.COUNTS_NONE);
    try (final Database<?> db = model.open(database);
        final ResourceSession<?, ?> session = model.session(db);
        final NodeTrx writer = session.beginNodeTrx()) {
      model.importAsFirstChild(writer, model == CountModel.JSON
          ? "{}"
          : "<r/>");
      writer.commit();
      CountModel.moveToTopLevel(writer);
      final long key = writer.getNodeKey();
      for (final long count : FIELD.keySet()) {
        final DataRecord record =
            writer.getStorageEngineWriter().prepareRecordForModification(key, IndexType.DOCUMENT, -1);
        ((StructNode) record).setDescendantCount(count);
        images.put(count, image(record, session.getResourceConfig()));
      }
      writer.rollback();
    }
    return images;
  }
}
