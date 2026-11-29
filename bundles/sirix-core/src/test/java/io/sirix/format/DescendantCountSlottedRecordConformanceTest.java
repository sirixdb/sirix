package io.sirix.format;

import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.NodeTrx;
import io.sirix.api.ResourceSession;
import io.sirix.api.StorageEngineReader;
import io.sirix.counts.CountModel;
import io.sirix.counts.CountPlanned;
import io.sirix.counts.CountSeam;
import io.sirix.counts.CountSteps;
import io.sirix.index.IndexType;
import io.sirix.node.NodeKind;
import io.sirix.node.interfaces.DataRecord;
import io.sirix.node.interfaces.FlyweightNode;
import io.sirix.node.interfaces.StructNode;
import io.sirix.page.KeyValueLeafPage;
import io.sirix.page.NodeFieldLayout;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;

import java.lang.foreign.MemorySegment;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.EnumMap;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static io.sirix.format.DescendantCountRecordLayoutConformanceTest.FIELD;
import static io.sirix.format.DescendantCountRecordLayoutConformanceTest.carriesCount;
import static io.sirix.format.DescendantCountRecordLayoutConformanceTest.fieldAt;
import static io.sirix.format.DescendantCountRecordLayoutConformanceTest.fixture;
import static io.sirix.format.DescendantCountRecordLayoutConformanceTest.record;
import static io.sirix.format.DescendantCountRecordLayoutConformanceTest.recordsByKind;
import static io.sirix.format.DescendantCountRecordLayoutConformanceTest.spliceOffset;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

final class DescendantCountSlottedRecordConformanceTest {
  private static final HexFormat HEX = HexFormat.of();

  @TempDir
  Path temporary;

  record HeapImage(byte[] wire, int header) {
    byte[] data() {
      return Arrays.copyOfRange(wire, header, wire.length);
    }
  }

  static KeyValueLeafPage page(final ResourceConfiguration configuration) {
    return new KeyValueLeafPage(0, IndexType.DOCUMENT, configuration, 1, null, null, false);
  }

  private static DataRecord detached(final NodeTrx writer, final Map.Entry<NodeKind, Long> entry) {
    final DataRecord source = record(writer, entry);
    return source instanceof FlyweightNode flyweight
        ? flyweight.toSnapshot()
        : source;
  }

  static void install(final KeyValueLeafPage page, final DataRecord record, final ResourceConfiguration configuration) {
    if (record instanceof FlyweightNode flyweight) {
      flyweight.setWriteSingleton(true);
      page.serializeNewRecord(flyweight, record.getNodeKey(),
          StorageEngineReader.recordPageOffset(record.getNodeKey()));
    } else {
      page.setRecord(record);
      page.materializePendingRecords(configuration);
    }
  }

  private static HeapImage image(final KeyValueLeafPage page, final long key, final NodeKind kind) {
    final int slot = StorageEngineReader.recordPageOffset(key);
    final byte[] wire = page.getSlotAsByteArray(slot);
    assertNotNull(wire, "the record must occupy a real slotted-page slot");
    final int nativeKind = page.getSlotNodeKindId(slot);
    assertEquals(kind == NodeKind.PATH
        ? 0
        : kind.getId(), nativeKind);
    return new HeapImage(wire, nativeKind == 0
        ? 0
        : 1 + NodeFieldLayout.fieldCountForKind(kind));
  }

  private static HeapImage image(final NodeTrx writer, final Map.Entry<NodeKind, Long> entry,
      final ResourceConfiguration configuration, final long count) {
    final DataRecord value = detached(writer, entry);
    if (carriesCount(entry.getKey()))
      ((StructNode) value).setDescendantCount(count);
    try (final KeyValueLeafPage page = page(configuration)) {
      install(page, value, configuration);
      final HeapImage image = image(page, entry.getValue(), entry.getKey());
      if (carriesCount(entry.getKey()) && CountSeam.hasDescendantCounts(configuration)) {
        final DataRecord decoded = writer.getStorageEngineWriter().getValue(page, entry.getValue());
        assertNotNull(decoded);
        assertEquals(count, ((StructNode) decoded).getDescendantCount());
      }
      return image;
    }
  }

  private static void assertVector(final HeapImage zero, final HeapImage actual, final byte[] field, final int offset) {
    assertTrue(fieldAt(zero.data(), actual.data(), field, offset), "minimal unsigned LEB128 field at " + offset);
    assertEquals(zero.header(), actual.header());
    if (zero.header() > 0) {
      assertEquals(zero.wire()[0], actual.wire()[0]);
      for (int index = 1; index < zero.header(); index++) {
        final int before = Byte.toUnsignedInt(zero.wire()[index]);
        assertEquals(before + (before > offset
            ? field.length - 1
            : 0), Byte.toUnsignedInt(actual.wire()[index]), "field-table offset " + index);
      }
    }
  }

  private static void assertVectors(final CountModel model, final CountModel.Settings settings, final Path directory)
      throws Exception {
    DescendantCountGoldenImages.assertImages(model, settings, directory, true);
    final Path database = fixture(directory, model, settings);
    try (final Database<?> db = model.open(database);
        final ResourceSession<?, ?> session = model.session(db);
        final NodeTrx writer = session.beginNodeTrx()) {
      for (final Map.Entry<NodeKind, Long> entry : recordsByKind(model, writer).entrySet()) {
        if (!carriesCount(entry.getKey()))
          continue;
        final Map<Long, HeapImage> images = new LinkedHashMap<>();
        for (final long count : FIELD.keySet())
          images.put(count, image(writer, entry, session.getResourceConfig(), count));
        final HeapImage zero = images.get(0L);
        if (settings.counts) {
          final int offset = spliceOffset(zero.data(), images.get(128L).data(), HEX.parseHex("8001"));
          assertTrue(offset >= 0, entry.getKey() + ": the unsigned nonzero vector locates the heap field");
          for (final Map.Entry<Long, String> vector : FIELD.entrySet()) {
            assertVector(zero, images.get(vector.getKey()), HEX.parseHex(vector.getValue()), offset);
          }
        } else {
          for (final HeapImage value : images.values())
            assertArrayEquals(zero.wire(), value.wire());
        }
      }
      writer.rollback();
    }
  }

  @ParameterizedTest
  @MethodSource("io.sirix.format.DescendantCountRecordLayoutConformanceTest#pairs")
  @CountPlanned(step = CountSteps.COUNTS, value = "FMT-501")
  @DisplayName("FMT-501: actual slotted records carry the handwritten unsigned vectors, or no count field")
  void slottedRecordsCarryTheGoldenVectors(final CountModel model, final CountModel.Settings settings)
      throws Exception {
    assertVectors(model, settings, temporary);
  }

  private Map<NodeKind, List<HeapImage>> omissionImages(final CountModel model, final CountModel.Settings settings)
      throws Exception {
    final Map<NodeKind, List<HeapImage>> images = new EnumMap<>(NodeKind.class);
    final Path database = fixture(temporary, model, settings);
    try (final Database<?> db = model.open(database);
        final ResourceSession<?, ?> session = model.session(db);
        final NodeTrx writer = session.beginNodeTrx()) {
      for (final Map.Entry<NodeKind, Long> entry : recordsByKind(model, writer).entrySet()) {
        images.put(entry.getKey(), List.of(image(writer, entry, session.getResourceConfig(), 0),
            image(writer, entry, session.getResourceConfig(), 128)));
      }
      writer.rollback();
    }
    return images;
  }

  @ParameterizedTest
  @EnumSource(CountModel.class)
  @CountPlanned(step = CountSteps.COUNTS, value = "FMT-501")
  @DisplayName("FMT-501: the slotted heap omits the count bytes when off and never adds them to leaves")
  void slottedFieldOmission(final CountModel model) throws Exception {
    final Map<NodeKind, List<HeapImage>> on = omissionImages(model, CountModel.Settings.COUNTS_NONE);
    final Map<NodeKind, List<HeapImage>> off = omissionImages(model, CountModel.Settings.NO_COUNTS);
    assertEquals(on.keySet(), off.keySet());
    for (final NodeKind kind : on.keySet()) {
      final HeapImage zero = on.get(kind).get(0);
      final HeapImage absent = off.get(kind).get(0);
      if (!carriesCount(kind)) {
        assertArrayEquals(zero.wire(), absent.wire(), kind.toString());
        continue;
      }
      final int offset = spliceOffset(zero.data(), on.get(kind).get(1).data(), HEX.parseHex("8001"));
      assertTrue(offset >= 0, kind.toString());
      assertVector(zero, absent, new byte[0], offset);
    }
  }

  private static byte[] replace(final byte[] image, final int offset, final int width, final byte[] field) {
    final byte[] changed = new byte[image.length - width + field.length];
    System.arraycopy(image, 0, changed, 0, offset);
    System.arraycopy(field, 0, changed, offset, field.length);
    System.arraycopy(image, offset + width, changed, offset + field.length, image.length - offset - width);
    return changed;
  }

  @ParameterizedTest
  @MethodSource("io.sirix.format.DescendantCountRecordLayoutConformanceTest#malformed")
  @CountPlanned(step = CountSteps.COUNTS, value = {"FMT-501", "FMT-207"})
  @DisplayName("FMT-501: the real slotted-page decoder refuses malformed count fields")
  void malformedSlottedFieldsAreRefused(final String name, final String field, final boolean truncate)
      throws Exception {
    for (final CountModel model : CountModel.values()) {
      for (final CountModel.Settings settings : CountModel.Settings.withCounts()) {
        final Path database = fixture(temporary, model, settings);
        try (final Database<?> db = model.open(database);
            final ResourceSession<?, ?> session = model.session(db);
            final NodeTrx writer = session.beginNodeTrx()) {
          for (final Map.Entry<NodeKind, Long> entry : recordsByKind(model, writer).entrySet()) {
            if (!carriesCount(entry.getKey()))
              continue;
            final HeapImage zero = image(writer, entry, session.getResourceConfig(), 0);
            final HeapImage nonzero = image(writer, entry, session.getResourceConfig(), 128);
            final int offset = spliceOffset(zero.data(), nonzero.data(), HEX.parseHex("8001"));
            assertTrue(offset >= 0);
            final byte[] bad = HEX.parseHex(field);
            byte[] corrupt = replace(zero.wire(), zero.header() + offset, 1, bad);
            for (int index = 1; index < zero.header(); index++) {
              final int before = Byte.toUnsignedInt(zero.wire()[index]);
              if (before > offset)
                corrupt[index] = (byte) (before + bad.length - 1);
            }
            if (truncate)
              corrupt = Arrays.copyOf(corrupt, zero.header() + offset + bad.length);
            try (final KeyValueLeafPage page = page(session.getResourceConfig())) {
              page.setSlotWithNodeKind(MemorySegment.ofArray(corrupt),
                  StorageEngineReader.recordPageOffset(entry.getValue()), entry.getKey() == NodeKind.PATH
                      ? 0
                      : entry.getKey().getId());
              assertThrows(RuntimeException.class, () -> {
                final StructNode decoded =
                    (StructNode) writer.getStorageEngineWriter().getValue(page, entry.getValue());
                decoded.getDescendantCount();
              }, entry.getKey() + ": " + name);
            }
          }
          writer.rollback();
        }
      }
    }
  }

  @ParameterizedTest
  @EnumSource(CountModel.class)
  @CountPlanned(step = CountSteps.COUNTS, value = "FMT-501")
  @DisplayName("FMT-501: bound slotted setters resize at 127->128 and 16383->16384, preserving fields and neighbours")
  void boundCountGrowthResizesTheSlot(final CountModel model) throws Exception {
    for (final CountModel.Settings settings : CountModel.Settings.withCounts()) {
      final Path database = fixture(temporary, model, settings);
      try (final Database<?> db = model.open(database);
          final ResourceSession<?, ?> session = model.session(db);
          final NodeTrx writer = session.beginNodeTrx()) {
        final Map<NodeKind, Long> records = recordsByKind(model, writer);
        for (final Map.Entry<NodeKind, Long> entry : records.entrySet()) {
          if (!carriesCount(entry.getKey()) || entry.getKey() == NodeKind.PATH)
            continue;
          final Map.Entry<NodeKind, Long> neighbour =
              records.entrySet()
                     .stream()
                     .filter(other -> other.getKey() != NodeKind.PATH && !other.getValue().equals(entry.getValue()))
                     .findFirst()
                     .orElseThrow();
          for (final long boundary : List.of(127L, 16_383L)) {
            final FlyweightNode target = (FlyweightNode) detached(writer, entry);
            ((StructNode) target).setDescendantCount(0);
            final DataRecord other = detached(writer, neighbour);
            try (final KeyValueLeafPage page = page(session.getResourceConfig())) {
              install(page, target, session.getResourceConfig());
              install(page, other, session.getResourceConfig());
              final HeapImage zero = image(page, entry.getValue(), entry.getKey());
              final byte[] unchanged = image(page, neighbour.getValue(), neighbour.getKey()).wire();
              ((StructNode) target).setDescendantCount(boundary);
              final HeapImage before = image(page, entry.getValue(), entry.getKey());
              final int offset = spliceOffset(zero.data(), before.data(), HEX.parseHex(FIELD.get(boundary)));
              assertTrue(offset >= 0);
              ((StructNode) target).setDescendantCount(boundary + 1);
              final HeapImage after = image(page, entry.getValue(), entry.getKey());
              assertEquals(before.wire().length + 1, after.wire().length);
              assertVector(zero, after, HEX.parseHex(FIELD.get(boundary + 1)), offset);
              assertArrayEquals(unchanged, image(page, neighbour.getValue(), neighbour.getKey()).wire());
              final StructNode decoded = (StructNode) writer.getStorageEngineWriter().getValue(page, entry.getValue());
              assertEquals(boundary + 1, decoded.getDescendantCount());
            }
          }
        }
        writer.rollback();
      }
    }
  }
}
