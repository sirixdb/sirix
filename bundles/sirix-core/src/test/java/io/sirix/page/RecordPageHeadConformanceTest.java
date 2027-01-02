package io.sirix.page;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.cache.IndexLogKey;
import io.sirix.exception.SirixIOException;
import io.sirix.index.IndexType;
import io.sirix.io.StorageType;
import io.sirix.node.Bytes;
import io.sirix.node.BytesIn;
import io.sirix.node.NodeKind;
import io.sirix.page.pax.RegionTable;
import io.sirix.service.json.serialize.JsonSerializer;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.io.StringWriter;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.channels.FileChannel;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** FMT-245: what stands in the head of a record page, and that the page is the one asked for. */
@Verifies("FMT-245")
@SlottedPages("the head, the flags and the regions of a slotted page")
final class RecordPageHeadConformanceTest {

  private static final String RESOURCE = "records";

  /** Enough records for three document pages of 1,024 nodes. */
  private static final int RECORDS = 1_000;

  /** Kind, version and flags stand before the page key. */
  private static final int KEY = 3;

  /** From the page key, which has one byte in these pages: revision and index type. */
  private static final int HEADER = KEY + 1 + Integer.BYTES + 1;

  private static final int HEADER_FLAGS = HEADER + 23;

  /** Behind the header and the bitmap: populated count and heap size, then the template count. */
  private static final int TEMPLATE_COUNT = HEADER + 160 + 2 * Integer.BYTES;

  private static final ResourceConfiguration CONFIGURATION = ResourceConfiguration.newBuilder(RESOURCE).build();

  @TempDir
  Path temporary;

  @AfterEach
  void clearCaches() {
    Databases.clearGlobalCaches();
  }

  @ParameterizedTest(name = "chunked={0}")
  @ValueSource(booleans = {false, true})
  @DisplayName("an unknown header flag is refused by each of the three readers")
  void unknownHeaderFlags(final boolean chunked) throws IOException {
    final byte[] image = image(chunked);
    assertReadable(image);
    for (int bit = 3; bit < 8; bit++) {
      final byte[] changed = image.clone();
      changed[HEADER_FLAGS] |= (byte) (1 << bit);
      assertRefused(changed, "header flags");
    }
  }

  @ParameterizedTest(name = "chunked={0}")
  @ValueSource(booleans = {false, true})
  @DisplayName("an unknown structural flag is refused by each of the three readers")
  void unknownStructuralFlags(final boolean chunked) throws IOException {
    final byte[] image = image(chunked);
    assertNotEquals(0, image[TEMPLATE_COUNT], "the page has templates and with them structural flags");
    final byte[] changed = image.clone();
    changed[TEMPLATE_COUNT + 1] |= 0x40;
    assertRefused(changed, "structural flags");
  }

  @Test
  @DisplayName("an extended flags byte with nothing in it or an unknown bit is refused by each reader")
  void extendedStructuralFlags() throws IOException {
    final byte[] image = image(true);
    for (final int extended : new int[] {0, 0x04, 0x80, 0x05}) {
      final byte[] changed = image.clone();
      changed[TEMPLATE_COUNT + 1] |= (byte) 0x80;
      changed[TEMPLATE_COUNT + 2] = (byte) extended;
      // Each refusal names its cause: a byte that turns nothing on, or a bit that no reader knows.
      assertRefused(changed, extended == 0
          ? "extended structural-flags byte that turns nothing on"
          : "unknown extended structural flags 0x" + Integer.toHexString(extended));
    }
  }

  @Test
  @DisplayName("a page with its sibling keys in columns says so in the extended byte and gives the same records")
  void siblingKeyColumnsInTheExtendedFlags() throws IOException {
    final boolean before = PageKind.SIBLING_KEY_COLUMNS_ENABLED;
    final byte[] image;
    PageKind.SIBLING_KEY_COLUMNS_ENABLED = true;
    try {
      image = image("database-columns", true);
    } finally {
      PageKind.SIBLING_KEY_COLUMNS_ENABLED = before;
    }
    assertNotEquals(0, image[TEMPLATE_COUNT + 1] & 0x80, "the structural flags announce a second byte");
    final int extended = image[TEMPLATE_COUNT + 2] & 0xFF;
    assertNotEquals(0, extended, "the second byte turns a column on");
    assertEquals(0, extended & ~0x03, "and nothing but the two sibling columns");
    assertReadable(image);

    // Read with the columns off for writing: a reader goes by the flags of the page alone.
    final StringWriter records = new StringWriter();
    try (final Database<JsonResourceSession> db = Databases.openJsonDatabase(temporary.resolve("database-columns"));
        final JsonResourceSession session = db.beginResourceSession(RESOURCE)) {
      JsonSerializer.newBuilder(session, records).build().call();
    }
    assertEquals(json(), records.toString());
  }

  @ParameterizedTest(name = "chunked={0}")
  @ValueSource(booleans = {false, true})
  @DisplayName("a header that names another key, revision or index type than the head is refused")
  void headerNamesAnotherPage(final boolean chunked) throws IOException {
    final byte[] image = image(chunked);
    // The second copies: key at 0, revision at 8 and index type at 22 of the header.
    for (final int offset : new int[] {0, 1, 7, 8, 11, 22}) {
      final byte[] changed = image.clone();
      changed[HEADER + offset] ^= 0x01;
      assertRefused(changed, "names another page");
    }
    // The first copies: key, revision, index type.
    for (final int offset : new int[] {KEY, KEY + 1, KEY + 4, KEY + 5}) {
      final byte[] changed = image.clone();
      changed[offset] ^= 0x01;
      assertRefused(changed, "names another page");
    }
  }

  @ParameterizedTest(name = "chunked={0}")
  @ValueSource(booleans = {false, true})
  @DisplayName("a header whose two heap sizes differ is refused by each of the three readers")
  void twoHeapSizes(final boolean chunked) throws IOException {
    final byte[] image = image(chunked);
    // The end of the heap at 14 and the bytes used of it at 18, each an i32.
    for (int offset = 14; offset < 22; offset++) {
      final byte[] changed = image.clone();
      changed[HEADER + offset] ^= 0x01;
      assertRefused(changed, "two heap sizes");
    }
  }

  @ParameterizedTest(name = "chunked={0}")
  @ValueSource(booleans = {false, true})
  @DisplayName("a header that names a heap which the records do not fill is refused before memory is taken for it")
  void heapSizeOfOtherRecords(final boolean chunked) throws IOException {
    final byte[] image = image(chunked);
    final int size = ByteBuffer.wrap(image).order(ByteOrder.LITTLE_ENDIAN).getInt(HEADER + 14);
    for (final int wrong : new int[] {size - 1, size + 1, 0, -1, Integer.MAX_VALUE, Integer.MIN_VALUE}) {
      final byte[] changed = image.clone();
      ByteBuffer.wrap(changed).order(ByteOrder.LITTLE_ENDIAN).putInt(HEADER + 14, wrong).putInt(HEADER + 18, wrong);
      assertNamed("names a heap of " + wrong + " bytes, its records take " + size,
          () -> PageKind.KEYVALUELEAFPAGE.deserializePage(CONFIGURATION, input(changed), SerializationType.DATA));
    }
  }

  @Test
  @DisplayName("a region kind that stands twice in a region table is refused, wanted or not")
  void repeatedRegionKind() {
    for (byte kind = 0; kind < RegionTable.KIND_COUNT; kind++) {
      // Count 2; each entry: kind, raw codec, length 1, one byte.
      final byte[] twice = {2, 0, 0, 0, kind, 0, 1, 0, 0, 0, 7, kind, 0, 1, 0, 0, 0, 8};
      final byte[] two = twice.clone();
      two[11] = (byte) ((kind + 1) % RegionTable.KIND_COUNT);
      for (final int mask : new int[] {RegionTable.ALL_KINDS, RegionTable.maskOf(two[11])}) {
        assertDoesNotThrow(() -> RegionTable.read(Bytes.wrapForRead(two), mask).close());
        final var bytes = Bytes.wrapForRead(twice);
        final IllegalStateException refusal =
            assertThrows(IllegalStateException.class, () -> RegionTable.read(bytes, mask));
        assertTrue(refusal.getMessage().contains("twice"), refusal.getMessage());
      }
    }
  }

  @Test
  @DisplayName("a region kind that this version does not define is stepped over, however often it stands there")
  void unknownRegionKindsAreSteppedOver() {
    for (final byte unknown : new byte[] {RegionTable.KIND_COUNT, Byte.MAX_VALUE, -1}) {
      final byte[] table =
          {3, 0, 0, 0, unknown, 0, 1, 0, 0, 0, 7, unknown, 0, 1, 0, 0, 0, 8, RegionTable.KIND_STRING, 0, 1, 0, 0, 0, 9};
      try (final RegionTable read = RegionTable.read(Bytes.wrapForRead(table), RegionTable.ALL_KINDS)) {
        assertEquals(1, read.payload(RegionTable.KIND_STRING).byteSize());
      }
    }
  }

  @Test
  @DisplayName("an intact page of another place is refused by the record read and the column read")
  void intactPageOfAnotherPlace() {
    final Path database = create("database-true", true);
    for (final boolean columns : new boolean[] {false, true}) {
      Databases.clearGlobalCaches();
      try (final Database<JsonResourceSession> db = Databases.openJsonDatabase(database);
          final JsonResourceSession session = db.beginResourceSession(RESOURCE);
          final JsonNodeReadOnlyTrx transaction = session.beginNodeReadOnlyTrx()) {
        final StorageEngineReader reader = transaction.getStorageEngineReader();
        final PageReference reference = reader.getLeafPageReference(2, -1, IndexType.DOCUMENT);
        final PageReference other = reader.getLeafPageReference(1, -1, IndexType.DOCUMENT);
        reference.setKey(other.getKey());
        reference.copyHashFrom(other);
        final SirixIOException refusal = assertThrows(SirixIOException.class, () -> {
          if (columns) {
            reader.getRecordPageRegionsOnly(
                new IndexLogKey(IndexType.DOCUMENT, 2, -1, session.getMostRecentRevisionNumber()),
                RegionTable.ALL_KINDS, 0);
          } else {
            transaction.moveTo(2 * 1_024 + 1);
          }
        });
        assertTrue(refusal.getMessage().contains("Expected record page 2"), refusal.getMessage());
        assertTrue(refusal.getMessage().contains("record page 1"), refusal.getMessage());
        assertTrue(transaction.moveTo(1_024 + 1), "the other page stays readable where it belongs");
      }
    }
  }

  @Test
  @DisplayName("a page of another place that several revisions wrote is refused, and nothing keeps hold of it")
  void intactPageOfAnotherPlaceInSeveralFragments() {
    final Path database = create("database-true", true);
    try (final Database<JsonResourceSession> db = Databases.openJsonDatabase(database);
        final JsonResourceSession session = db.beginResourceSession(RESOURCE);
        final JsonNodeTrx writer = session.beginNodeTrx()) {
      for (int page = 1; page <= 2; page++) {
        for (long key = page * 1_024; !writer.moveTo(key) || writer.getKind() != NodeKind.OBJECT_NAMED_STRING;) {
          key++;
        }
        writer.setStringValue("changed");
      }
      writer.commit();
    }
    for (final boolean columns : new boolean[] {false, true}) {
      Databases.clearGlobalCaches();
      try (final Database<JsonResourceSession> db = Databases.openJsonDatabase(database);
          final JsonResourceSession session = db.beginResourceSession(RESOURCE);
          final JsonNodeReadOnlyTrx transaction = session.beginNodeReadOnlyTrx()) {
        final StorageEngineReader reader = transaction.getStorageEngineReader();
        final PageReference reference = reader.getLeafPageReference(2, -1, IndexType.DOCUMENT);
        final PageReference other = reader.getLeafPageReference(1, -1, IndexType.DOCUMENT);
        assertFalse(other.getPageFragments().isEmpty(), "the page must have an older fragment");
        reference.setKey(other.getKey());
        reference.copyHashFrom(other);
        reference.setPageFragments(other.getPageFragments());
        final SirixIOException refusal = assertThrows(SirixIOException.class, () -> {
          if (columns) {
            reader.getRecordPageFragmentRegions(
                new IndexLogKey(IndexType.DOCUMENT, 2, -1, session.getMostRecentRevisionNumber()),
                RegionTable.ALL_KINDS);
          } else {
            transaction.moveTo(2 * 1_024 + 1);
          }
        });
        assertTrue(refusal.getMessage().contains("Expected record page 2"), refusal.getMessage());
        final KeyValueLeafPage refused = Databases.getGlobalBufferManager().getRecordPageCache().get(reference);
        assertTrue(refused == null || refused.getGuardCount() == 0, "the refused page can still be evicted");
        assertTrue(transaction.moveTo(1_024 + 1), "the other page stays readable where it belongs");
      }
    }
  }

  private static void assertReadable(final byte[] image) {
    try (final KeyValueLeafPage page = (KeyValueLeafPage) PageKind.KEYVALUELEAFPAGE.deserializePage(CONFIGURATION,
        input(image), SerializationType.DATA)) {
      assertEquals(1, page.getPageKey());
    }
    assertEquals(1, probe(image)[0]);
    try (final RegionsOnlyPage page =
        PageKind.KEYVALUELEAFPAGE.deserializeRegionsOnlyPage(CONFIGURATION, input(image), RegionTable.ALL_KINDS, 0)) {
      assertEquals(1, page.getPageKey());
    }
  }

  private static void assertRefused(final byte[] image, final String named) {
    assertNamed(named,
        () -> PageKind.KEYVALUELEAFPAGE.deserializePage(CONFIGURATION, input(image), SerializationType.DATA));
    assertNamed(named, () -> probe(image));
    assertNamed(named, () -> PageKind.KEYVALUELEAFPAGE.deserializeRegionsOnlyPage(CONFIGURATION, input(image),
        RegionTable.ALL_KINDS, 0));
  }

  private static void assertNamed(final String named, final Executable read) {
    final SirixIOException refusal = assertThrows(SirixIOException.class, read);
    assertTrue(refusal.getMessage().contains(named), refusal.getMessage());
  }

  private static long[] probe(final byte[] image) {
    final long[] metadata = new long[6];
    PageKind.KEYVALUELEAFPAGE.probeRegionTableOffset(input(image), metadata, new long[PageLayout.BITMAP_WORDS]);
    return metadata;
  }

  private static BytesIn<?> input(final byte[] image) {
    final BytesIn<?> input = Bytes.wrapForRead(image);
    input.readByte();
    return input;
  }

  /** The stored image of document page 1. */
  private byte[] image(final boolean chunked) throws IOException {
    return image("database-" + chunked, chunked);
  }

  /** The stored image of document page 1 of a new database with this directory name. */
  private byte[] image(final String name, final boolean chunked) throws IOException {
    final Path database = create(name, chunked);
    final long position;
    try (final Database<JsonResourceSession> db = Databases.openJsonDatabase(database);
        final JsonResourceSession session = db.beginResourceSession(RESOURCE);
        final JsonNodeReadOnlyTrx transaction = session.beginNodeReadOnlyTrx()) {
      position = transaction.getStorageEngineReader().getLeafPageReference(1, -1, IndexType.DOCUMENT).getKey();
    }
    try (final FileChannel file =
        FileChannel.open(database.resolve("resources").resolve(RESOURCE).resolve("data/sirix.data"))) {
      final ByteBuffer length = ByteBuffer.allocate(Integer.BYTES).order(ByteOrder.LITTLE_ENDIAN);
      file.read(length, position);
      final ByteBuffer image = ByteBuffer.allocate(length.getInt(0));
      file.read(image, position + Integer.BYTES);
      return image.array();
    }
  }

  private static String json() {
    final StringBuilder json = new StringBuilder("[");
    for (int recordIndex = 0; recordIndex < RECORDS; recordIndex++) {
      json.append(recordIndex == 0
          ? ""
          : ",")
          .append("{\"name\":\"value ")
          .append(recordIndex % 7)
          .append("\",\"n\":")
          .append(recordIndex)
          .append('}');
    }
    return json.append(']').toString();
  }

  private Path create(final String name, final boolean chunked) {
    final Path database = temporary.resolve(name);
    final boolean previous = ChunkedBodyConfig.setEnabledForTesting(chunked);
    try {
      Databases.createJsonDatabase(new DatabaseConfiguration(database));
      try (final Database<JsonResourceSession> db = Databases.openJsonDatabase(database)) {
        db.createResource(ResourceConfiguration.newBuilder(RESOURCE).storageType(StorageType.FILE_CHANNEL).build());
        try (final JsonResourceSession session = db.beginResourceSession(RESOURCE);
            final JsonNodeTrx writer = session.beginNodeTrx()) {
          writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(json()));
        }
      }
    } finally {
      ChunkedBodyConfig.setEnabledForTesting(previous);
      Databases.clearGlobalCaches();
    }
    return database;
  }
}
