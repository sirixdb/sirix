package io.sirix.page;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.NodeReadOnlyTrx;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.cache.IndexLogKey;
import io.sirix.index.IndexType;
import io.sirix.index.path.summary.PathSummaryReader;
import io.sirix.node.Bytes;
import io.sirix.node.BytesIn;
import io.sirix.node.BytesOut;
import io.sirix.node.NodeKind;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.service.xml.shredder.XmlShredder;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.StringJoiner;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * FMT-246 for a record that is read where it stands in its page. The page goes on behind the record,
 * so a length that is too large would answer with the bytes of the DeweyID or of the next record.
 */
@Verifies("FMT-246")
final class RecordLengthsInPageConformanceTest {

  private static final String RESOURCE = "records";

  /** Values below 64 bytes, whose length takes one byte. */
  private static final String TEXT = "a value of thirty-two characters";
  private static final String FIELD = "the value of a field of an object";
  private static final BigInteger NUMBER = new BigInteger("123456789012345678901234567890");
  private static final BigDecimal DECIMAL = new BigDecimal("-98765432109876543210.123456789");

  @TempDir
  Path temporary;

  @AfterEach
  void clearCaches() {
    Databases.clearGlobalCaches();
  }

  @ParameterizedTest(name = "DeweyIDs={0}")
  @ValueSource(booleans = {false, true})
  @DisplayName("a page with a JSON record whose value ends behind the record is refused")
  void jsonValues(final boolean deweyIds) {
    final Path database = createJson(deweyIds);
    try (final Database<JsonResourceSession> db = Databases.openJsonDatabase(database);
        final JsonResourceSession session = db.beginResourceSession(RESOURCE);
        final JsonNodeReadOnlyTrx transaction = session.beginNodeReadOnlyTrx()) {
      final KeyValueLeafPage page = page(transaction, IndexType.DOCUMENT);

      final long text = find(transaction, NodeKind.STRING_VALUE, 0);
      new Length(page, text, TEXT.getBytes(StandardCharsets.UTF_8), true).refuseEach("value");
      assertEquals(TEXT, value(transaction, text));

      final long field = find(transaction, NodeKind.OBJECT_NAMED_STRING, 0);
      // Written, this value is in a column, and the reader of the column refuses another width in its own words.
      new Length(page, field, FIELD.getBytes(StandardCharsets.UTF_8), true).refuseEach("value", "");
      assertEquals(FIELD, value(transaction, field));

      final long number = find(transaction, NodeKind.NUMBER_VALUE, 0);
      new Length(page, number, NUMBER.toByteArray(), false).refuseEach("number");
      assertEquals(NUMBER, number(transaction, number));

      final long decimal = find(transaction, NodeKind.OBJECT_NAMED_NUMBER, 0);
      new Length(page, decimal, DECIMAL.unscaledValue().toByteArray(), false).refuseEach("number");
      assertEquals(DECIMAL, number(transaction, decimal));
    }
  }

  @ParameterizedTest(name = "DeweyIDs={0}")
  @ValueSource(booleans = {false, true})
  @DisplayName("a page with an XML record whose value or list ends behind the record is refused")
  void xmlValues(final boolean deweyIds) {
    final Path database = createXml(deweyIds);
    try (final Database<XmlResourceSession> db = Databases.openXmlDatabase(database);
        final XmlResourceSession session = db.beginResourceSession(RESOURCE);
        final XmlNodeReadOnlyTrx transaction = session.beginNodeReadOnlyTrx()) {
      final KeyValueLeafPage page = page(transaction, IndexType.DOCUMENT);
      int values = 0;
      for (long key = 1; transaction.moveTo(key); key++) {
        final long node = key;
        final NodeKind kind = transaction.getKind();
        if (kind == NodeKind.TEXT || kind == NodeKind.COMMENT || kind == NodeKind.PROCESSING_INSTRUCTION
            || kind == NodeKind.ATTRIBUTE) {
          values++;
          final byte[] stored = transaction.getValue().getBytes(StandardCharsets.UTF_8);
          new Length(page, node, stored, true).refuseEach("value");
          assertArrayEquals(stored, value(transaction, node).getBytes(StandardCharsets.UTF_8));
        }
      }
      assertEquals(5, values);

      // An element: one attribute and one namespace, each with one key of one byte: 2, a, 2, n.
      final long element = 1;
      final long end = recordEnd(page, element);
      new Length(page, element, end - 4, end, true).refuseEach("attributes");
      new Length(page, element, end - 2, end, true).refuseEach("namespaces");
      assertEquals(FIELD, firstAttribute(transaction, element));
      assertEquals("urn:test", firstNamespace(transaction, element));
    }
  }

  @Test
  @DisplayName("a chunk with such a record is refused at every read, and the other chunks stay readable")
  void oneChunkOfAPage() {
    final StringJoiner json = new StringJoiner(",", "[", "]");
    for (int index = 0; index < 1_000; index++) {
      json.add("\"" + TEXT + "\"");
    }
    final Path database = createJson(json.toString(), false);
    try (final Database<JsonResourceSession> db = Databases.openJsonDatabase(database);
        final JsonResourceSession session = db.beginResourceSession(RESOURCE);
        final JsonNodeReadOnlyTrx transaction = session.beginNodeReadOnlyTrx()) {
      final KeyValueLeafPage page = page(transaction, IndexType.DOCUMENT);
      final int last = 1_001;
      final int first = 2;
      final byte[] text = TEXT.getBytes(StandardCharsets.UTF_8);
      page.getSlottedPage().set(ValueLayout.JAVA_BYTE, indexOf(page, last, text) - 1, signed(text.length + 1));
      final byte[] image = write(page, true);
      try (final KeyValueLeafPage read = readLazily(image, configuration(false))) {
        assertArrayEquals(text, read.readStringValueBytes(first));
        for (int time = 0; time < 2; time++) {
          assertRefused("record " + last, () -> read.readStringValueBytes(last));
        }
        assertRefused("record " + last, read::ensureAllChunks);
        assertArrayEquals(text, read.readStringValueBytes(first));
      }
    }
  }

  @Test
  @DisplayName("a page with more offset tables than templates is refused for such a record as well")
  void recordsWithoutTemplates() {
    final int records = 300;
    final StringJoiner json = new StringJoiner(",", "[", "]");
    for (int index = 0; index < records; index++) {
      json.add("\"" + TEXT + "\"");
    }
    final Path database = createJson(json.toString(), false);
    try (final Database<JsonResourceSession> db = Databases.openJsonDatabase(database);
        final JsonResourceSession session = db.beginResourceSession(RESOURCE);
        final JsonNodeReadOnlyTrx transaction = session.beginNodeReadOnlyTrx()) {
      final KeyValueLeafPage page = page(transaction, IndexType.DOCUMENT);
      // The fields in front of the value begin somewhere else in each record. Nothing here reads them.
      for (int index = 0; index < records; index++) {
        final long offsets = recordBase(page, 2 + index) + 1;
        for (int field = 1, rest = index; field <= 4; field++, rest /= 5) {
          page.getSlottedPage().set(ValueLayout.JAVA_BYTE, offsets + field, (byte) (rest % 5));
        }
      }
      final byte[] text = TEXT.getBytes(StandardCharsets.UTF_8);
      try (final KeyValueLeafPage read = readLazily(write(page, false), configuration(false))) {
        assertArrayEquals(text, read.readStringValueBytes(1 + records));
      }
      for (final int record : new int[] {2, 150, 1 + records}) {
        final long length = indexOf(page, record, text) - 1;
        page.getSlottedPage().set(ValueLayout.JAVA_BYTE, length, signed(text.length + 1));
        final byte[] image = write(page, false);
        assertRefused("record " + record, () -> readAll(image, configuration(false), false));
        page.getSlottedPage().set(ValueLayout.JAVA_BYTE, length, signed(text.length));
      }
    }
  }

  @Test
  @DisplayName("a page with a side image whose value ends behind the image is refused")
  void sideSlotValue() {
    final Path database = createJson(false);
    try (final Database<JsonResourceSession> db = Databases.openJsonDatabase(database);
        final JsonResourceSession session = db.beginResourceSession(RESOURCE);
        final JsonNodeReadOnlyTrx transaction = session.beginNodeReadOnlyTrx()) {
      final KeyValueLeafPage page = page(transaction, IndexType.DOCUMENT);
      final int slot = (int) find(transaction, NodeKind.OBJECT_NAMED_STRING, 0);
      final byte[] stored = FIELD.getBytes(StandardCharsets.UTF_8);
      final long base = recordBase(page, slot);
      final byte[] image = page.getSlottedPage()
                               .asSlice(base, recordEnd(page, slot) - base)
                               .toArray(ValueLayout.JAVA_BYTE);
      final int length = image.length - stored.length - 1;
      final int free = 1_000;
      for (int side = free; side < free + 2; side++) {
        final PageReference value = new PageReference();
        value.setKey(4_096L);
        page.setPageReference(side, value);
      }
      publish(page, free, image);
      publish(page, free + 1, image);
      readAll(write(page, false), configuration(false), false);
      for (final int wrong : new int[] {stored.length + 1, 63, -1}) {
        final byte[] changed = image.clone();
        changed[length] = signed(wrong);
        // Another image stands behind it in the same storage.
        publish(page, free, changed);
        publish(page, free + 1, image);
        final byte[] written = write(page, false);
        assertRefused("value", () -> readAll(written, configuration(false), false));
      }
    }
  }

  @Test
  @DisplayName("the refusal of a side image names its record, also on a page behind the first")
  void sideSlotOfTheSecondPage() {
    final StringJoiner json = new StringJoiner(",", "[", "]");
    for (int index = 0; index < 1_100; index++) {
      json.add("\"" + TEXT + "\"");
    }
    json.add("{\"name\":\"" + FIELD + "\"}");
    final Path database = createJson(json.toString(), false);
    try (final Database<JsonResourceSession> db = Databases.openJsonDatabase(database);
        final JsonResourceSession session = db.beginResourceSession(RESOURCE);
        final JsonNodeReadOnlyTrx transaction = session.beginNodeReadOnlyTrx()) {
      final KeyValueLeafPage page = page(transaction, IndexType.DOCUMENT, 1);
      final int slot = (int) find(transaction, NodeKind.OBJECT_NAMED_STRING, 0) - 1_024;
      final long base = recordBase(page, slot);
      final byte[] image = page.getSlottedPage()
                               .asSlice(base, recordEnd(page, slot) - base)
                               .toArray(ValueLayout.JAVA_BYTE);
      image[image.length - FIELD.length() - 1] = signed(FIELD.length() + 1);
      final int free = 1_000;
      final PageReference value = new PageReference();
      value.setKey(4_096L);
      page.setPageReference(1_024 + free, value);
      page.publishSideSlot(free, page.prepareSideSlot(NodeKind.OBJECT_NAMED_STRING.getId(), image, image.length));
      final byte[] written = write(page, false);
      assertRefused("Corrupt record 2024 of page 1: 34 as the size of its value, with 33 bytes left",
          () -> readAll(written, configuration(false), false));
    }
  }

  @Test
  @DisplayName("the largest path number has room in the tree of the path summary")
  void largestPathNumber() {
    final Path database = createJson(false);
    try (final Database<JsonResourceSession> db = Databases.openJsonDatabase(database);
        final JsonResourceSession session = db.beginResourceSession(RESOURCE);
        final JsonNodeReadOnlyTrx transaction = session.beginNodeReadOnlyTrx()) {
      final StorageEngineReader reader = transaction.getStorageEngineReader();
      final PathSummaryPage summary = reader.getPathSummaryPage(reader.getActualRevisionRootPage());
      final long largest = summary.getMaxNodeKey(0);
      assertEquals(0, summary.getCurrentMaxLevelOfIndirectPages(0));
      for (final long wrong : new long[] {1_024, Integer.MAX_VALUE, 1L << 31, (1L << 32) + largest, 1L << 62}) {
        summary.setMaxNodeKey(0, wrong);
        clearSummaries(reader);
        assertRefused("largest path number", () -> PathSummaryReader.getInstance(reader, session));
      }
      // The last number that a tree without levels has room for.
      summary.setMaxNodeKey(0, 1_023);
      clearSummaries(reader);
      assertNotNull(PathSummaryReader.getInstance(reader, session));
      summary.setMaxNodeKey(0, largest);
    }
  }

  @Test
  @DisplayName("the level of a path is from 1 to the largest path number")
  void levelOfAPath() {
    final Path database = createJson(false);
    for (final int wrong : new int[] {1_000, Integer.MAX_VALUE, 0, -1, Integer.MIN_VALUE}) {
      Databases.clearGlobalCaches();
      try (final Database<JsonResourceSession> db = Databases.openJsonDatabase(database);
          final JsonResourceSession session = db.beginResourceSession(RESOURCE);
          final JsonNodeReadOnlyTrx transaction = session.beginNodeReadOnlyTrx()) {
        final KeyValueLeafPage page = page(transaction, IndexType.PATH_SUMMARY);
        // The path "name" below the array; without statistics its level is the last field.
        final int path = 2;
        page.getSlottedPage()
            .set(ValueLayout.JAVA_INT_UNALIGNED, recordEnd(page, path) - Integer.BYTES, wrong);
        clearSummaries(transaction.getStorageEngineReader());
        final PathSummaryReader summary = PathSummaryReader.getInstance(transaction.getStorageEngineReader(), session);
        assertTrue(summary.moveTo(path));
        assertRefused("level", summary::getPath);
      }
    }
  }

  @Test
  @DisplayName("a path whose level is the largest path number is read")
  void deepestPath() {
    final Path database = createJson("{\"a\":{\"b\":{\"c\":1}}}", false);
    try (final Database<JsonResourceSession> db = Databases.openJsonDatabase(database);
        final JsonResourceSession session = db.beginResourceSession(RESOURCE);
        final JsonNodeReadOnlyTrx transaction = session.beginNodeReadOnlyTrx()) {
      final StorageEngineReader reader = transaction.getStorageEngineReader();
      clearSummaries(reader);
      final PathSummaryReader summary = PathSummaryReader.getInstance(reader, session);
      assertEquals(3, summary.getMaxNodeKey());
      assertTrue(summary.moveTo(3));
      assertEquals(3, summary.getLevel());
      assertEquals("/a/b/c", summary.getPath().toString());
      // And the least deep one.
      assertTrue(summary.moveTo(1));
      assertEquals(1, summary.getLevel());
      assertEquals("/a", summary.getPath().toString());
    }
  }

  private static void clearSummaries(final StorageEngineReader reader) {
    reader.getBufferManager().getPathSummaryCache().clear();
  }

  private static void publish(final KeyValueLeafPage page, final int slot, final byte[] image) {
    page.publishSideSlot(slot, page.prepareSideSlot(NodeKind.OBJECT_NAMED_STRING.getId(), image, image.length));
  }

  private static byte signed(final int number) {
    return (byte) (number << 1 ^ number >> 31);
  }

  /** The place of the length of a value in the memory of a page. */
  private static final class Length {
    private final KeyValueLeafPage page;
    private final MemorySegment memory;
    private final long position;
    private final long recordEnd;
    private final boolean signed;

    Length(final KeyValueLeafPage page, final long key, final byte[] value, final boolean signed) {
      this(page, key, indexOf(page, key, value) - 1, recordEnd(page, key), signed);
    }

    Length(final KeyValueLeafPage page, final long key, final long position, final long recordEnd,
        final boolean signed) {
      this.page = page;
      this.memory = page.getSlottedPage();
      this.position = position;
      this.recordEnd = recordEnd;
      this.signed = signed;
      assertTrue(position > recordBase(page, key) && position < recordEnd);
    }

    /** One more than remains of the record, the largest of one byte, and a negative length. */
    void refuseEach(final String field) {
      refuseEach(field, field);
    }

    void refuseEach(final String field, final String written) {
      final byte right = memory.get(ValueLayout.JAVA_BYTE, position);
      try {
        final int remaining = (int) (recordEnd - position - 1);
        final byte[] wrong = signed
            ? new byte[] {signed(remaining + 1), signed(63), signed(-1), signed(-64)}
            : new byte[] {(byte) (remaining + 1), 127};
        for (final byte length : wrong) {
          memory.set(ValueLayout.JAVA_BYTE, position, length);
          assertRefused(field, () -> StoredRecordLengths.requireInPage(memory, page.getPageKey()));
          for (final boolean chunked : new boolean[] {false, true}) {
            final byte[] image = write(page, chunked);
            assertRefused(written, () -> readAll(image, configuration(PageLayout.areDeweyIDsStored(memory)), chunked));
          }
        }
      } finally {
        memory.set(ValueLayout.JAVA_BYTE, position, right);
      }
    }
  }

  /** The page as it is stored, with the bytes that its records have now. */
  private static byte[] write(final KeyValueLeafPage page, final boolean chunked) {
    final boolean previous = ChunkedBodyConfig.setEnabledForTesting(chunked);
    try {
      final BytesOut<?> sink = Bytes.elasticOffHeapByteBuffer();
      page.setBytes(null);
      final ResourceConfiguration configuration = configuration(PageLayout.areDeweyIDsStored(page.getSlottedPage()));
      PageKind.KEYVALUELEAFPAGE.serializePage(configuration, sink, page, SerializationType.DATA);
      return sink.toByteArray();
    } finally {
      ChunkedBodyConfig.setEnabledForTesting(previous);
    }
  }

  private static KeyValueLeafPage read(final byte[] image, final ResourceConfiguration configuration) {
    final BytesIn<?> input = Bytes.wrapForRead(image);
    input.readByte();
    return (KeyValueLeafPage) PageKind.KEYVALUELEAFPAGE.deserializePage(configuration, input, SerializationType.DATA);
  }

  private static KeyValueLeafPage readLazily(final byte[] image, final ResourceConfiguration configuration) {
    final BytesIn<?> input = Bytes.wrapForRead(image);
    input.readByte();
    return (KeyValueLeafPage) PageKind.KEYVALUELEAFPAGE.deserializePageLazily(configuration, input,
        SerializationType.DATA, null);
  }

  private static void readAll(final byte[] image, final ResourceConfiguration configuration,
      final boolean lazily) {
    try (final KeyValueLeafPage page = lazily
        ? readLazily(image, configuration)
        : read(image, configuration)) {
      page.ensureAllChunks();
    }
  }

  private static void assertRefused(final String field, final Executable read) {
    final RuntimeException refusal = assertThrows(RuntimeException.class, read);
    assertTrue(refusal.getMessage().contains(field), refusal.getMessage());
  }

  private static long recordBase(final KeyValueLeafPage page, final long key) {
    return PageLayout.heapAbsoluteOffset(PageLayout.getDirHeapOffset(page.getSlottedPage(), (int) key));
  }

  /** The record ends in front of its DeweyID and the two bytes with the length of that. */
  private static long recordEnd(final KeyValueLeafPage page, final long key) {
    final MemorySegment memory = page.getSlottedPage();
    final long end = recordBase(page, key) + PageLayout.getDirDataLength(memory, (int) key);
    return PageLayout.areDeweyIDsStored(memory)
        ? end - 2 - Short.toUnsignedInt(memory.get(ValueLayout.JAVA_SHORT_UNALIGNED, end - 2))
        : end;
  }

  private static long indexOf(final KeyValueLeafPage page, final long key, final byte[] part) {
    final long base = recordBase(page, key);
    final byte[] record = page.getSlottedPage().asSlice(base, recordEnd(page, key) - base).toArray(
        ValueLayout.JAVA_BYTE);
    for (int start = record.length - part.length; start > 0; start--) {
      if (Arrays.equals(record, start, start + part.length, part, 0, part.length)) {
        return base + start;
      }
    }
    throw new AssertionError("the record does not hold the bytes");
  }

  private static KeyValueLeafPage page(final NodeReadOnlyTrx transaction, final IndexType type) {
    return page(transaction, type, 0);
  }

  private static KeyValueLeafPage page(final NodeReadOnlyTrx transaction, final IndexType type, final long pageKey) {
    final StorageEngineReader reader = transaction.getStorageEngineReader();
    return (KeyValueLeafPage) reader.getRecordPage(new IndexLogKey(type, pageKey, 0, reader.getRevisionNumber())).page();
  }

  private static long find(final JsonNodeReadOnlyTrx transaction, final NodeKind kind, final long after) {
    for (long key = after + 1; transaction.moveTo(key); key++) {
      if (transaction.getKind() == kind) {
        return key;
      }
    }
    throw new AssertionError("no " + kind);
  }

  private static String value(final NodeReadOnlyTrx transaction, final long key) {
    moveAfresh(transaction, key);
    return transaction.getValue();
  }

  private static Number number(final JsonNodeReadOnlyTrx transaction, final long key) {
    moveAfresh(transaction, key);
    return transaction.getNumberValue();
  }

  private static String firstAttribute(final XmlNodeReadOnlyTrx transaction, final long element) {
    moveAfresh(transaction, element);
    transaction.moveToAttribute(0);
    return transaction.getValue();
  }

  private static String firstNamespace(final XmlNodeReadOnlyTrx transaction, final long element) {
    moveAfresh(transaction, element);
    transaction.moveToNamespace(0);
    return transaction.getName().getNamespaceURI();
  }

  /** Another record in between, so that nothing read before is answered again. */
  private static void moveAfresh(final NodeReadOnlyTrx transaction, final long key) {
    transaction.moveTo(0);
    transaction.moveTo(key);
  }

  private Path createJson(final boolean deweyIds) {
    return createJson(
        "[\"" + TEXT + "\",{\"name\":\"" + FIELD + "\",\"n\":" + DECIMAL + "}," + NUMBER + ",\"" + TEXT + "\"]", deweyIds);
  }

  private Path createJson(final String json, final boolean deweyIds) {
    final Path database = temporary.resolve("json");
    Databases.createJsonDatabase(new DatabaseConfiguration(database));
    try (final Database<JsonResourceSession> db = Databases.openJsonDatabase(database)) {
      db.createResource(configuration(deweyIds));
      try (final JsonResourceSession session = db.beginResourceSession(RESOURCE);
          final JsonNodeTrx writer = session.beginNodeTrx()) {
        writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(json));
      }
    }
    Databases.clearGlobalCaches();
    return database;
  }

  private Path createXml(final boolean deweyIds) {
    final Path database = temporary.resolve("xml");
    Databases.createXmlDatabase(new DatabaseConfiguration(database));
    try (final Database<XmlResourceSession> db = Databases.openXmlDatabase(database)) {
      db.createResource(configuration(deweyIds));
      try (final XmlResourceSession session = db.beginResourceSession(RESOURCE);
          final XmlNodeTrx writer = session.beginNodeTrx()) {
        writer.insertSubtreeAsFirstChild(XmlShredder.createStringReader("<p:e xmlns:p=\"urn:test\" a=\"" + FIELD
            + "\">" + TEXT + "<!--the text of a comment--><?target the text of an instruction?>" + "<b/>last text</p:e>"));
      }
    }
    Databases.clearGlobalCaches();
    return database;
  }

  private static ResourceConfiguration configuration(final boolean deweyIds) {
    return ResourceConfiguration.newBuilder(RESOURCE)
                                .useDeweyIDs(deweyIds)
                                .buildPathSummary(true)
                                .build();
  }
}
