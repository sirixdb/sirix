package io.sirix.page;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.json.objectvalue.StringValue;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.budget.ZeroAllocationBudget;
import io.sirix.cache.IndexLogKey;
import io.sirix.index.IndexType;
import io.sirix.node.NodeKind;
import io.sirix.node.json.ObjectNamedStringNode;
import io.sirix.node.json.StringNode;
import io.sirix.settings.StringCompressionType;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import io.sirix.utils.FSSTCompressor;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * VER-301: compressing the strings of a page while it is written changes neither a value nor a
 * DeweyID. The compressed copies are appended to the page, so a page more than half full of raw
 * strings has no room for all of them.
 */
@Verifies("VER-301")
final class StringCompressionKeepsRecordsTest {

  private static final String RESOURCE = "compressed-strings";
  private static final String[] WORDS =
      "the quick brown fox jumps over the lazy dog while seven wizards calmly judge my boxed sphinx".split(" ");
  private static final int LENGTH = 200;

  /** One page, and nearly full while its strings are raw. */
  private static final int STRINGS = 1_000;

  @TempDir
  Path directory;

  @AfterEach
  void clearCaches() {
    Databases.clearGlobalCaches();
  }

  private record Stored(long key, String value, String deweyId) {
  }

  static Stream<Arguments> typesAndForms() {
    return Stream.of(VersioningType.values())
                 .flatMap(type -> Stream.of(Arguments.of(type, false, false), Arguments.of(type, false, true),
                     Arguments.of(type, true, false), Arguments.of(type, true, true)));
  }

  @ParameterizedTest(name = "{0}, member strings {1}, DeweyIDs {2}: every string is kept")
  @MethodSource("typesAndForms")
  void everyStringAndItsDeweyIdAreKept(final VersioningType type, final boolean members, final boolean deweyIds) {
    final Path path = directory.resolve("strings");
    final Random random = new Random(1);
    final List<List<Stored>> revisions = new ArrayList<>();
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (final var database = Databases.openJsonDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder(RESOURCE)
                                                   .versioningApproach(type)
                                                   .stringCompressionType(StringCompressionType.FSST)
                                                   .useDeweyIDs(deweyIds)
                                                   .storeDiffs(false)
                                                   .build());
      try (final var session = database.beginResourceSession(RESOURCE); final var writer = session.beginNodeTrx()) {
        final long parent = members
            ? writer.insertObjectAsFirstChild().getNodeKey()
            : writer.insertArrayAsFirstChild().getNodeKey();
        final List<Stored> inserted = new ArrayList<>();
        for (int i = 0; i < STRINGS; i++) {
          final String value = text(random);
          assertTrue(writer.moveTo(parent));
          final long key = members
              ? writer.insertObjectRecordAsFirstChild("m" + i, new StringValue(value)).getNodeKey()
              : writer.insertStringValueAsFirstChild(value).getNodeKey();
          assertTrue(writer.moveTo(key));
          inserted.add(new Stored(key, value, deweyId(writer)));
        }
        writer.commit();
        revisions.add(inserted);

        final List<Stored> changed = new ArrayList<>();
        for (final Stored string : inserted) {
          final String value = text(random);
          assertTrue(writer.moveTo(string.key()));
          writer.setStringValue(value);
          changed.add(new Stored(string.key(), value, string.deweyId()));
        }
        writer.commit();
        revisions.add(changed);
      }
    }

    Databases.clearGlobalCaches();
    try (final var database = Databases.openJsonDatabase(path);
        final var session = database.beginResourceSession(RESOURCE)) {
      for (int revision = 1; revision <= revisions.size(); revision++) {
        try (final var reader = session.beginNodeReadOnlyTrx(revision)) {
          final List<Stored> read = new ArrayList<>();
          for (final Stored string : revisions.get(revision - 1)) {
            read.add(reader.moveTo(string.key())
                ? new Stored(string.key(), reader.getValue(), deweyId(reader))
                : new Stored(string.key(), "missing", "missing"));
          }
          assertEquals(revisions.get(revision - 1), read, "revision " + revision);
          if (type == VersioningType.FULL) {
            assertCompressed(reader, revision);
          }
        }
      }
    }
  }

  /**
   * A rename starts from the record the cursor reads, compressed against the table of the page it was
   * stored in. The page written is merged from several fragments and has no table of its own.
   */
  @ParameterizedTest(name = "{0}: a renamed member keeps its string")
  @EnumSource(VersioningType.class)
  void aRenamedMemberKeepsItsString(final VersioningType type) {
    final Path path = directory.resolve("renamed");
    final Random random = new Random(1);
    final List<Long> keys = new ArrayList<>();
    final List<String> values = new ArrayList<>();
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (final var database = Databases.openJsonDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder(RESOURCE)
                                                   .versioningApproach(type)
                                                   .stringCompressionType(StringCompressionType.FSST)
                                                   .storeDiffs(false)
                                                   .build());
      try (final var session = database.beginResourceSession(RESOURCE); final var writer = session.beginNodeTrx()) {
        final long parent = writer.insertObjectAsFirstChild().getNodeKey();
        for (int i = 0; i < FSSTCompressor.MIN_SAMPLES_FOR_TABLE; i++) {
          assertTrue(writer.moveTo(parent));
          values.add(text(random));
          keys.add(writer.insertObjectRecordAsFirstChild("m" + i, new StringValue(values.getLast())).getNodeKey());
        }
        writer.commit();
        for (int i = 0; i < 4; i++) {
          assertTrue(writer.moveTo(keys.get(i)));
          writer.setObjectKeyName("renamed" + i);
          assertEquals(values.get(i), writer.getValue(), "in the transaction that renames it");
          writer.commit();
        }
      }
    }

    Databases.clearGlobalCaches();
    try (final var database = Databases.openJsonDatabase(path);
        final var session = database.beginResourceSession(RESOURCE);
        final var reader = session.beginNodeReadOnlyTrx()) {
      final List<String> read = new ArrayList<>();
      for (final long key : keys) {
        assertTrue(reader.moveTo(key));
        read.add(reader.getValue());
      }
      assertEquals(values, read);
      assertTrue(reader.moveTo(keys.getFirst()));
      assertEquals("renamed0", reader.getName().getLocalName());
    }
  }

  /**
   * The copy is appended, so a string is compressed as long as the page has room for the copy with
   * its DeweyID, and stays as it is with one byte less.
   */
  @ParameterizedTest(name = "member string {0}, {1} spare bytes: compressed {2}")
  @CsvSource({"false, 0, true", "false, -1, false", "true, 0, true", "true, -1, false"})
  void aStringIsCompressedAsLongAsItsCopyFits(final boolean member, final int spareBytes, final boolean compressed) {
    final var config = ResourceConfiguration.newBuilder(RESOURCE).useDeweyIDs(true).build();
    final Random random = new Random(1);
    final List<byte[]> samples = new ArrayList<>();
    for (int i = 0; i < FSSTCompressor.MIN_SAMPLES_FOR_TABLE; i++) {
      samples.add(text(random).getBytes(StandardCharsets.UTF_8));
    }
    final byte[] table = FSSTCompressor.buildSymbolTable(samples);
    final byte[] raw = samples.getFirst();
    final byte[] deweyId = {1, 7, 4};
    final byte[] copy = FSSTCompressor.encode(raw, table);
    final byte[] record = record(member, raw, false);
    final int copyBytes = estimatedSize(member, copy) + deweyId.length + PageLayout.DEWEY_ID_TRAILER_SIZE;

    final var page = new KeyValueLeafPage(0, IndexType.DOCUMENT, config, 1, null, null, false);
    try {
      page.setSlotWithNodeKind(MemorySegment.ofArray(record), 0, kind(member).getId());
      page.setDeweyId(deweyId, 0);
      fillUntil(page, copyBytes + spareBytes);
      page.setFsstSymbolTable(table);

      page.compressStringValues();

      assertArrayEquals(compressed
          ? record(member, copy, true)
          : record, page.getSlotAsByteArray(0));
      assertArrayEquals(deweyId, page.getDeweyIdAsByteArray(0));
      assertNull(page.getRecord(0), "the record stays in its slot");
    } finally {
      page.close();
    }
  }

  /**
   * A string the page has not placed yet is compressed if its record then fits into a page. A longer
   * one is stored outside the page, where no symbol table can be relied on, and stays as it is.
   */
  @ParameterizedTest(name = "member string {0}, {1} bytes over the longest record: compressed {2}")
  @CsvSource({"false, 0, true", "false, 1, false", "true, 0, true", "true, 1, false"})
  void aStringIsCompressedOnlyIfItsRecordThenFitsThePage(final boolean member, final int bytesOver,
      final boolean compressed) {
    final Random random = new Random(1);
    final List<byte[]> samples = new ArrayList<>();
    for (int i = 0; i < FSSTCompressor.MIN_SAMPLES_FOR_TABLE; i++) {
      samples.add(text(random).getBytes(StandardCharsets.UTF_8));
    }
    final byte[] table = FSSTCompressor.buildSymbolTable(samples);
    final byte[] raw = compressibleTo(table, PageConstants.MAX_RECORD_SIZE + bytesOver, member, random);
    final var config = ResourceConfiguration.newBuilder(RESOURCE).build();

    final var page = new KeyValueLeafPage(0, IndexType.DOCUMENT, config, 1, null, null, false);
    try {
      page.setFsstSymbolTable(table);
      if (member) {
        final var node = new ObjectNamedStringNode(0L, null);
        node.setRawValue(raw);
        page.setRecord(node);
      } else {
        final var node = new StringNode(0L, null);
        node.setRawValue(raw);
        page.setRecord(node);
      }

      page.compressStringValues();

      final byte[] kept = page.getRecord(0) instanceof StringNode string
          ? string.getRawValueWithoutDecompression()
          : ((ObjectNamedStringNode) page.getRecord(0)).getRawValueWithoutDecompression();
      assertArrayEquals(compressed
          ? FSSTCompressor.encode(raw, table)
          : raw, kept);
    } finally {
      page.close();
    }
  }

  /**
   * A string that is already compressed is left as it is, and then its DeweyID is not copied either:
   * a page with DeweyIDs allocates less than one object per string more than the same page without
   * them.
   */
  @ParameterizedTest(name = "member strings {0}: a string left alone costs no copy of its DeweyID")
  @ValueSource(booleans = {false, true})
  void aStringLeftAloneCostsNoCopyOfItsDeweyId(final boolean member) {
    final int strings = 200;
    final long smallestObject = 16;
    final long without = bytesOfAPassThatRewritesNothing(member, false, strings);
    final long with = bytesOfAPassThatRewritesNothing(member, true, strings);
    assertTrue(with - without < strings * smallestObject, () -> "with DeweyIDs " + with + " bytes, without " + without);
  }

  /** The least of several passes, so that costs the JVM pays once do not count. */
  private static long bytesOfAPassThatRewritesNothing(final boolean member, final boolean deweyIds, final int strings) {
    final Random random = new Random(1);
    final List<byte[]> values = new ArrayList<>(strings);
    for (int i = 0; i < strings; i++) {
      values.add(text(random).getBytes(StandardCharsets.UTF_8));
    }
    final byte[] table = FSSTCompressor.buildSymbolTable(values);
    final var config = ResourceConfiguration.newBuilder(RESOURCE).useDeweyIDs(deweyIds).build();
    final var page = new KeyValueLeafPage(0, IndexType.DOCUMENT, config, 1, null, null, false);
    try {
      for (int slot = 0; slot < strings; slot++) {
        page.setSlotWithNodeKind(MemorySegment.ofArray(record(member, values.get(slot), false)), slot,
            kind(member).getId());
        if (deweyIds) {
          page.setDeweyId(new byte[] {1, 7, 4}, slot);
        }
      }
      page.setFsstSymbolTable(table);
      page.compressStringValues();
      for (int slot = 0; slot < strings; slot++) {
        assertArrayEquals(record(member, FSSTCompressor.encode(values.get(slot), table), true),
            page.getSlotAsByteArray(slot), "the first pass compresses every string");
      }

      final var counter = ZeroAllocationBudget.counter();
      final long thread = Thread.currentThread().threadId();
      long least = Long.MAX_VALUE;
      for (int pass = 0; pass < 50; pass++) {
        final long before = counter.getThreadAllocatedBytes(thread);
        page.compressStringValues();
        least = Math.min(least, counter.getThreadAllocatedBytes(thread) - before);
      }
      return least;
    } finally {
      page.close();
    }
  }

  /** A text whose record takes exactly {@code recordBytes} once the text is compressed. */
  private static byte[] compressibleTo(final byte[] table, final int recordBytes, final boolean member,
      final Random random) {
    for (int attempt = 0; attempt < 100; attempt++) {
      final var text = new StringBuilder();
      while (text.length() < 10 * PageConstants.MAX_RECORD_SIZE) {
        text.append(text(random));
      }
      for (int length = text.length(); length > recordBytes; length--) {
        final byte[] raw = text.substring(0, length).getBytes(StandardCharsets.UTF_8);
        final int size = estimatedSize(member, raw) - raw.length + FSSTCompressor.encode(raw, table).length;
        if (size == recordBytes) {
          return raw;
        }
        if (size < recordBytes) {
          break;
        }
      }
    }
    throw new AssertionError("no text compresses to a record of " + recordBytes + " bytes");
  }

  /** Adds records of another kind until exactly {@code freeBytes} are left for a new one. */
  private static void fillUntil(final KeyValueLeafPage page, final int freeBytes) {
    final int longest = PageConstants.MAX_RECORD_SIZE;
    int slot = 1;
    for (int surplus = surplus(page, freeBytes); surplus > 0; surplus = surplus(page, freeBytes)) {
      // Never leaves a rest too short for a record of its own.
      final int total = surplus > longest && surplus < 2 * longest
          ? surplus / 2
          : Math.min(surplus, longest);
      page.setSlotWithNodeKind(MemorySegment.ofArray(new byte[total - PageLayout.DEWEY_ID_TRAILER_SIZE]), slot++,
          NodeKind.BOOLEAN_VALUE.getId());
    }
    assertEquals(0, surplus(page, freeBytes));
  }

  private static int surplus(final KeyValueLeafPage page, final int freeBytes) {
    return KeyValueLeafPage.MAX_SLOTTED_PAGE_CAPACITY - PageLayout.HEAP_START
        - PageLayout.getHeapEnd(page.getSlottedPage()) - freeBytes;
  }

  private static NodeKind kind(final boolean member) {
    return member
        ? NodeKind.OBJECT_NAMED_STRING
        : NodeKind.STRING_VALUE;
  }

  private static byte[] record(final boolean member, final byte[] value, final boolean compressed) {
    final MemorySegment scratch = MemorySegment.ofArray(new byte[1_024]);
    final int length = member
        ? ObjectNamedStringNode.writeNewRecord(scratch, 0L, new int[NodeFieldLayout.OBJECT_NAMED_STRING_FIELD_COUNT],
            0L, 0L, 0L, 0L, 7, 1L, 1, 1, 0L, value, compressed)
        : StringNode.writeNewRecord(scratch, 0L, new int[NodeFieldLayout.STRING_VALUE_FIELD_COUNT], 0L, 0L, 0L, 0L, 1,
            1, value, compressed);
    return scratch.asSlice(0L, length).toArray(ValueLayout.JAVA_BYTE);
  }

  /**
   * What the page reserves for a record of this value: an upper bound, whatever its other fields are.
   */
  private static int estimatedSize(final boolean member, final byte[] value) {
    if (member) {
      final var node = new ObjectNamedStringNode(0L, null);
      node.setRawValue(value);
      return node.estimateSerializedSize();
    }
    final var node = new StringNode(0L, null);
    node.setRawValue(value);
    return node.estimateSerializedSize();
  }

  /**
   * Without a symbol table no string was compressed, and the test would prove nothing. Only a page
   * read from one fragment keeps its table; the other types compress the same strings.
   */
  private static void assertCompressed(final JsonNodeReadOnlyTrx reader, final int revision) {
    final var page = (KeyValueLeafPage) reader.getStorageEngineReader()
                                              .getRecordPage(new IndexLogKey(IndexType.DOCUMENT, 0, -1, revision))
                                              .page();
    assertNotEquals(KeyValueLeafPage.NO_FSST_SYMBOL_TABLE_ID, page.getFsstSymbolTableId());
  }

  private static String deweyId(final JsonNodeReadOnlyTrx cursor) {
    return String.valueOf(cursor.getDeweyID());
  }

  private static String text(final Random random) {
    final var text = new StringBuilder(LENGTH + 10);
    while (text.length() < LENGTH) {
      text.append(WORDS[random.nextInt(WORDS.length)]).append(' ');
    }
    return text.toString();
  }
}
