package io.sirix.format;

import io.sirix.JsonTestHelper;
import io.sirix.BinaryEncodingVersion;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.StorageEngineWriter;
import io.sirix.exception.UnsupportedStoreFeatureException;
import io.sirix.index.IndexType;
import io.sirix.index.hot.NodeReferencesSerializer;
import io.sirix.index.name.LiveNameKeys;
import io.sirix.index.projection.ProjectionIndexColumnSegmentCodec;
import io.sirix.index.projection.ProjectionIndexRowGroupPage;
import io.sirix.index.projection.RowGroupDescriptor;
import io.sirix.index.redblacktree.keyvalue.NodeReferences;
import io.sirix.io.IOStorage;
import io.sirix.io.Superblock;
import io.sirix.io.bytepipe.FFILz4Compressor;
import io.sirix.io.bytepipe.JavaLz4BlockDecoder;
import io.sirix.node.Bytes;
import io.sirix.node.BytesOut;
import io.sirix.node.DeltaVarIntCodec;
import io.sirix.node.NodeKind;
import io.sirix.index.path.summary.PathStats;
import io.sirix.node.RevisionReferencesNode;
import io.sirix.node.ValueDictionaryHeaderNode;
import io.sirix.page.CASPage;
import io.sirix.page.FormatReservations;
import io.sirix.page.KeyValueLeafPage;
import io.sirix.page.PageKind;
import io.sirix.page.PageReference;
import io.sirix.page.PagePersister;
import io.sirix.page.PathPage;
import io.sirix.page.RevisionRootPage;
import io.sirix.page.StoreFeatures;
import io.sirix.page.ProjectionIndexPage;
import io.sirix.page.SerializationType;
import io.sirix.page.UberPage;
import io.sirix.page.ValidTimeIndexPage;
import io.sirix.page.TemporalAggregateIndexPage;
import io.sirix.page.ChangeLogIndexPage;
import io.sirix.page.interfaces.Page;
import io.sirix.settings.Fixed;
import io.sirix.counts.CountModel;
import io.sirix.counts.CountSteps;
import io.sirix.spec.Verifies;
import org.junit.After;
import org.junit.Assume;
import org.junit.Before;
import org.junit.Test;

import java.io.IOException;
import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.StringJoiner;
import java.util.Comparator;
import java.util.stream.Stream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

/**
 * Golden-file tests: pin the EXACT bytes of representative serialized structures so that any
 * accidental change to the binary format fails CI instead of silently breaking every existing
 * resource. A legitimate format change must update these constants and {@code docs/DISK_FORMAT.md}
 * consciously. A released compatibility contract also requires a
 * {@code BinaryEncodingVersion}/superblock-version decision; unreleased layouts may deliberately
 * replace V0 in place when no persisted database has to remain readable.
 */
public final class GoldenFormatTest {

  private StorageEngineWriter storageEngineWriter;

  @Before
  public void setUp() {
    JsonTestHelper.deleteEverything();
    final var database = JsonTestHelper.getDatabase(JsonTestHelper.PATHS.PATH1.getFile());
    storageEngineWriter = database.beginResourceSession(JsonTestHelper.RESOURCE).beginStorageEngineWriter();
  }

  @After
  public void tearDown() {
    JsonTestHelper.deleteEverything();
  }

  // ==================== golden constants ====================

  @Test
  public void deterministicRecordPageSaltIsPinned() {
    final ResourceConfiguration config = ResourceConfiguration.newBuilder("golden").saltRecordPages(false).build();
    try (final KeyValueLeafPage page = new KeyValueLeafPage(1, IndexType.DOCUMENT, config, 0, null, null);
        final BytesOut<?> sink = Bytes.elasticHeapByteBuffer()) {
      PageKind.KEYVALUELEAFPAGE.serializePage(config, sink, page, SerializationType.DATA);
      // 3-byte envelope + varint page key + i32 revision + index type precede the 32-byte header.
      // Only header offsets 24..31 are allocated to salt; existing golden constants do not move.
      assertGolden("deterministic-record-page-salt", "0000000000000000",
          hex(Arrays.copyOfRange(sink.toByteArray(), 9 + 24, 9 + 32)));
    }
  }

  private static final String GOLDEN_SUPERBLOCK_DATA =
      "53495249584442210000000000000000040302010010000000100000000000000030000000000000"
          + "000000000000000000000000000000008b366a74bdb5c9f2";
  private static final String GOLDEN_SUPERBLOCK_REVISIONS =
      "53495249584442210000000001000000040302012000000000000000000000000010000000000000"
          + "000000000000000000000000000000005cf2431e4f70b533";
  private static final String GOLDEN_UBER_PAGE = "03000001000000";
  private static final String GOLDEN_REVISION_REFERENCES_NODE = "230003000000030000000700000004010000";
  private static final String GOLDEN_VARINTS = "0001fe01d804808080808040ffffffffffffffff7f0300959aef3a";
  private static final String GOLDEN_LONG_POSTINGS =
      "014100e80301000400410a02000000000000000000000000000000000000000000000000000000000000"
          + "000000000000000000000000000000000000000000000000000000000000000000000000000000000000"
          + "00000000000000006503";
  private static final String GOLDEN_LIVE_NAMES = "03012863000000000039ffffffff";
  private static final String GOLDEN_EMPTY_CAS_PAGE = "080000000000000000";
  private static final String GOLDEN_EMPTY_PATH_PAGE = "0a0000000000000000";
  private static final String GOLDEN_EMPTY_PROJECTION_PAGE = "100000000000000000";
  private static final String GOLDEN_EMPTY_VALID_TIME_PAGE = "110000000000000000";
  private static final String GOLDEN_EMPTY_TEMPORAL_AGGREGATE_PAGE = "120000000000000000";

  /** Stable id registries — changing any value is an on-disk format break. */
  private static final String GOLDEN_PAGE_KIND_IDS =
      "KEYVALUELEAFPAGE=1,NAMEPAGE=2,UBERPAGE=3,INDIRECTPAGE=4,REVISIONROOTPAGE=5,PATHSUMMARYPAGE=6,"
          + "CASPAGE=8,OVERFLOWPAGE=9,PATHPAGE=10,DEWEYIDPAGE=11,HOT_LEAF_PAGE=12,HOT_INDIRECT_PAGE=13,"
          // IDs 7 and 14 are retired (FMT-224), ID 20 is reserved (FMT-225), 22 and 23 belong to a row form.
          + "VECTORPAGE=15,PROJECTIONPAGE=16,VALIDTIMEPAGE=17,TEMPORAL_AGGREGATEPAGE=18,CHANGE_LOGPAGE=19,"
          + "NODE_HISTORY_PAGE=21,ROW_PAGE=22,SHAPE_TABLE_PAGE=23,VALUE_PAGE=24";

  // ID 2 is retired (FMT-224) and ID 14 is reserved (FMT-225).
  private static final String GOLDEN_INDEX_TYPE_IDS =
      "REVISIONS=0,DOCUMENT=1,RECORD_TO_REVISIONS=3,PATH_SUMMARY=4,PATH=5,CAS=6,"
          + "NAME=7,DEWEYID_TO_RECORDID=8,VECTOR=9,PROJECTION=10,VALIDTIME=11,TEMPORAL_AGGREGATE=12,CHANGE_LOG=13,VALUE=15";

  // ==================== cases ====================

  @Test
  public void superblockBytesArePinned() {
    // The UUID halves are pinned as zeros: this vector fixes the LAYOUT, and a resource's real
    // identity would make the bytes fixture-specific. Validation of a real store refuses a zero
    // stored UUID (FMT-102, SuperblockResourceUuidTest).
    final String dataHex = hex(Superblock.build(Superblock.ROLE_DATA, 0L, 0L));
    final String revisionsHex = hex(Superblock.build(Superblock.ROLE_REVISIONS, 0L, 0L));
    assertGolden("superblock-data", GOLDEN_SUPERBLOCK_DATA, dataHex);
    assertGolden("superblock-revisions", GOLDEN_SUPERBLOCK_REVISIONS, revisionsHex);
  }

  @Test
  public void uberPageBytesArePinned() throws IOException {
    final var config = storageEngineWriter.getResourceSession().getResourceConfig();
    final UberPage uberPage = new UberPage();
    final BytesOut<?> sink = Bytes.elasticOffHeapByteBuffer();
    new PagePersister().serializePage(config, sink, uberPage, SerializationType.DATA);
    assertGolden("uber-page", GOLDEN_UBER_PAGE, hex(sink));
  }

  @Test
  public void hotOnlyIndexContainerBytesArePinned() throws IOException {
    final ResourceConfiguration config = storageEngineWriter.getResourceSession().getResourceConfig();
    assertGolden("empty-cas-page", GOLDEN_EMPTY_CAS_PAGE, serializePage(config, new CASPage()));
    assertGolden("empty-path-page", GOLDEN_EMPTY_PATH_PAGE, serializePage(config, new PathPage()));
    assertGolden("empty-projection-page", GOLDEN_EMPTY_PROJECTION_PAGE,
        serializePage(config, new ProjectionIndexPage()));
    assertGolden("empty-valid-time-page", GOLDEN_EMPTY_VALID_TIME_PAGE,
        serializePage(config, new ValidTimeIndexPage()));
    assertGolden("empty-temporal-aggregate-page", GOLDEN_EMPTY_TEMPORAL_AGGREGATE_PAGE,
        serializePage(config, new TemporalAggregateIndexPage()));
    assertGolden("empty-change-log-page", "130000000000000000", serializePage(config, new ChangeLogIndexPage()));
  }

  @Test
  public void revisionReferencesNodeBytesArePinned() {
    final var config = storageEngineWriter.getResourceSession().getResourceConfig();
    final var node = new RevisionReferencesNode(42, new int[] {3, 7, 260});
    final NodeKind kind = (NodeKind) node.getKind();
    final BytesOut<?> sink = Bytes.elasticOffHeapByteBuffer();
    sink.writeByte(kind.getId());
    kind.serialize(sink, node, config);
    assertGolden("revision-references-node", GOLDEN_REVISION_REFERENCES_NODE, hex(sink));
  }

  @Test
  public void deltaVarIntEncodingsArePinned() {
    final BytesOut<?> sink = Bytes.elasticOffHeapByteBuffer();
    DeltaVarIntCodec.encodeSigned(sink, 0);
    DeltaVarIntCodec.encodeSigned(sink, -1);
    DeltaVarIntCodec.encodeSigned(sink, 127);
    DeltaVarIntCodec.encodeSigned(sink, 300);
    DeltaVarIntCodec.encodeSignedLong(sink, 1L << 40);
    DeltaVarIntCodec.encodeSignedLong(sink, Long.MIN_VALUE / 2);
    DeltaVarIntCodec.encodeDelta(sink, 1001, 1000);
    DeltaVarIntCodec.encodeDelta(sink, Fixed.NULL_NODE_KEY.getStandardProperty(), 1000);
    DeltaVarIntCodec.encodeAbsolute(sink, 123456789L);
    assertGolden("varints", GOLDEN_VARINTS, hex(sink));
  }

  @Test
  public void longPostingListsArePinned() {
    // FMT-290: 65 odd ordinals from 1 on and then 1,000, and FMT-291: the keys of the live names 1, 100 and 2^40.
    final NodeReferences references = new NodeReferences();
    for (long ordinal = 1; ordinal < 1 + 2 * 65; ordinal += 2) {
      references.addNodeKey(ordinal);
    }
    references.addNodeKey(1_000);
    assertGolden("long posting list", GOLDEN_LONG_POSTINGS, hex(NodeReferencesSerializer.serialize(references)));
    assertGolden("live names", GOLDEN_LIVE_NAMES, hex(LiveNameKeys.of(new long[] {1, 100, 1L << 40}).stored()));
  }

  @Test
  public void lz4BlockDecoderDecodesHandcraftedBlock() {
    // [token lit=4|match=4] "abcd" [dist=4 LE] → "abcd" + 8-byte overlapping match; final token 0x00.
    final byte[] block = {0x44, 'a', 'b', 'c', 'd', 0x04, 0x00, 0x00};
    try (Arena arena = Arena.ofConfined()) {
      final MemorySegment src = arena.allocate(block.length);
      MemorySegment.copy(block, 0, src, ValueLayout.JAVA_BYTE, 0, block.length);
      final MemorySegment dst = arena.allocate(64);
      final int n = JavaLz4BlockDecoder.decompressSafe(src, 0, block.length, dst, 0, 64);
      final byte[] out = new byte[n];
      MemorySegment.copy(dst, ValueLayout.JAVA_BYTE, 0, out, 0, n);
      assertEquals("abcdabcdabcd", new String(out, StandardCharsets.US_ASCII));
    }
  }

  @Test
  public void lz4BlockDecoderMatchesNativeCompressor() {
    // When liblz4 is present, prove the pure-Java decoder consumes real native-compressed
    // blocks — the exact bytes an LZ4-capable host persists and an LZ4-less host must read.
    final FFILz4Compressor lz4 = new FFILz4Compressor();
    final byte[] input = new byte[8192];
    for (int i = 0; i < input.length; i++) {
      input[i] = (byte) ((i * 31 + (i >>> 5)) & 0x3F); // repetitive → compressible
    }
    try (Arena arena = Arena.ofConfined()) {
      final MemorySegment src = arena.allocate(input.length);
      MemorySegment.copy(input, 0, src, ValueLayout.JAVA_BYTE, 0, input.length);
      final MemorySegment compressed = arena.allocate(lz4.compressBound(input.length));
      final int compressedLen;
      try {
        compressedLen = lz4.compressSegment(src, compressed);
      } catch (UnsupportedOperationException nativeUnavailable) {
        return; // no liblz4 on this host — the handcrafted-block test still covers the decoder
      }
      final MemorySegment out = arena.allocate(input.length);
      final int n = JavaLz4BlockDecoder.decompressSafe(compressed, 0, compressedLen, out, 0, input.length);
      assertEquals(input.length, n);
      final byte[] roundTripped = new byte[n];
      MemorySegment.copy(out, ValueLayout.JAVA_BYTE, 0, roundTripped, 0, n);
      assertArrayEquals(input, roundTripped);
    }
  }

  @Test
  public void pageKindIdsArePinned() {
    final StringJoiner joiner = new StringJoiner(",");
    for (final PageKind kind : PageKind.values()) {
      joiner.add(kind.name() + "=" + (kind.getID() & 0xFF));
    }
    assertEquals(GOLDEN_PAGE_KIND_IDS, joiner.toString());
    assertThrows(IllegalStateException.class, () -> PageKind.getKind((byte) 14));
  }

  /**
   * FMT-220 to FMT-223: a reserved value is part of the format, so changing one is a format change.
   */
  @Test
  public void reservedFormatIdsArePinned() {
    assertEquals(5, FormatReservations.RESERVED_CODEC_ID_ZSTD);
    assertEquals(0x01, FormatReservations.RESERVED_INDIRECT_PAGE_FLAG_REFERENCE_FORM);
    assertEquals(0x00000001, FormatReservations.RESERVED_INCOMPAT_FEATURE_ACCESS_GROUP_ENCRYPTION);
    assertEquals(0x81, FormatReservations.RESERVED_PAGE_EXTENSION_KEY_GENERATION);
    assertEquals(0x82, FormatReservations.RESERVED_PAGE_EXTENSION_ACCESS_GROUP);
    assertEquals(0x83, FormatReservations.RESERVED_PAGE_EXTENSION_RECORD_KEY_IDS);
  }

  /**
   * FMT-224 and FMT-225: every retired and every reserved identifier, written out here and not read
   * back from the constants, so that changing one fails this test.
   */
  @Test
  public void retiredAndReservedIdentifiersArePinned() {
    assertEquals(7, FormatReservations.RETIRED_PAGE_KIND_ID_7);
    assertEquals(14, FormatReservations.RETIRED_PAGE_KIND_ID_14);
    assertEquals(17, FormatReservations.RETIRED_NODE_KIND_ID_17);
    assertEquals(18, FormatReservations.RETIRED_NODE_KIND_ID_18);
    assertEquals(19, FormatReservations.RETIRED_NODE_KIND_ID_19);
    assertEquals(26, FormatReservations.RETIRED_NODE_KIND_ID_26);
    assertEquals(55, FormatReservations.RETIRED_NODE_KIND_ID_55);
    assertEquals(2, FormatReservations.RETIRED_INDEX_TYPE_ID_2);
    assertEquals(1, FormatReservations.RETIRED_REVISION_ROOT_SLOT_1);

    assertEquals(20, FormatReservations.RESERVED_PAGE_KIND_ID_REDIRECT);
    assertEquals(46, FormatReservations.RESERVED_NODE_KIND_ID_TOMBSTONE);
    assertEquals(47, FormatReservations.RESERVED_NODE_KIND_ID_PROTECTED_VALUE);
    assertEquals(14, FormatReservations.RESERVED_INDEX_TYPE_ID_ERASURE_LOG);
    assertEquals(13, FormatReservations.RESERVED_REVISION_ROOT_SLOT_ERASURE_LOG);
    assertEquals(2, FormatReservations.RESERVED_HASH_FORM_DIGEST_256);
    assertEquals(0x00000002, FormatReservations.RESERVED_INCOMPAT_FEATURE_REDACTIONS);
    assertEquals(0x00000004, FormatReservations.RESERVED_INCOMPAT_FEATURE_PROTECTED_VALUES);
    assertEquals(0x00000008, FormatReservations.RESERVED_INCOMPAT_FEATURE_LEDGER_HASHES);
    assertEquals(0x00000010, FormatReservations.RESERVED_INCOMPAT_FEATURE_REDIRECT_PAGES);
    assertEquals(0x00000002, FormatReservations.RESERVED_READ_ONLY_COMPAT_FEATURE_BLINDED_NODE_HASHES);
    assertEquals(0x00000001, FormatReservations.RESERVED_COMPAT_FEATURE_RETENTION_HORIZON);
    assertEquals(0x00000002, FormatReservations.RESERVED_COMPAT_FEATURE_PAGE_DIGESTS);
    assertEquals(0x84, FormatReservations.RESERVED_PAGE_EXTENSION_REDACTION_RECORD);
    assertEquals(0x04, FormatReservations.RESERVED_PAGE_EXTENSION_PAGE_DIGEST);

    // The values the reservations sit beside: the hash forms 1.0 reads, the one feature bit it
    // knows and the slot count, whose last slot stands behind the reserved one.
    assertEquals(0, SerializationType.HASH_FORM_NONE);
    assertEquals(1, SerializationType.HASH_FORM_XXH3_64); // retired
    assertEquals(3, SerializationType.HASH_FORM_XXH3_64_OF_HEAD);
    assertEquals(4, SerializationType.HASH_FORM_CRC32C);
    assertEquals(0x00000001, StoreFeatures.CONDITIONAL_WRITE_METADATA);
    assertEquals(16, RevisionRootPage.REVISION_ROOT_PAGE_REFERENCE_COUNT);
  }

  /** The retired and reserved IDs of each registry, written out from FMT-224 and FMT-225. */
  private static final int[] RESERVED_PAGE_KIND_IDS = {7, 14, 20};
  private static final int[] RESERVED_NODE_KIND_IDS = {17, 18, 19, 26, 46, 47, 55};
  private static final int[] RESERVED_INDEX_TYPE_IDS = {2, 14};

  /**
   * FMT-224 and FMT-225: reusing a retired or reserved ID for a new page kind, record kind or index
   * type fails here, and each of them is refused where an identifier is looked up.
   */
  @Test
  public void noAssignedIdentifierUsesARetiredOrReservedValue() {
    for (final PageKind kind : PageKind.values()) {
      final int id = kind.getID() & 0xFF;
      assertTrue(kind + " uses the retired or reserved page-kind ID " + id,
          Arrays.stream(RESERVED_PAGE_KIND_IDS).noneMatch(reserved -> reserved == id));
    }
    for (final NodeKind kind : NodeKind.values()) {
      final int id = kind.getId() & 0xFF;
      assertTrue(kind + " uses the retired or reserved record-kind ID " + id,
          Arrays.stream(RESERVED_NODE_KIND_IDS).noneMatch(reserved -> reserved == id));
    }
    for (final IndexType type : IndexType.values()) {
      final int id = type.getID();
      assertTrue(type + " uses the retired or reserved index-type ID " + id,
          Arrays.stream(RESERVED_INDEX_TYPE_IDS).noneMatch(reserved -> reserved == id));
    }
    for (final int id : RESERVED_PAGE_KIND_IDS) {
      assertThrows(IllegalStateException.class, () -> PageKind.getKind((byte) id));
    }
    for (final int id : RESERVED_NODE_KIND_IDS) {
      assertThrows(IllegalStateException.class, () -> NodeKind.getKind((byte) id));
    }
    for (final int id : RESERVED_INDEX_TYPE_IDS) {
      assertThrows(IllegalStateException.class, () -> IndexType.getType((byte) id));
    }
    // A revision root with a reference in each slot that has a name leaves the reserved slot and the
    // retired one empty, and no feature bit the core knows or reserves lies in the range that belongs
    // to extensions.
    final RevisionRootPage root = new RevisionRootPage();
    root.getIndirectDocumentIndexPageReference();
    root.getIndirectRecordToRevisionsIndexPageReference();
    root.getTemporalAggregateIndexPageReference();
    root.getChangeLogIndexPageReference();
    root.setShapeTableReference(new PageReference());
    root.getOrCreateValuePageReference();
    final int named = root.getReferencesCount();
    assertEquals(RevisionRootPage.REVISION_ROOT_PAGE_REFERENCE_COUNT - 2, named);
    root.getOrCreateReference(FormatReservations.RESERVED_REVISION_ROOT_SLOT_ERASURE_LOG);
    root.getOrCreateReference(FormatReservations.RETIRED_REVISION_ROOT_SLOT_1);
    assertEquals("neither was there", (long) named + 2, root.getReferencesCount());
    final int coreBits = 0x01 | 0x02 | 0x04 | 0x08 | 0x10;
    assertEquals(0, coreBits & StoreFeatures.EXTENSION_FEATURE_BITS);
  }

  /**
   * FMT-269: the room left in the row form, written out here. Each value is refused with its purpose,
   * and a free neighbour without one.
   */
  @Test
  @Verifies("FMT-269")
  public void rowFormReservationsArePinned() {
    assertEquals(0x04, FormatReservations.RESERVED_ROW_PAGE_FLAG_COMPRESSED_BODY);
    assertEquals(1, FormatReservations.RESERVED_ROW_PAGE_TEXT_CODED_BIT);
    assertEquals(14, FormatReservations.RESERVED_VALUE_CLASS_TIME_MICROSECONDS);
    assertEquals(15, FormatReservations.RESERVED_VALUE_CLASS_TIME_WITH_OFFSET);
    assertEquals(16, FormatReservations.RESERVED_VALUE_CLASS_PER_VALUE);

    final String notYet = " and is not supported in this version; the page was written by a newer version";
    assertEquals(PageKind.ROW_PAGE, PageKind.getKind((byte) 22));
    assertEquals("compressed bodies", purpose(FormatReservations.refusedCompressedRowPageMessage(), notYet));
    assertEquals("texts coded with a symbol table",
        purpose(FormatReservations.refusedTextColumnMessage(), notYet));
    assertEquals("times with microseconds", purpose(FormatReservations.refusedValueClassMessage(14), notYet));
    assertEquals("times with a zone offset", purpose(FormatReservations.refusedValueClassMessage(15), notYet));
    assertEquals("fields whose class is stated for each value",
        purpose(FormatReservations.refusedValueClassMessage(16), notYet));
    for (final int free : new int[] {0, 17, 255}) {
      assertEquals("Unknown value class " + free, FormatReservations.refusedValueClassMessage(free));
    }

    assertEquals(0x10, FormatReservations.RESERVED_ROW_HEADER_FLAG_LABELS);
    assertEquals(0x20, FormatReservations.RESERVED_ROW_HEADER_FLAG_HASHES);
    assertEquals(7, FormatReservations.RESERVED_LISTED_VALUE_ATTRIBUTE);
    assertEquals("labels", purpose(FormatReservations.refusedRowHeaderMessage(0x10), notYet));
    assertEquals("hashes", purpose(FormatReservations.refusedRowHeaderMessage(0x20), notYet));
    assertEquals("the key of an attribute or namespace", purpose(FormatReservations.refusedListedValueMessage(7), notYet));
    final Map<Integer, String> kinds = Map.of(1, "elements of XML", 2, "attributes of XML", 3, "texts of XML", 7,
        "processing instructions of XML", 8, "comments of XML", 9, "document roots of XML", 13, "namespaces of XML");
    for (int kind = 0; kind < 256; kind++) {
      final String message = FormatReservations.refusedShapeKindMessage(kind);
      if (kinds.containsKey(kind)) {
        assertEquals(kinds.get(kind), purpose(message, notYet));
      } else {
        assertEquals("a record of kind " + kind, message);
      }
    }
    for (final int free : new int[] {0, 0x40, 0x80, 0xC0}) {
      assertEquals("its header has a bit that is not assigned", FormatReservations.refusedRowHeaderMessage(free));
    }
    for (int value = 0; value < 7; value++) {
      assertEquals("its list of values does not fit its shapes", FormatReservations.refusedListedValueMessage(value));
    }
  }

  /** What a refusal says a value is reserved for; fails when the refusal names no reservation. */
  private static String purpose(final String message, final String end) {
    final String start = " is reserved for ";
    assertTrue(message, message.contains(start) && message.endsWith(end));
    return message.substring(message.indexOf(start) + start.length(), message.length() - end.length());
  }

  /** FMT-226: the positions of the reserved header fields. */
  @Test
  public void reservedHeaderFieldsArePinned() {
    assertEquals(13, Superblock.SPARE_BYTES_OFFSET);
    assertEquals(3, Superblock.SPARE_BYTES_LENGTH);
    assertEquals(4, IOStorage.REVISION_RECORD_TAIL_LOG_RESERVED_WORD_OFFSET);
    assertEquals(48, IOStorage.REVISION_RECORD_TAIL_LOG_ENTRY_BYTES);
    assertEquals(0x00FFFFFF, StoreFeatures.CORE_FEATURE_BITS);
    assertEquals(0xFF000000, StoreFeatures.EXTENSION_FEATURE_BITS);
    // A superblock the writer builds holds zero in its spare bytes.
    final byte[] superblock = Superblock.build(Superblock.ROLE_DATA, 1L, 2L).array();
    for (int spare = 0; spare < 3; spare++) {
      assertEquals(0, superblock[13 + spare]);
    }
  }

  private static final String GOLDEN_PATH_STATS_RECORD =
      "05000000000000000200000000000000feffffffffffffff0000000000000000"
          + "fdffffffffffffff4d00000000000000ffffffffffffffffffffffff0100000000000000e03f000100ffffffff";

  @Test
  public void pathStatsRecordBytesArePinned() {
    // The PathStats trailer of a NodeKind.PATH record: an owned byte contract carrying NO version
    // discriminator, by decision — while SirixDB has no released consumers the layout is changed in
    // place rather than accreting per-record version machinery. This pin is therefore the only thing
    // that makes such a change deliberate instead of accidental.
    // docs/DISK_FORMAT.md §2 "PathStats trailer" documents the layout this pins.
    final PathStats stats = new PathStats();
    stats.count = 5;
    stats.nullCount = 2;
    stats.sum = -2L; // low half of 2 * Long.MAX_VALUE ...
    stats.sumHi = 0L; // ... whose high half proves it does NOT fit a long
    stats.min = -3;
    stats.max = 77;
    stats.minDirty = true;
    stats.sumFraction = 0.5d;
    stats.doubleTyped = true;
    final BytesOut<?> sink = Bytes.elasticOffHeapByteBuffer();
    stats.writeTo(sink);
    assertGolden("path-stats-record", GOLDEN_PATH_STATS_RECORD, hex(sink));
  }

  @Test
  public void pathStatsRoundTripsItsWideAccumulator() {
    final PathStats stats = new PathStats();
    stats.count = 3;
    stats.sum = -2L;
    stats.sumHi = 0L;
    final BytesOut<?> sink = Bytes.elasticOffHeapByteBuffer();
    stats.writeTo(sink);
    final PathStats restored = PathStats.readFrom(sink.asBytesIn());
    assertEquals(3L, restored.count);
    assertEquals(-2L, restored.sum);
    assertEquals(0L, restored.sumHi);
    assertEquals("2 * Long.MAX_VALUE must survive a round trip as unrepresentable", false, restored.sumFitsLong());
  }

  // Deliberately absent: a legacy-migration case and a newer-version-refusal case. The PathStats
  // record carries no version discriminator (see docs/DISK_FORMAT.md §2), so there is no migration
  // to exercise and no future marker to refuse. Tests for machinery that does not exist would pass
  // by construction and imply a compatibility guarantee this format does not make.

  @Test
  public void emittedVersionIdentityIsPinned() {
    assertArrayEquals(new BinaryEncodingVersion[] {BinaryEncodingVersion.V0}, BinaryEncodingVersion.values());
    assertEquals(0, BinaryEncodingVersion.V0.byteVersion());
    assertEquals(BinaryEncodingVersion.V0, ResourceConfiguration.BINARY_ENCODING_VERSION);
    assertEquals(0, ValueDictionaryHeaderNode.VERSION);
    assertEquals(0, RowGroupDescriptor.VERSION);
    assertEquals(0, ProjectionIndexColumnSegmentCodec.SEGMENT_VERSION);
    assertEquals(0, ProjectionIndexRowGroupPage.PRESENCE_TAIL_VERSION);
  }

  @Test
  public void unknownPageVersionsAreRejectedBeforeDecoding() throws IOException {
    final ResourceConfiguration config = storageEngineWriter.getResourceSession().getResourceConfig();
    final PagePersister persister = new PagePersister();
    try (final BytesOut<?> bytes = Bytes.elasticHeapByteBuffer()) {
      persister.serializePage(config, bytes, new UberPage(), SerializationType.DATA);
      final byte[] wire = bytes.toByteArray();
      wire[1] = Byte.MAX_VALUE;
      assertThrows(UnsupportedStoreFeatureException.class,
          () -> persister.deserializePage(config, Bytes.wrapForRead(wire), SerializationType.DATA));
    }
  }

  @Test
  public void nodeKindIdsArePinned() {
    final StringJoiner joiner = new StringJoiner(",");
    for (final NodeKind kind : NodeKind.values()) {
      joiner.add(kind.name() + "=" + kind.getId());
    }
    assertGolden("node-kind-ids", GOLDEN_NODE_KIND_IDS, joiner.toString());
  }

  private static final String GOLDEN_NODE_KIND_IDS =
      "ELEMENT=1,ATTRIBUTE=2,NAMESPACE=13,TEXT=3,PROCESSING_INSTRUCTION=7,COMMENT=8,XML_DOCUMENT=9,"
          // IDs 17, 18, 19, 26 and 55 are retired (FMT-224) and IDs 46 and 47 are reserved (FMT-225):
          // see noAssignedIdentifierUsesARetiredOrReservedValue. Do not reuse them.
          + "WHITESPACE=4,DELETE=5,NULL=6,DUMB=20,ATOMIC=15,PATH=16,"
          + "DEWEYIDMAPPING=23,OBJECT=24,ARRAY=25,OBJECT_NAMED_BOOLEAN=48,"
          + "OBJECT_NAMED_NUMBER=49,OBJECT_NAMED_STRING=50,OBJECT_NAMED_NULL=51,OBJECT_NAMED_OBJECT=52,"
          + "OBJECT_NAMED_ARRAY=53,STRING_VALUE=30,BOOLEAN_VALUE=27,NUMBER_VALUE=28,NULL_VALUE=29,"
          + "JSON_DOCUMENT=31,HASH_ENTRY=32,HASH_NAME_COUNT_TO_NAME_ENTRY=33,DEWEY_ID_NODE=34,"
          // FSST_SYMBOL_TABLE=36 added when symbol tables moved out of pages and into the name
          // dictionary's trie. A new id, appended to the free range — no existing id moved, so no
          // database written before it can contain one and every one of them still reads.
          //
          // VALUE_DICTIONARY_ENTRY=37 / _DIRECTORY=38 / _HEADER=39 / _SEGMENT=40 are the resource-wide value
          // dictionary's record family (the reverse entry addressed by its id, the sorted
          // (hash, id) directory blocks, and the header that counts both). Same case as 36 and
          // deliberately so: four ids taken from the free range 37-40, NO existing id moved, and
          // the kinds only ever appear inside a projection index built by a version that knows
          // them. A database written before they existed cannot contain one, so every such
          // database still reads unchanged. The header's version-zero field is independently
          // pinned. Renumbering any kind later WOULD be another format break.
          + "REVISION_REFERENCES_NODE=35,FSST_SYMBOL_TABLE=36,VALUE_DICTIONARY_ENTRY=37,"
          + "VALUE_DICTIONARY_DIRECTORY=38,VALUE_DICTIONARY_HEADER=39,VALUE_DICTIONARY_SEGMENT=40,"
          + "VALUE_DICTIONARY_RADIX=41,VALUE_DICTIONARY_HASH_BUCKET=42,VALUE_DICTIONARY_VALUE_BUCKET=43,"
          // 59: packed reverse value sub-block — bounded consecutive dictionary values in one record
          // (the multi-sub-block bounded packed reverse dictionary of the 2026-08 campaign).
          + "VALUE_DICTIONARY_VALUE_BLOCK=59,"
          // 60: the block index that names which value sub-blocks a dictionary segment holds, added
          // with the rank pass (1b92b6614). Same case as 36 and 37-40 and deliberately so: one id
          // taken from the free range above 59, NO existing id moved, and the kind only ever appears
          // inside a projection index built by a version that knows it -- so a database written
          // before it existed cannot contain one and still reads unchanged.
          + "VALUE_DICTIONARY_BLOCK_INDEX=60,"
          // 61: the bit-packed mint -> rank table of a sealed segment dictionary; 62: the segment
          // dictionary directory at fixed key 1 of the projection value dictionary sub-trie. Same
          // case as 60 and deliberately so: two ids taken from the free range above 60, NO existing
          // id moved, and both kinds only ever appear inside a resource written by a version that
          // knows them -- a database written before they existed cannot contain one and still reads
          // unchanged (its key 1 holds a rank-pass HEADER, which readers dispatch on by instance).
          + "VALUE_DICTIONARY_RANK_TABLE=61,SEGMENT_DICTIONARY_DIRECTORY=62,"
          + "PROJECTION_INDEX_LEAF=44,VALUE_DICTIONARY_COLLISION=45,"
          + "VECTOR_NODE=56,VECTOR_INDEX_METADATA=58,UNKNOWN=22";

  @Test
  public void indexTypeIdsArePinned() {
    final StringJoiner joiner = new StringJoiner(",");
    for (final IndexType type : IndexType.values()) {
      joiner.add(type.name() + "=" + type.getID());
    }
    assertEquals(GOLDEN_INDEX_TYPE_IDS, joiner.toString());
  }

  @Test
  public void descendantCountFieldVectorsArePinned() throws Exception {
    Assume.assumeTrue(CountSteps.disabledReason(CountSteps.COUNTS, new String[] {"FMT-501"}),
        CountSteps.enabled(CountSteps.COUNTS));
    final Path directory = Files.createTempDirectory("fmt501-golden");
    try {
      for (final CountModel model : CountModel.values()) {
        for (final CountModel.Settings settings : CountModel.Settings.values()) {
          DescendantCountGoldenImages.assertImages(model, settings, directory, false);
          DescendantCountGoldenImages.assertImages(model, settings, directory, true);
        }
      }
    } finally {
      try (final Stream<Path> files = Files.walk(directory)) {
        files.sorted(Comparator.reverseOrder()).forEach(file -> file.toFile().delete());
      }
    }
  }

  // ==================== helpers ====================

  private static void assertGolden(final String what, final String expected, final String actual) {
    if ("TBD".equals(expected)) {
      System.out.println("GOLDEN[" + what + "]=" + actual);
      throw new AssertionError("Golden constant for " + what + " not yet recorded; actual printed above");
    }
    assertEquals(what, expected, actual);
  }

  private static String hex(final BytesOut<?> sink) {
    return hex(sink.toByteArray());
  }

  private static String serializePage(final ResourceConfiguration config, final Page page) throws IOException {
    final BytesOut<?> sink = Bytes.elasticOffHeapByteBuffer();
    new PagePersister().serializePage(config, sink, page, SerializationType.DATA);
    return hex(sink);
  }

  private static String hex(final ByteBuffer buf) {
    final byte[] bytes = new byte[buf.remaining()];
    buf.duplicate().get(bytes);
    return hex(bytes);
  }

  private static String hex(final byte[] bytes) {
    final StringBuilder sb = new StringBuilder(bytes.length * 2);
    for (final byte b : bytes) {
      sb.append(Character.forDigit((b >>> 4) & 0xF, 16)).append(Character.forDigit(b & 0xF, 16));
    }
    return sb.toString();
  }
}
