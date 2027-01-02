package io.sirix.format.corpus;

import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import io.sirix.access.ResourceConfiguration;
import io.sirix.index.IndexType;
import io.sirix.index.hot.PackedGaps;
import io.sirix.index.hot.PostingDeltas;
import io.sirix.index.hot.page.HOTIndirectPage;
import io.sirix.index.hot.page.HOTLeafPage;
import io.sirix.index.path.summary.PathNode;
import io.sirix.index.projection.ProjectionIndexColumnSegmentCodec;
import io.sirix.index.projection.ProjectionIndexMetadata;
import io.sirix.index.projection.ProjectionKeysSegments;
import io.sirix.index.projection.RowGroupDescriptor;
import io.sirix.io.IOStorage;
import io.sirix.io.Writer;
import io.sirix.io.bytepipe.ByteHandler;
import io.sirix.io.bytepipe.ByteHandlerKind;
import io.sirix.io.bytepipe.FFILz4Compressor;
import io.sirix.node.Bytes;
import io.sirix.node.BytesIn;
import io.sirix.node.NodeKind;
import io.sirix.node.Utils;
import io.sirix.page.ByteRunCodec;
import io.sirix.page.KeyValueLeafPage;
import io.sirix.page.OverflowPage;
import io.sirix.page.PageKind;
import io.sirix.page.PageLayout;
import io.sirix.page.PagePersister;
import io.sirix.page.PageReference;
import io.sirix.page.SerializationType;
import io.sirix.page.ShapeTablePage;
import io.sirix.page.SirixLZ77Codec;
import io.sirix.page.StoreFeatures;
import io.sirix.page.UberPage;
import io.sirix.page.ZeroRunByteCodec;
import io.sirix.page.interfaces.Page;
import io.sirix.page.pax.DoubleRegion;
import io.sirix.page.pax.PathNodeKeyRegion;
import io.sirix.page.pax.StringRegion;
import io.sirix.page.row.RowPage;
import io.sirix.page.row.RowPageForms;
import io.sirix.page.row.ShapeFixture;
import io.sirix.page.row.ShapeTable;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.SegmentAllocator;
import java.lang.foreign.ValueLayout;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.SortedSet;
import java.util.TreeSet;
import java.util.stream.Stream;

/**
 * Lists the stored forms a resource really holds (FMT-406) by walking the frames of its data file.
 *
 * <p>
 * A form is named after the constant that assigns its identifier, for example
 * {@code RegionTable.KIND_NUMBER}; {@link DeclaredForms} translates the stored identifiers. A
 * format change that renumbers a form therefore needs no change here. A change of the layout of a
 * page does, and the walk says so by failing instead of listing less.
 */
final class StoredForms {

  /** Bytes a decoder may read behind an encoded body. */
  private static final int DECODER_SLACK = 64;
  private static final int MAX_BODY_BYTES = 8 << 20;

  /** The column kinds whose body is an integer lane. */
  private static final Set<String> INTEGER_COLUMNS = Set.of("ProjectionIndexRowGroupPage.COLUMN_KIND_NUMERIC_LONG",
      "ProjectionIndexRowGroupPage.COLUMN_KIND_TIMESTAMP", "ProjectionIndexRowGroupPage.COLUMN_KIND_DATE",
      "ProjectionIndexRowGroupPage.COLUMN_KIND_STRING_GLOBAL",
      "ProjectionIndexRowGroupPage.COLUMN_KIND_STRING_SEGMENT");

  private final MemorySegment output;
  private final MemorySegment input;
  private final FFILz4Compressor lz4 = new FFILz4Compressor();
  private final DeclaredForms declared;
  private final ResourceConfiguration configuration;
  private final PagePersister persister = new PagePersister();
  private final SortedSet<String> forms = new TreeSet<>();
  private final List<String> magics;
  private final ByteBuffer file;
  /**
   * The body segments of projection columns by their checksum, which is how a descriptor names them.
   */
  private final Map<Long, byte[]> bodies = new HashMap<>();
  /** The number of rows of every body whose column holds integers, by the same checksum. */
  private final Map<Long, Integer> integerBodies = new HashMap<>();
  /** The row pages, which can be read when the last page of the shape table is known. */
  private final List<byte[]> rowPages = new ArrayList<>();
  private long newestShapes;

  StoredForms(final DeclaredForms declared, final ResourceConfiguration configuration, final ByteBuffer file,
      final SegmentAllocator allocator) {
    output = allocator.allocate(MAX_BODY_BYTES);
    input = allocator.allocate(MAX_BODY_BYTES + DECODER_SLACK, Long.BYTES);
    this.declared = declared;
    this.configuration = configuration;
    this.file = file;
    magics = declared.names().stream().filter(name -> name.matches(".*[._]MAGIC")).toList();
  }

  /**
   * @param declared the identifiers of the running code
   * @param member the directory of a closed member of the corpus
   * @return the names of all forms its resources hold and of the operations that wrote them
   */
  static SortedSet<String> ofMember(final DeclaredForms declared, final Path member) throws IOException {
    final SortedSet<String> forms = new TreeSet<>();
    for (final String operation : Files.readAllLines(member.resolve(CorpusHistory.OPERATIONS))) {
      forms.add("operation:" + operation);
    }
    boolean filled = false;
    for (final List<String> content : ExpectedContents.read(member.resolve(CorpusHistory.EXPECTED))) {
      // The first piece is the start of the document, the others are its records.
      if (content.size() == 1) {
        forms.add(filled
            ? "extreme:emptied-document"
            : "extreme:empty-document");
      }
      filled |= content.size() > 1;
    }
    try (Stream<Path> resources = Files.list(member.resolve(CorpusHistory.STORE).resolve("resources"))) {
      for (final Path resource : resources.toList()) {
        forms.addAll(of(declared, resource));
      }
    }
    return forms;
  }

  /**
   * @param declared the identifiers of the running code
   * @param resource the directory of a closed resource
   * @return the names of all forms its pages hold, sorted
   */
  static SortedSet<String> of(final DeclaredForms declared, final Path resource) throws IOException {
    try (Arena arena = Arena.ofConfined()) {
      return of(declared, resource, arena);
    }
  }

  /** The caller owns the allocator's lifetime; also permits measuring the scan's native budget. */
  static SortedSet<String> of(final DeclaredForms declared, final Path resource, final SegmentAllocator allocator)
      throws IOException {
    final ByteBuffer file = ByteBuffer.wrap(Files.readAllBytes(resource.resolve("data").resolve("sirix.data")))
                                      .order(ByteOrder.LITTLE_ENDIAN);
    final StoredForms scan =
        new StoredForms(Objects.requireNonNull(declared), ResourceConfiguration.deserialize(resource), file, allocator);
    scan.settings(JsonParser.parseString(Files.readString(resource.resolve("ressetting.obj"))).getAsJsonObject());
    scan.settings();
    scan.beacon();
    long offset = IOStorage.DATA_REGION_START;
    while (offset + Integer.BYTES <= file.capacity()) {
      final int length = file.getInt((int) offset);
      if (length == 0) {
        break; // the preallocated tail
      }
      scan.page(offset, scan.image(offset));
      offset = offset + Integer.BYTES + length + Writer.PAGE_FRAGMENT_BYTE_ALIGN - 1
          & -(long) Writer.PAGE_FRAGMENT_BYTE_ALIGN;
    }
    scan.rowPages();
    scan.integerLanes();
    return scan.forms;
  }

  /** Every member of the settings file, with its value when that is a boolean. */
  private void settings(final JsonObject settings) {
    for (final Map.Entry<String, JsonElement> setting : settings.entrySet()) {
      final JsonElement value = setting.getValue();
      add("setting:" + setting.getKey());
      if (value.isJsonObject()) {
        settings(value.getAsJsonObject());
      } else if (value.isJsonPrimitive() && value.getAsJsonPrimitive().isBoolean()) {
        add("setting:" + setting.getKey() + '=' + value);
      }
    }
  }

  /** The forms the settings name. */
  private void settings() {
    add("VersioningType." + configuration.versioningType.name());
    add("restore-window:" + configuration.maxNumberOfRevisionsToRestore);
    add("versioning:" + configuration.versioningType.name() + '/' + configuration.maxNumberOfRevisionsToRestore);
    add("descendant-counts:" + configuration.hasDescendantCounts() + '/' + configuration.hashType.name());
    add("StorageType." + configuration.storageType.name());
    add("HashType." + configuration.hashType.name());
    add("HashAlgorithm." + configuration.hashAlgorithm.name());
    add("RegionCompressionType." + configuration.regionCompressionType.name());
    add("StringCompressionType." + configuration.stringCompressionType.name());
    configuration.byteHandlePipeline.getComponents()
                                    .forEach(handler -> add("ByteHandlerKind." + ByteHandlerKind.of(handler).name()));
  }

  /** The uber page of the primary beacon. */
  private void beacon() throws IOException {
    final byte[] image = image(IOStorage.PRIMARY_BEACON_OFFSET);
    add("PageKind." + PageKind.getKind(image[0]).name());
    final UberPage uberPage = (UberPage) decode(image);
    final StoreFeatures features = uberPage.getFeatures();
    // The first revision is the empty one that exists before any commit.
    if (uberPage.getRevisionCount() == 1) {
      add("extreme:no-commit");
    } else if (uberPage.getRevisionCount() > IOStorage.REVISION_RECORD_TAIL_LOG_CAPACITY) {
      add("extreme:more-revisions-than-the-ring-of-a-beacon");
    }
    if (features.incompat() != 0 || features.compat() != 0) {
      throw new IllegalStateException("No constant names the feature bits of " + features);
    }
    if (features.readOnlyCompat() != 0) {
      add(declared.named("StoreFeatures.", features.readOnlyCompat()));
    }
  }

  /** The page image of the frame at {@code offset}: a length and that many stored bytes. */
  private byte[] image(final long offset) throws IOException {
    final byte[] frame = new byte[file.getInt((int) offset)];
    file.get((int) offset + Integer.BYTES, frame);
    return decompress(frame);
  }

  private byte[] decompress(final byte[] frame) throws IOException {
    final ByteHandler handler = configuration.byteHandlePipeline;
    if (handler.supportsMemorySegments()) {
      try (ByteHandler.DecompressionResult result = handler.decompressScoped(nativeInput(frame, frame.length))) {
        return result.segment().toArray(ValueLayout.JAVA_BYTE);
      }
    }
    try (InputStream in = handler.deserialize(new ByteArrayInputStream(frame))) {
      return in.readAllBytes();
    }
  }

  private MemorySegment nativeInput(final byte[] bytes, final int length) {
    MemorySegment.copy(bytes, 0, input, ValueLayout.JAVA_BYTE, 0L, length);
    return input.asSlice(0, length);
  }

  private void page(final long offset, final byte[] image) throws IOException {
    final PageKind kind = PageKind.getKind(image[0]);
    add("PageKind." + kind.name());
    add("BinaryEncodingVersion.V" + image[1]);
    if ((image[2] & declared.value("PageExtensions.FLAG_EXTENSION_BLOCK")) != 0) {
      add("PageExtensions.FLAG_EXTENSION_BLOCK");
      if (kind == PageKind.REVISIONROOTPAGE) {
        add(declared.named("PageExtensions.REVISION_ROOT_", image[4]));
      }
    }
    switch (kind) {
      case KEYVALUELEAFPAGE, ROW_PAGE, NODE_HISTORY_PAGE, OVERFLOWPAGE -> {
        // These kinds hold no child references.
      }
      default -> {
        final Page page = decode(image);
        try {
          final List<PageReference> references = page.getReferences();
          if (kind == PageKind.HOT_LEAF_PAGE) {
            if (!references.isEmpty()) {
              // A bare key: the entry that owns the side page holds its checksum.
              add("reference:side-page");
            }
          } else {
            referenceBlock(references);
          }
        } finally {
          page.close(); // a leaf holds a frame
        }
      }
    }
    switch (kind) {
      case KEYVALUELEAFPAGE -> recordPage(image);
      case ROW_PAGE -> rowPages.add(image);
      case SHAPE_TABLE_PAGE -> {
        newestShapes = offset;
        if (((ShapeTablePage) decode(image)).olderSegments() > 0) {
          add("shape-table:older-segments");
        }
      }
      case NODE_HISTORY_PAGE -> nodeHistory(image);
      case HOT_LEAF_PAGE -> hotLeaf(image);
      case HOT_INDIRECT_PAGE -> {
        final HOTIndirectPage page = (HOTIndirectPage) decode(image);
        add("HOTIndirectPage.NodeType." + page.getNodeType());
        add("HOTIndirectPage.LayoutType." + page.getLayoutType());
      }
      case OVERFLOWPAGE -> {
        flags("PageKind.FLAG_OVERFLOW_", image[2]);
        if ((image[2] & declared.value("PageKind.FLAG_OVERFLOW_PAYLOAD_COMPRESSED")) != 0) {
          add("overflow-codec:" + image[3 + 2 * Integer.BYTES]);
        }
        payload(((OverflowPage) decode(image)).getDataBytes());
      }
      case INDIRECTPAGE -> add("reference-delegate:" + image[3]);
      default -> {
      }
    }
  }

  /** The children of a page in its reference block (FMT-228); a block has one hash form. */
  private void referenceBlock(final List<PageReference> children) {
    boolean stored = false;
    boolean checksum = false;
    for (final PageReference child : children) {
      if (child != null) {
        stored = true;
        checksum |= child.hasHash();
        reference(child);
      }
    }
    if (stored) {
      hashForm(checksum, "SerializationType.HASH_FORM_XXH3_64_OF_HEAD");
    }
  }

  private void hashForm(final boolean checksum, final String formOfAChecksum) {
    add(checksum
        ? formOfAChecksum
        : "SerializationType.HASH_FORM_NONE");
  }

  /**
   * The image of a page that can have older fragments, positioned at its first field: behind the
   * envelope, its extension block and its checksum list (FMT-249).
   */
  private BytesIn<?> fields(final byte[] image) {
    final BytesIn<?> in = Bytes.wrapForRead(image);
    in.skip(3);
    if ((image[2] & declared.value("PageExtensions.FLAG_EXTENSION_BLOCK")) != 0) {
      in.skip(in.readStopBit());
    }
    if ((image[2] & declared.value("OlderFragmentChecksums.FLAG")) != 0) {
      add("OlderFragmentChecksums.FLAG");
      in.skip((long) Byte.toUnsignedInt(in.readByte()) * Long.BYTES);
    }
    return in;
  }

  /** How a reference names its target. */
  private void reference(final PageReference reference) {
    if (reference.getKey() < 0) {
      add("ReferenceBlock.FLAG_SPECIAL");
      return;
    }
    if (!reference.hasHash()) {
      add("reference:no-checksum");
    }
    add(reference.getPageFragments().isEmpty()
        ? "reference:whole-page"
        : "reference:fragments");
  }

  private Page decode(final byte[] image) throws IOException {
    return persister.deserializePage(configuration, Bytes.wrapForRead(image), SerializationType.DATA);
  }

  /** Adds every constant with {@code prefix} whose bits are all set in {@code stored}. */
  private void flags(final String prefix, final int stored) {
    for (final String name : declared.names()) {
      if (name.startsWith(prefix) && (stored & declared.value(name)) == declared.value(name)) {
        add(name);
      }
    }
  }

  private void chunkCodec(final int codec) {
    add(codec == declared.value("ChunkedBodyConfig.CODEC_STORED")
        ? "ChunkedBodyConfig.CODEC_STORED"
        : "chunk-codec:" + codec);
  }

  private void add(final String form) {
    forms.add(form);
  }

  // ------------------------------------------------------------------------------- record pages

  private void recordPage(final byte[] image) throws IOException {
    final int envelope = image[2];
    final boolean chunked = (envelope & declared.value("ChunkedBodyConfig.FLAG_CHUNKED_BODY")) != 0;
    if (chunked) {
      add("ChunkedBodyConfig.FLAG_CHUNKED_BODY");
    }
    if ((envelope & declared.value("PageKind.1.FLAG_OVERFLOW_SLOT_SIDECAR")) != 0) {
      add("PageKind.1.FLAG_OVERFLOW_SLOT_SIDECAR");
    }
    final MemorySegment segment = MemorySegment.ofArray(image);
    final BytesIn<?> prefix = Bytes.wrapForRead(segment);
    prefix.readByte();
    final long[] probe = new long[6];
    final long regions = PageKind.KEYVALUELEAFPAGE.probeRegionTableOffset(prefix, probe, null);
    regionTable(Bytes.wrapForRead(segment.asSlice(regions)));

    final KeyValueLeafPage page = (KeyValueLeafPage) persister.deserializePageLazily(configuration,
        Bytes.wrapForRead(image), SerializationType.DATA, null);
    try {
      add("IndexType." + page.getIndexType().name());
      for (final int slot : page.populatedSlots()) {
        final int kind = page.getSlotNodeKindId(slot);
        // Kind 0 marks a record whose own first byte names its kind.
        final MemorySegment record = kind == 0
            ? page.getSlot(slot)
            : null;
        add("NodeKind." + NodeKind.getKind(record == null
            ? (byte) kind
            : record.get(ValueLayout.JAVA_BYTE, 0)).name());
        if (record != null) {
          pathClass(Bytes.wrapForRead(record), page.getPageKey() * PageLayout.SLOT_COUNT + slot);
        }
      }
      recordsOutside(page);
      if (page.getFsstSymbolTableId() != KeyValueLeafPage.NO_FSST_SYMBOL_TABLE_ID) {
        add("PageKind.FSST_SYMBOL_TABLE_REFERENCE_MARKER");
      }
      if (page.populatedSlotCount() == PageLayout.SLOT_COUNT) {
        add("extreme:full-record-page");
      }
    } finally {
      page.close();
    }
    body(image, chunked);
  }

  /** The row pages. A shape has its number for ever, so the last table of the file serves all (FMT-270). */
  private void rowPages() throws IOException {
    if (rowPages.isEmpty()) {
      return;
    }
    final ShapeTable shapes = ShapeFixture.read(ShapeTable.EMPTY, new PageReference().setKey(newestShapes), reference -> {
      try {
        return (ShapeTablePage) decode(image(reference.getKey()));
      } catch (final IOException e) {
        throw new UncheckedIOException(e);
      }
    });
    for (final byte[] image : rowPages) {
      flags("RowPageImage.FLAG_", image[2]);
      final KeyValueLeafPage page = (KeyValueLeafPage) decode(image);
      try {
        page.openRows(shapes);
        final RowPage rows = Objects.requireNonNull(page.rows());
        final byte[] body = new byte[rows.bodyBytes(0) + Long.BYTES];
        rows.copyBody(0, body);
        flags("RowPageLayout.FLAG_", body[0]);
        RowPageForms.read(body, rows.bodyBytes(0), rows.pageKey(), shapes, this::add);
        recordsOutside(page);
        add("IndexType." + page.getIndexType().name());
        if (rows.coveredSlots() == PageLayout.SLOT_COUNT) {
          add("extreme:full-row-page");
        }
      } finally {
        page.close();
      }
    }
  }

  /** The flag of FMT-506, if the record is that of a path class. */
  private void pathClass(final BytesIn<?> record, final long recordKey) {
    if (NodeKind.getKind(record.readByte()) == NodeKind.PATH
        && ((PathNode) NodeKind.PATH.deserialize(record, recordKey, null, configuration)).isNameRepeated()) {
      add("path-node:repeated-name");
    }
  }

  /** The records of a page that lie on pages of their own. */
  private void recordsOutside(final KeyValueLeafPage page) throws IOException {
    for (final Map.Entry<Long, PageReference> entry : page.getReferencesMap().entrySet()) {
      final PageReference overflow = entry.getValue();
      final OverflowPage overflowRecord = (OverflowPage) decode(image(overflow.getKey()));
      final String kind = NodeKind.getKind(overflowRecord.getDataBytes()[0]).name();
      add("NodeKind." + kind);
      add("outside-its-page:" + kind);
      pathClass(Bytes.wrapForRead(overflowRecord.getDataBytes()), entry.getKey());
      reference(overflow);
      hashForm(overflow.hasHash(), "SerializationType.HASH_FORM_CRC32C");
    }
  }

  // --------------------------------------------------------------------------- node-history pages

  /** The lanes of FMT-241 and FMT-244, read in the order of their tables. */
  private void nodeHistory(final byte[] image) throws IOException {
    final KeyValueLeafPage page = (KeyValueLeafPage) decode(image);
    try {
      add("IndexType." + page.getIndexType().name());
      recordsOutside(page);
    } finally {
      page.close();
    }
    flags("NodeHistoryFrame.FLAG_", image[2]);
    final ByteBuffer in =
        ByteBuffer.wrap(image).order(ByteOrder.LITTLE_ENDIAN).position((int) fields(image).position());
    varint(in); // page key
    varint(in); // page revision
    in.getLong(); // salt
    final int runs = varint(in) + varint(in) + varint(in) + varint(in);
    final int shortLists = varint(in);
    int firstWidth = 0;
    int deltas = 0;
    int deltaWidth = 0;
    if (shortLists > 0) {
      add("node-history:short-lists");
      varint(in); // smallest first revision
      firstWidth = in.get();
      deltas = varint(in);
      deltaWidth = deltas > 0
          ? in.get()
          : 0;
    }
    int longLists = 0;
    int longBytes = 0;
    if ((image[2] & declared.value("NodeHistoryFrame.FLAG_LONG_LISTS")) != 0) {
      longLists = varint(in);
      longBytes = varint(in);
    }
    int joined = 0;
    int common = 0;
    if ((image[2] & declared.value("NodeHistoryFrame.FLAG_JOINED_LISTS")) != 0) {
      joined = varint(in);
      common = varint(in);
    }
    final boolean removed = (image[2] & declared.value("NodeHistoryFrame.FLAG_REMOVED")) != 0;
    skipLane(in, runs, bits(shortLists + longLists + joined + (removed
        ? 1
        : 0)));
    skipLane(in, shortLists, firstWidth);
    if (deltas > 0) {
      skipLane(in, shortLists + 1, bits(deltas));
      skipLane(in, deltas, deltaWidth);
    }
    final int listedStarts = 128;
    add(runs > listedStarts
        ? "node-history:map-of-starts"
        : "node-history:list-of-starts");
    in.position(in.position() + Math.min(runs, listedStarts));
    if (longBytes > 0) {
      final int lists = longLists + joined + common;
      final int endWidth = bits(longBytes);
      final int endsAt = in.position();
      skipLane(in, lists + 1, endWidth);
      skipLane(in, joined, bits(common - 1));
      final int bytesAt = in.position();
      for (int list = 0; list < lists; list++) {
        packedHistory(in.position(bytesAt + laneValue(image, endsAt, endWidth, list)),
            bytesAt + laneValue(image, endsAt, endWidth, list + 1));
      }
      if (in.position() != bytesAt + longBytes) {
        throw new IllegalStateException("The lists of a node-history page end at " + in.position());
      }
    }
  }

  /** The blocks of one long list. */
  private void packedHistory(final ByteBuffer in, final int end) {
    final int gapsInGroup = 32;
    int rest = varint(in) - 1;
    varint(in); // first revision
    while (rest > 0) {
      final int head = in.get();
      final int width = head & 0x1f;
      final boolean repeats = (head & 0x40) != 0;
      int held = Math.min(rest, gapsInGroup);
      int covered = held;
      if (repeats) {
        final int period = in.get();
        final boolean firstAlone = (period & 0x40) != 0;
        held = (period & 0x3f) + (firstAlone
            ? 1
            : 0);
        covered = Math.min(rest, gapsInGroup * in.get());
        add(firstAlone
            ? "packed-history:repetition-behind-the-first-gap"
            : "packed-history:repetition");
      }
      if ((head & 0x20) != 0) {
        add("packed-history:outliers");
        final int outlierWidth = in.get();
        final int outliers = in.get();
        skipLane(in, held, width);
        skipLane(in, outliers, 5 + outlierWidth);
      } else {
        add("packed-history:one-width");
        skipLane(in, held, width);
      }
      rest -= covered;
    }
    if (in.position() != end) {
      throw new IllegalStateException("A packed history ends at " + in.position() + " and not at " + end);
    }
  }

  /** An unsigned LEB128 integer of at most 31 bits; the high bits of a longer one are dropped. */
  private static int varint(final ByteBuffer in) {
    long value = 0;
    byte next;
    int shift = 0;
    do {
      next = in.get();
      value |= (long) (next & 0x7f) << shift;
      shift += 7;
    } while (next < 0);
    return (int) value;
  }

  private static int bits(final int value) {
    return Integer.SIZE - Integer.numberOfLeadingZeros(value);
  }

  private static void skipLane(final ByteBuffer in, final int values, final int width) {
    in.position(in.position() + Math.ceilDiv(values * width, Byte.SIZE));
  }

  /** Value {@code index} of a packed lane, one bit after the other. */
  private static int laneValue(final byte[] image, final int lane, final int width, final int index) {
    int value = 0;
    for (int bit = 0; bit < width; bit++) {
      final int at = index * width + bit;
      value |= (image[lane + (at >>> 3)] >>> (at & 7) & 1) << bit;
    }
    return value;
  }

  // ------------------------------------------------------------------------- bodies of record pages

  /** The body between the prefix and the region table: codec and structural columns. */
  private void body(final byte[] image, final boolean chunked) {
    final BytesIn<?> in = fields(image);
    Utils.getVarLong(in);
    in.readInt();
    in.readByte();
    final byte[] header = new byte[PageLayout.DISK_HEADER_BITMAP_SIZE];
    in.read(header);
    flags("PageLayout.FLAG_", PageLayout.getFlags(header));
    final int populated = in.readInt();
    final int heapBytes = in.readInt();
    final int templates = in.readByte() & 0xFF;
    int structural = 0;
    int extended = 0;
    if (templates > 0) {
      add("record-body:templates");
      structural = in.readByte();
      flags("PageKind.STRUCT_FLAG_", structural);
      if ((structural & declared.value("PageKind.STRUCT_FLAG_EXTENDED")) != 0) {
        extended = in.readByte();
        flags("PageKind.EXT_FLAG_", extended);
      }
    } else {
      add("record-body:inline");
    }
    final int templateBytes = in.readInt();
    final MemorySegment meta;
    if (chunked) {
      Utils.getVarLong(in);
      in.readInt();
      final int rawLength = in.readInt();
      final int encodedLength = in.readInt();
      final int codec = in.readByte();
      in.readLong();
      final int chunks = in.readByte() & 0xFF;
      chunkCodec(codec);
      if (chunks > 1) {
        add("record-body:several-chunks");
      }
      for (int chunk = 0; chunk < chunks; chunk++) {
        in.skip(2L * Short.BYTES + 2L * Integer.BYTES);
        chunkCodec(in.readByte());
        in.skip(Long.BYTES);
      }
      meta = decodeBody(in, codec, encodedLength).asSlice(0, rawLength);
    } else {
      final int length = in.readInt();
      final int codec = in.readByte();
      add("body-codec:" + codec);
      final MemorySegment body = decodeBody(in, codec, length);
      meta = body.asSlice(0, body.byteSize() - heapBytes);
    }
    if (templates > 0) {
      metadata(meta, structural, extended, populated, templateBytes);
    }
  }

  /** The returned view is consumed by metadata() before any subsequent decode or region read. */
  MemorySegment decodeBody(final BytesIn<?> in, final int codec, final int length) {
    final byte[] encoded = new byte[length + DECODER_SLACK];
    for (int i = 0; i < length; i++) {
      encoded[i] = in.readByte();
    }
    final MemorySegment out = output;
    if (codec == 1) {
      final int decoded = lz4.decompressSegment(nativeInput(encoded, length), out, length);
      return out.asSlice(0, decoded);
    }
    final int decoded = switch (codec) {
      case 0 -> ZeroRunByteCodec.decode(encoded, 0, length, out, 0L);
      case 2 -> ByteRunCodec.decode(encoded, 0, length, out, 0L);
      case 3 -> SirixLZ77Codec.decode(encoded, 0, length, out, 0L);
      default -> {
        if (codec != declared.value("ChunkedBodyConfig.CODEC_STORED")) {
          throw new IllegalStateException("Unknown body codec " + codec);
        }
        MemorySegment.copy(encoded, 0, out, ValueLayout.JAVA_BYTE, 0L, length);
        yield length;
      }
    };
    return out.asSlice(0, decoded);
  }

  /** The columns the body stages before its records, in the order the decoder reads them. */
  private void metadata(final MemorySegment meta, final int structural, final int extended, final int populated,
      final int templateBytes) {
    long at = (long) PageLayout.COMPACT_DIR_ENTRY_SIZE * populated;
    at += templateBytes + populated;
    if ((structural & declared.value("PageKind.STRUCT_FLAG_HASH_ELISION")) != 0) {
      at += populated + 7 >>> 3;
    }
    if ((structural & declared.value("PageKind.STRUCT_FLAG_PARENT_KEY_COLUMN")) != 0) {
      at = structuralColumn(meta, at);
    }
    if ((extended & declared.value("PageKind.EXT_FLAG_RIGHT_SIB_COLUMN")) != 0) {
      at = structuralColumn(meta, at);
    }
    if ((extended & declared.value("PageKind.EXT_FLAG_LEFT_SIB_COLUMN")) != 0) {
      at = structuralColumn(meta, at);
    }
    if ((structural & declared.value("PageKind.STRUCT_FLAG_PATH_NODE_KEY_COLUMN")) != 0) {
      final int length = bigEndianInt(meta, at);
      final byte[] column = meta.asSlice(at + Integer.BYTES, length).toArray(ValueLayout.JAVA_BYTE);
      if (PathNodeKeyRegion.expandedSize(column, length) > 0) {
        add("PathNodeKeyRegion.COMPACT_MARKER");
        flags("PathNodeKeyRegion.FLAG_", column[1]);
      } else {
        add("path-node-key-column:plain");
      }
      at += Integer.BYTES + length;
    }
    final boolean derived = (structural & declared.value("PageKind.STRUCT_FLAG_DERIVED_ELISION")) != 0;
    if (derived && (structural & declared.value("PageKind.STRUCT_FLAG_VALUE_ELISION")) != 0) {
      flags("ElisionDeriver.VE_FLAG_", meta.get(ValueLayout.JAVA_BYTE, at));
    }
  }

  private long structuralColumn(final MemorySegment meta, final long at) {
    flags("StructuralKeyColumnCodec.FLAG_", meta.get(ValueLayout.JAVA_BYTE, at + Integer.BYTES));
    return at + Integer.BYTES + bigEndianInt(meta, at);
  }

  private static int bigEndianInt(final MemorySegment segment, final long at) {
    return segment.get(ValueLayout.JAVA_INT_UNALIGNED.withOrder(ByteOrder.BIG_ENDIAN), at);
  }

  private void regionTable(final BytesIn<?> in) {
    final int count = in.readInt();
    for (int region = 0; region < count; region++) {
      final byte kind = in.readByte();
      final byte codec = in.readByte();
      final int rawLength = in.readInt();
      final String name = declared.named("RegionTable.KIND_", kind);
      add(name);
      add("region-codec:" + codec);
      final int length = codec == 0
          ? rawLength
          : in.readInt();
      final byte[] encoded = new byte[length + DECODER_SLACK];
      for (int i = 0; i < length; i++) {
        encoded[i] = in.readByte();
      }
      final MemorySegment payload = output;
      if (codec == 0) {
        MemorySegment.copy(encoded, 0, payload, ValueLayout.JAVA_BYTE, 0L, length);
      } else {
        SirixLZ77Codec.decode(encoded, 0, length, payload, 0L);
      }
      if (rawLength > 0) {
        region(name, payload.asSlice(0, rawLength));
      }
    }
  }

  private void region(final String kind, final MemorySegment payload) {
    final byte first = payload.get(ValueLayout.JAVA_BYTE, 0);
    final byte second = payload.byteSize() > 1
        ? payload.get(ValueLayout.JAVA_BYTE, 1)
        : 0;
    switch (kind) {
      case "RegionTable.KIND_NUMBER" -> {
        add(declared.named("NumberRegion.ENC_", first));
        add(declared.named("NumberRegion.TAG_KIND_", second));
      }
      case "RegionTable.KIND_STRING" -> {
        add(declared.named("StringRegion.ENC_", first));
        add(declared.named("StringRegion.TAG_KIND_", second));
        if (Objects.requireNonNull(new StringRegion.Header().parseInto(payload)).encodingKind == declared.value(
            "StringRegion.ENC_DICT_BITPACKED_ZM_ELEMENTS")
            && first == declared.value("StringRegion.ENC_VARINT_FRAMED")) {
          add("StringRegion.FLAG_ELEMENTS_STAGED");
        }
        stringLanes(payload);
      }
      case "RegionTable.KIND_BOOLEAN" -> {
        add(declared.named("BooleanRegion.ENC_", first));
        add(declared.named("BooleanRegion.TAG_KIND_", second));
      }
      case "RegionTable.KIND_DOUBLE" -> {
        add(declared.named("DoubleRegion.VERSION_", first));
        final DoubleRegion.Header header = Objects.requireNonNull(new DoubleRegion.Header().parseInto(payload));
        for (int tag = 0; tag < header.dictSize; tag++) {
          add(declared.named("DoubleRegion.ENC_", header.tagEnc[tag]));
        }
      }
      case "RegionTable.KIND_NUMBER_ZONEMAP" -> add(declared.named("NumberZoneMapRegion.VERSION_", first));
      case "RegionTable.KIND_RECORD_ORDINAL" -> add(declared.named("RecordOrdinalRegion.VERSION_", first));
      case "RegionTable.KIND_STRING_DICT_SKETCH" -> add(declared.named("StringDictSketch.VERSION", first));
      default -> {
      }
    }
  }

  /** The lane each path of a string region chose. */
  private void stringLanes(final MemorySegment payload) {
    final StringRegion.Header header = Objects.requireNonNull(new StringRegion.Header().parseInto(payload));
    for (int tag = 0; tag < header.parentDictSize; tag++) {
      if (header.parentDict[tag] == declared.value("StringRegion.TAG_ORPHAN_ELEMENTS")) {
        add("StringRegion.TAG_ORPHAN_ELEMENTS");
      }
      if (header.tagTemporal[tag]) {
        add("string-lane:temporal");
        add(declared.named("TemporalTextCodec.FORM_", header.tagTemporalForm[tag]));
      } else if (header.tagGlobal[tag]) {
        add("string-lane:dictionary-of-the-resource");
      } else if (header.tagPlainLane[tag]) {
        add("string-lane:plain");
      } else {
        add("string-lane:dictionary-of-the-page");
      }
    }
  }

  // -------------------------------------------------------------------------------- index pages

  private void hotLeaf(final byte[] image) throws IOException {
    flags("HOTLeafPage.FLAG_", image[2]);
    sections(image);
    final HOTLeafPage leaf = (HOTLeafPage) decode(image);
    try {
      final IndexType index = leaf.getIndexType();
      add("IndexType." + index.name());
      for (int entry = 0; entry < leaf.getEntryCount(); entry++) {
        final byte[] value = leaf.getValue(entry);
        final byte[] key = leaf.getKey(entry);
        if (index != IndexType.PROJECTION && index != IndexType.CHANGE_LOG && index != IndexType.TEMPORAL_AGGREGATE
            && PostingDeltas.isDelta(ByteBuffer.wrap(key).getInt(key.length - Integer.BYTES) & 0xFFFFFFFFL)) {
          add("PostingDeltas.DELTA_FLAG");
        }
        if (value == null || value.length == 0) {
          add("hot-leaf:empty-value");
          continue;
        }
        switch (index) {
          case CAS -> {
            // An eight-byte path class precedes the two-byte type of the value.
            add(declared.named("CASKeySerializer.TYPE_", ByteBuffer.wrap(key).getShort(Long.BYTES)));
            posting(value);
          }
          case NAME -> {
            // The chunk number follows the name; a name cut at the longest key ends with the marker.
            if (key[key.length - Integer.BYTES - 1] == (byte) declared.value("NameKeySerializer.TRUNCATION_MARKER")) {
              add("NameKeySerializer.TRUNCATION_MARKER");
            }
            posting(value);
          }
          case PATH, VALIDTIME -> posting(value);
          case CHANGE_LOG -> {
            if (key[0] == declared.value("ChangeLogStorage.FLAG_BLOCKS")) {
              // Part 0 is the directory of the block; rows that do not fit there lie in parts of their own.
              add(ByteBuffer.wrap(key).getShort(Long.BYTES) == 0
                  ? "ChangeLogStorage.FLAG_BLOCKS"
                  : "change-log-flags:rows-outside-the-directory");
            } else {
              payload(value);
            }
          }
          case TEMPORAL_AGGREGATE -> {
            // A part slot: 3, the part id and the chunk number; the first chunk begins with the kind.
            if (key[0] == 3 && key.length == 3 + key[1] && key[key.length - 1] == 0) {
              add("aggregate-part:" + value[0]);
            } else {
              payload(value);
            }
          }
          default -> payload(value);
        }
      }
    } finally {
      leaf.close();
    }
  }

  /** The forms byte in front of the sections (FMT-233). */
  private void sections(final byte[] image) {
    final BytesIn<?> in = fields(image);
    in.readStopBit(); // page key
    in.readInt(); // revision
    in.readByte(); // index type
    in.skip(Short.toUnsignedInt(in.readShort())); // common prefix
    if ((in.readInt() & Integer.MAX_VALUE) == 0) {
      add("hot-leaf:no-entry");
      return;
    }
    final int formByte = in.readByte();
    add(declared.named("HOTLeafBody.KEY_", formByte & 0xf));
    add(declared.named("HOTLeafBody.VALUE_", formByte >>> 4 & 0xf));
  }

  private void posting(final byte[] value) {
    add(declared.named(PackedGaps.isLong(value[0])
        ? "PackedGaps."
        : "NodeReferencesSerializer.", value[0]));
  }

  /** The self-describing blocks of an index: each begins with a magic number of its own. */
  private void payload(final byte[] value) {
    final ByteBuffer little = ByteBuffer.wrap(value).order(ByteOrder.LITTLE_ENDIAN);
    for (int at = 0; at + Integer.BYTES < value.length && at <= 2 * Long.BYTES + Integer.BYTES; at++) {
      final int word = little.getInt(at);
      for (final String magic : magics) {
        final int wanted = (int) declared.value(magic);
        if (word == wanted || Integer.reverseBytes(word) == wanted) {
          add(magic);
          version(magic, value, at + Integer.BYTES);
          block(magic, value, at + Integer.BYTES);
        }
      }
    }
    if (value.length > 5 && little.getInt(
        value.length - Integer.BYTES) == (int) declared.value("ProjectionIndexRowGroupPage.PRESENCE_TAIL_MAGIC")) {
      add("ProjectionIndexRowGroupPage.PRESENCE_TAIL_MAGIC");
    }
  }

  /** Adds the version constant of a block when the byte or word behind its magic number holds it. */
  private void version(final String magic, final byte[] value, final int at) {
    final String type = magic.substring(0, magic.lastIndexOf('.') + 1);
    final ByteBuffer buffer = ByteBuffer.wrap(value);
    for (final String name : List.of(magic.replaceFirst("MAGIC$", "VERSION"), type + "VERSION", type + "FORMAT",
        type + "FORMAT_VERSION", type + "SCHEME", type + "PREFIX_SCHEME")) {
      if (declared.names().contains(name) && (value[at] == declared.value(name)
          || at + Integer.BYTES <= value.length && buffer.getInt(at) == declared.value(name))) {
        add(name);
      }
    }
  }

  /**
   * What the entry of a column in a descriptor says about its values; one bit has a meaning for each
   * kind.
   */
  private void columnFlags(final String kind, final byte[] descriptor, final int column) {
    final int entry =
        RowGroupDescriptor.entryIndexOf(descriptor, ProjectionIndexColumnSegmentCodec.bodyColumnSegmentId(column));
    if (entry < 0) {
      return;
    }
    // An open row group is described as the reader merges it, and no page holds that body.
    if (RowGroupDescriptor.rowCount(descriptor) > 0 && !RowGroupDescriptor.isTailed(descriptor)
        && INTEGER_COLUMNS.contains(kind)) {
      integerBodies.put(RowGroupDescriptor.entryContentHash(descriptor, entry),
          RowGroupDescriptor.rowCount(descriptor));
    }
    final byte flags = RowGroupDescriptor.entryColFlags(descriptor, entry);
    for (final String flag : List.of("UNREPRESENTABLE", "NON_INTEGRAL", "PURE_DOUBLE_SOURCE", "PURE_UTC_TIMESTAMP")) {
      final String form = "ProjectionIndexRowGroupPage.COLUMN_FLAG_" + flag;
      if ((flags & declared.value(form)) != 0
          && (!flag.startsWith("PURE") || flag.contains("UTC") == kind.endsWith("TIMESTAMP"))) {
        add(form);
      }
    }
  }

  /**
   * The selector of every integer lane (FMT-240): behind the flags, the bounds, the presence and the
   * base.
   */
  private void integerLanes() {
    integerBodies.forEach((checksum, rows) -> {
      final byte[] body = Objects.requireNonNull(bodies.get(checksum), "A descriptor names a body no page holds");
      final int presence = (int) declared.value("ProjectionIndexColumnSegmentCodec.BODY_PRESENCE_MARKER_OFFSET");
      final int presenceWords = body[presence] == 2
          ? Math.ceilDiv(rows, Long.SIZE)
          : 0;
      final int selector = body[presence + 1 + Long.BYTES * (presenceWords + 1)] & 0xFF;
      add(selector <= Long.SIZE
          ? "integer-lane:plain"
          : declared.named("ProjectionIntegerForms.SELECTOR_", selector));
    });
  }

  private void block(final String magic, final byte[] value, final int at) {
    switch (magic) {
      case "ProjectionIndexColumnSegmentCodec.SEGMENT_MAGIC" -> {
        add(declared.named("ProjectionIndexColumnSegmentCodec.SEGMENT_VERSION", value[at]));
        add(declared.named("ProjectionIndexColumnSegmentCodec.SEG_KIND_", value[at + 1]));
        if (value[at + 1] == declared.value("ProjectionIndexColumnSegmentCodec.SEG_KIND_DICT")) {
          add(declared.named("ProjectionIndexColumnSegmentCodec.DICT_MODE_", value[at + 2]));
        }
        if (value[at + 1] == declared.value("ProjectionIndexColumnSegmentCodec.SEG_KIND_BODY")) {
          final byte[] body = Arrays.copyOfRange(value, at - Integer.BYTES, value.length);
          bodies.put(ProjectionIndexColumnSegmentCodec.contentHash(body), body);
        }
        if (value[at + 1] == declared.value("ProjectionIndexColumnSegmentCodec.SEG_KIND_KEYS")) {
          final int marker =
              ProjectionKeysSegments.orderLabelMarker(Arrays.copyOfRange(value, at - Integer.BYTES, value.length));
          add(marker == 0
              ? "order-labels:plain"
              : declared.named("ProjectionIndexRowGroupCodec.ORDER_LABEL_MARKER_", marker));
        }
      }
      case "RowGroupDescriptor.MAGIC" -> {
        add(declared.named("RowGroupDescriptor.VERSION", value[at]));
        final int columns = ByteBuffer.wrap(value).order(ByteOrder.LITTLE_ENDIAN).getShort(at + 5);
        for (int column = 0; column < columns; column++) {
          final String kind = declared.named("ProjectionIndexRowGroupPage.COLUMN_KIND_", value[at + 23 + column]);
          add(kind);
          columnFlags(kind, Arrays.copyOfRange(value, at - Integer.BYTES, value.length), column);
        }
      }
      case "ProjectionIndexMetadata.MAGIC" -> {
        // The version byte says how the slots are laid out, the next one whether a commit gave the
        // projection up.
        add("projection-slot-layout:" + value[at]);
        if ((value[at + 1] & declared.value("ProjectionIndexMetadata.FLAG_STALE")) != 0) {
          add("ProjectionIndexMetadata.FLAG_STALE");
          add("ProjectionIndexMetadata.StaleReason."
              + ProjectionIndexMetadata.parse(Arrays.copyOfRange(value, at - Integer.BYTES, value.length))
                                       .staleReason());
        }
      }
      case "ProjectionIndexHOTStorage.BLOB_MAGIC" -> add(value[at + Integer.BYTES] < 0
          ? "ProjectionIndexHOTStorage.BLOB_INLINE_FLAG"
          : "projection-blob:referenced");
      case "ProjectionSortedLeaf.MAGIC" -> {
        if (value[at] == declared.value("ProjectionSortedDataBlock.SCHEME")) {
          add("ProjectionSortedDataBlock.SCHEME");
        }
      }
      default -> {
      }
    }
  }
}
