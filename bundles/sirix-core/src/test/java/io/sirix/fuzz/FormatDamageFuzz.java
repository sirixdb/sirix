package io.sirix.fuzz;

import com.sun.management.ThreadMXBean;
import io.brackit.query.jdm.Type;
import io.brackit.query.util.path.PathParser;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.StoreTextFiles;
import io.sirix.access.User;
import io.sirix.access.trx.node.AbstractResourceSession;
import io.sirix.access.trx.node.json.JsonIndexController;
import io.sirix.api.Database;
import io.sirix.api.RevisionInfo;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.axis.DescendantAxis;
import io.sirix.axis.temporal.RecordRevisionsLookup;
import io.sirix.exception.SirixCorruptionException;
import io.sirix.index.IndexDef;
import io.sirix.index.IndexDefs;
import io.sirix.index.IndexType;
import io.sirix.index.aggregate.AggregateSummary;
import io.sirix.index.aggregate.DerivedIndexMaintainer;
import io.sirix.index.aggregate.TemporalAggregateDeclarations;
import io.sirix.index.aggregate.TemporalAggregateDomain;
import io.sirix.index.aggregate.TemporalAggregateParts;
import io.sirix.index.aggregate.TemporalAggregateStorage;
import io.sirix.index.cas.CASFilter;
import io.sirix.index.changelog.ChangeLogSlab;
import io.sirix.index.changelog.ChangeLogStorage;
import io.sirix.index.interval.IntervalDomain;
import io.sirix.index.interval.ValidTimeIntervalIndexFactory;
import io.sirix.index.path.summary.PathSummaryReader;
import io.sirix.index.projection.ProjectionIndexHOTStorage;
import io.sirix.index.projection.ProjectionIndexMetadata;
import io.sirix.index.redblacktree.keyvalue.NodeReferences;
import io.sirix.page.PageConstants;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.settings.VersioningType;
import net.openhft.hashing.LongHashFunction;
import org.xml.sax.SAXException;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.PrintStream;
import java.lang.management.ManagementFactory;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.EnumMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.SplittableRandom;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.regex.Pattern;
import java.util.stream.Stream;

import static io.brackit.query.util.path.Path.parse;

/**
 * Damages one place of a store and classifies what every read answers afterwards. A test tool for
 * the on-disk format, not a test: it reports, and asserts nothing.
 *
 * <p>
 * It builds one store with several revisions, page fragments, overflow values, Dewey IDs, node
 * history and a PATH, CAS, NAME, VALIDTIME, PROJECTION and temporal-aggregate index, records what
 * each read answers, then repeats: restore the store, damage one place, open it as a new process
 * would, ask again, compare. A place is drawn from a stratum — a region of a file, such as the
 * length word or the image of the pages of one kind — so that rare page kinds are damaged as often
 * as common ones.
 *
 * <p>
 * The frame walk uses only the frame layout ({@code [u32 length][image]}, 8-byte aligned, the page
 * kind in the first image byte) and the fixed offsets of the file heads. It knows no page body, so
 * it runs unchanged on a build that changes one.
 *
 * <pre>
 * java [the JVM options of the test task] -cp [test class path] io.sirix.fuzz.FormatDamageFuzz \
 *     dir=/some/empty/directory trials=40 checksums=on seed=1 part=0/1 out=report.tsv
 * </pre>
 *
 * {@code checksums=off} clears {@code verifyChecksumsOnRead} in the settings, which shows what the
 * decoders find on their own. {@code only=REGEX} keeps the strata whose name matches ({@code _}
 * stands for a space), and {@code sweep=STRATUM} damages every byte of the newest region of one
 * stratum in turn instead of drawing at random; a byte whose damage changes no answer is a byte no
 * read uses. {@code versioning=TYPE} picks the versioning of the store when it is built. Damage
 * runs in a child process with a time limit, so an endless loop or a dead process is a result. To
 * run parts in parallel, build the store first with {@code trials=1 only=nothing}: the parts share
 * it.
 */
public final class FormatDamageFuzz {

  /** What a damaged store did, the most harmful last. */
  enum Outcome {
    /** Every read answered as before: no read used the damaged place, or it does not matter. */
    UNCHANGED,
    /** An index declined, so a query falls back to the document. */
    DECLINED,
    /** Refused because a checksum did not match. */
    REFUSED_CHECKSUM,
    /** Refused by a check that names what is wrong. */
    REFUSED,
    /** Stopped by an unchecked failure the decoder ran into, such as an index out of bounds. */
    RAW_FAILURE,
    /** A read allocated far more than it does on the undamaged store. */
    LARGE_ALLOCATION,
    /** A read answered something else and reported nothing. */
    WRONG_ANSWER, OUT_OF_MEMORY, NO_END, PROCESS_DIED
  }

  /** One read whose answer must not depend on damage. {@code null} means the index declined. */
  private interface Probe {
    String ask(JsonResourceSession session) throws Exception;
  }

  /**
   * A damageable place: {@code length} bytes at {@code start} of a file, in the stratum {@code name}.
   */
  record Region(String name, String file, int start, int length) {
  }

  /** One damage: {@code mask} is xored onto the byte, or two 32-byte records are exchanged. */
  record Damage(Region region, int offset, int mask) {
    static final int EXCHANGE_WITH_NEXT_RECORD = 0;
  }

  static final String RESOURCE = "records";
  static final int REVISIONS = 5;
  private static final int RECORDS = 700;
  private static final int SUPERBLOCK_BYTES = 64;
  private static final int BLOCK = 4096;
  private static final int RING_BYTES = 768;
  private static final int PAGES_START = 3 * BLOCK;
  private static final int REVISION_RECORD_BYTES = 32;
  private static final long LARGE_ALLOCATION_BYTES = 64L << 20;
  private static final int TIME_LIMIT_SECONDS = 20;
  private static final String[] DATA_FILES =
      {"resources/" + RESOURCE + "/data/", "resources/" + RESOURCE + DerivedIndexMaintainer.SUFFIX + "/data/"};

  private FormatDamageFuzz() {}

  // ---------------------------------------------------------------------------------------------
  // The store
  // ---------------------------------------------------------------------------------------------

  private static String records() {
    final SplittableRandom random = new SplittableRandom(42);
    final StringBuilder json = new StringBuilder("[");
    for (int i = 0; i < RECORDS; i++) {
      json.append(i == 0
          ? ""
          : ",")
          .append("{\"g\":")
          .append(i % 7)
          .append(",\"n\":")
          .append(random.nextInt(1_000_000))
          .append(",\"d\":")
          .append(i)
          .append(".25,\"ok\":")
          .append(i % 3 == 0)
          .append(",\"name\":\"name-")
          .append(Integer.toHexString(random.nextInt()))
          .append("\",\"none\":null,\"lo\":\"2024-01-")
          .append(10 + i % 20)
          .append("T00:00:00Z\",\"hi\":\"2024-1")
          .append(i % 3)
          .append("-01T00:00:00Z\"");
      if (i % 97 == 0) {
        // Above the largest record a page holds, so the value moves to an overflow page.
        json.append(",\"text\":\"")
            .append(("long text " + i + ' ').repeat(PageConstants.MAX_RECORD_SIZE / 10))
            .append('"');
      }
      json.append('}');
    }
    return json.append(']').toString();
  }

  /** Builds the store and waits until its derived resource holds the newest revision. */
  static void build(final Path directory, final VersioningType versioning) throws InterruptedException {
    Databases.createJsonDatabase(new DatabaseConfiguration(directory));
    try (Database<JsonResourceSession> database =
        Databases.openJsonDatabase(directory, new User("auditor", new UUID(1, 2)))) {
      database.createResource(ResourceConfiguration.newBuilder(RESOURCE)
                                                   .versioningApproach(versioning)
                                                   .useDeweyIDs(true)
                                                   .storeNodeHistory(true)
                                                   .buildPathStatistics(true)
                                                   .validTimePaths("lo", "hi")
                                                   .storeDiffs(false)
                                                   .build());
      try (JsonResourceSession session = database.beginResourceSession(RESOURCE);
          JsonNodeTrx writer = session.beginNodeTrx()) {
        writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(records()), JsonNodeTrx.Commit.NO);
        final JsonIndexController controller = session.getWtxIndexController(writer.getRevisionNumber());
        final IndexDef projection = IndexDefs.createProjectionIdxDef(parse("/[]", PathParser.Type.JSON),
            List.of(parse("/[]/g", PathParser.Type.JSON), parse("/[]/n", PathParser.Type.JSON),
                parse("/[]/lo", PathParser.Type.JSON), parse("/[]/hi", PathParser.Type.JSON),
                parse("/[]/name", PathParser.Type.JSON)),
            List.of(Type.LON, Type.LON, Type.STR, Type.STR, Type.STR), 0, IndexDef.DbType.JSON);
        controller.createIndexes(Set.of(projection, IndexDefs.createNameIdxDef(0, IndexDef.DbType.JSON),
            IndexDefs.createPathIdxDef(
                Set.of(parse("/[]/name", PathParser.Type.JSON), parse("/[]/n", PathParser.Type.JSON)), 0,
                IndexDef.DbType.JSON),
            IndexDefs.createCASIdxDef(false, Type.STR, Set.of(parse("/[]/name", PathParser.Type.JSON)), 0,
                IndexDef.DbType.JSON),
            IndexDefs.createValidTimeIdxDef(
                Set.of(parse("/[]/lo", PathParser.Type.JSON), parse("/[]/hi", PathParser.Type.JSON)), 0,
                IndexDef.DbType.JSON)),
            writer);
        TemporalAggregateDeclarations.declare(controller, writer, "/[]", List.of("g"),
            List.of("sum(n)", "min(n)", "max(n)"));
        writer.commit("revision 1", null);
        awaitDerivedResource(session, 1);
        for (int revision = 2; revision <= REVISIONS; revision++) {
          change(writer, revision);
          writer.commit("revision " + revision, null);
          awaitDerivedResource(session, revision);
        }
      }
    }
    Databases.clearGlobalCaches();
  }

  /**
   * Every revision gets its own aggregate only if the maintenance does not fall behind the commits.
   */
  private static void awaitDerivedResource(final JsonResourceSession session, final int revision)
      throws InterruptedException {
    final DerivedIndexMaintainer.Resource derived =
        Objects.requireNonNull(((AbstractResourceSession<?, ?>) session).getDerivedResource());
    final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(TIME_LIMIT_SECONDS);
    while (derived.maintainedRevision() < revision) {
      if (derived.failure() != null || System.nanoTime() > deadline) {
        throw new IllegalStateException("The derived resource did not reach revision " + revision, derived.failure());
      }
      Thread.sleep(5);
    }
  }

  /** Changes a few names and numbers in every part of the document, so later pages have fragments. */
  private static void change(final JsonNodeTrx writer, final int revision) {
    final List<Long> targets = new ArrayList<>();
    writer.moveToDocumentRoot();
    int seen = 0;
    for (final DescendantAxis axis = new DescendantAxis(writer); axis.hasNext();) {
      axis.nextLong();
      if ((writer.isStringValue() || writer.isNumberValue()) && seen++ % 211 == revision) {
        targets.add(writer.getNodeKey());
      }
    }
    for (final long target : targets) {
      writer.moveTo(target);
      if (writer.isNumberValue()) {
        writer.setNumberValue(revision * 1000 + (int) (target % 1000));
      } else if (writer.getValue().startsWith("name")) {
        writer.setStringValue("name-changed-" + revision + '-' + target);
      }
    }
  }

  // ---------------------------------------------------------------------------------------------
  // The reads
  // ---------------------------------------------------------------------------------------------

  private static Map<String, Probe> probes() {
    final Map<String, Probe> probes = new LinkedHashMap<>();
    probes.put("history", session -> {
      final StringBuilder answer = new StringBuilder().append(session.getMostRecentRevisionNumber());
      for (final RevisionInfo info : session.getHistory()) {
        answer.append(info.getRevision())
              .append(info.getRevisionTimestamp())
              .append(info.getCommitMessage())
              .append(info.getUser().getName())
              .append(info.getUser().getId());
      }
      return answer.toString();
    });
    for (int r = 1; r <= REVISIONS; r++) {
      final int revision = r;
      probes.put("document@" + r, session -> document(session, revision));
      probes.put("paths@" + r, session -> paths(session, revision));
      for (final IndexType type : List.of(IndexType.PATH, IndexType.CAS, IndexType.NAME)) {
        probes.put(type + "@" + r, session -> postings(session, revision, type));
      }
      probes.put("VALIDTIME@" + r, session -> validTime(session, revision));
      probes.put("PROJECTION@" + r, session -> projection(session, revision));
      if (r > 1) {
        probes.put("CHANGE_LOG@" + r, session -> changeLog(session, revision));
      }
      probes.put("AGGREGATE@" + r, session -> aggregate(session, revision));
    }
    return probes;
  }

  private static String document(final JsonResourceSession session, final int revision) {
    final StringBuilder answer = new StringBuilder(1 << 20);
    try (JsonNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx(revision)) {
      reader.moveToDocumentRoot();
      for (final DescendantAxis axis = new DescendantAxis(reader); axis.hasNext();) {
        final long key = axis.nextLong();
        answer.append(key)
              .append(reader.getKind())
              .append(reader.getParentKey())
              .append(',')
              .append(reader.getRightSiblingKey())
              .append(reader.getName())
              .append(reader.isStringValue() || reader.isNumberValue() || reader.isBooleanValue()
                  ? reader.getValue()
                  : "")
              .append(reader.getDeweyID());
        if (revision == REVISIONS) {
          answer.append(Arrays.toString(RecordRevisionsLookup.revisionsFor(reader, key)));
        }
      }
    }
    return answer.toString();
  }

  private static String paths(final JsonResourceSession session, final int revision) {
    final StringBuilder answer = new StringBuilder();
    try (PathSummaryReader summary = session.openPathSummary(revision)) {
      summary.moveToDocumentRoot();
      for (final DescendantAxis axis = new DescendantAxis(summary); axis.hasNext();) {
        answer.append(axis.nextLong()).append(summary.getName()).append(summary.getPath());
        answer.append(summary.getReferences()).append(summary.getLevel());
      }
    }
    return answer.toString();
  }

  private static String postings(final JsonResourceSession session, final int revision, final IndexType type) {
    final StringBuilder answer = new StringBuilder();
    try (StorageEngineReader reader = session.beginStorageEngineReader(revision)) {
      final JsonIndexController controller = session.getRtxIndexController(revision);
      final IndexDef definition = controller.getIndexes()
                                            .getIndexDefs()
                                            .stream()
                                            .filter(candidate -> candidate.getType() == type)
                                            .findFirst()
                                            .orElse(null);
      if (definition == null) {
        return null;
      }
      final Iterator<NodeReferences> entries = switch (type) {
        case PATH -> controller.openPathIndex(reader, definition, null);
        case NAME ->
          controller.openNameIndex(reader, definition, controller.createNameFilter(Set.of("g", "n", "name", "text")));
        default -> controller.openCASIndex(reader, definition, (CASFilter) null);
      };
      while (entries.hasNext()) {
        for (final var keys = entries.next().nodeKeyIterator(); keys.hasNext();) {
          answer.append(keys.next()).append(',');
        }
        answer.append(';');
      }
    }
    return answer.toString();
  }

  private static String validTime(final JsonResourceSession session, final int revision) {
    final List<Long> answer = new ArrayList<>();
    try (StorageEngineReader reader = session.beginStorageEngineReader(revision)) {
      final IntervalDomain domain = new IntervalDomain();
      final var tree = ValidTimeIntervalIndexFactory.createReaderTree(reader, 0, domain);
      tree.forEachRef(answer::add);
      for (int day = 1; day <= 28; day += 9) {
        answer.add(-1L);
        final List<Long> hits = new ArrayList<>();
        tree.stab(domain.point(Instant.parse("2024-01-%02dT00:00:00Z".formatted(day))), hits::add);
        Collections.sort(hits);
        answer.addAll(hits);
      }
    }
    return answer.toString();
  }

  private static String projection(final JsonResourceSession session, final int revision) {
    final LongHashFunction hash = LongHashFunction.xx3();
    final StringBuilder answer = new StringBuilder();
    try (StorageEngineReader reader = session.beginStorageEngineReader(revision)) {
      final ProjectionIndexMetadata metadata =
          ProjectionIndexMetadata.parse(ProjectionIndexHOTStorage.readMetadataBlob(reader, 0));
      if (metadata == null || metadata.isStale()) {
        return null;
      }
      for (final byte[] rowGroup : ProjectionIndexHOTStorage.readAllRowGroupsFromColumnSegmentSlots(reader, 0,
          metadata.rowGroupCount())) {
        answer.append(rowGroup.length).append(':').append(hash.hashBytes(rowGroup)).append(' ');
      }
    }
    return answer.toString();
  }

  private static String changeLog(final JsonResourceSession session, final int revision) {
    final StringBuilder answer = new StringBuilder();
    try (StorageEngineReader reader = session.beginStorageEngineReader(REVISIONS)) {
      final ChangeLogSlab slab = ChangeLogStorage.read(reader, 0, revision);
      answer.append(slab.revision()).append(slab.baseRevision()).append(Arrays.toString(slab.kinds()));
      for (final ChangeLogSlab.Entry entry : slab.entries()) {
        answer.append(entry.record()).append(Arrays.toString(entry.changed()));
        for (final ChangeLogSlab.Row row : Arrays.asList(entry.before(), entry.after())) {
          if (row != null) {
            answer.append(row.object)
                  .append(Arrays.toString(row.flags))
                  .append(Arrays.toString(row.numbers))
                  .append(Arrays.deepToString(row.text));
          }
        }
      }
    }
    return answer.toString();
  }

  private static String aggregate(final JsonResourceSession session, final int revision) {
    final StringBuilder answer = new StringBuilder();
    try (StorageEngineReader source = session.beginStorageEngineReader(revision)) {
      final StorageEngineReader derived = source.getDerivedIndexReader();
      final IndexDef definition =
          session.getRtxIndexController(revision).getIndexes().getIndexDef(0, IndexType.TEMPORAL_AGGREGATE);
      if (derived == null || definition == null) {
        return null;
      }
      final TemporalAggregateDomain domain = new TemporalAggregateDomain();
      final TemporalAggregateParts parts =
          new TemporalAggregateParts(definition.getTemporalAggregateSpec(), domain.height());
      try (TemporalAggregateStorage.Reader storage = new TemporalAggregateStorage.Reader(derived, 0)) {
        storage.groups(100, (key, group) -> {
          for (int month = 1; month <= 12; month += 4) {
            final AggregateSummary summary = parts.point(storage.parts(), group.parts(),
                domain.point(Instant.parse("2024-%02d-15T00:00:00Z".formatted(month))));
            answer.append(summary.count());
            if (summary.count() > 0) {
              answer.append(',').append(summary.sum(0)).append(',').append(summary.min(0)).append(summary.max(0));
            }
            answer.append(';');
          }
        });
      }
    }
    return answer.toString();
  }

  // ---------------------------------------------------------------------------------------------
  // The regions of the files
  // ---------------------------------------------------------------------------------------------

  /** Every damageable place of the store below {@code directory}. */
  static List<Region> regions(final Path directory) throws IOException {
    final List<Region> regions = new ArrayList<>();
    for (final String data : DATA_FILES) {
      if (Files.exists(directory.resolve(data + "sirix.data"))) {
        final String prefix = data.contains(DerivedIndexMaintainer.SUFFIX)
            ? "derived "
            : "";
        dataRegions(regions, prefix, data + "sirix.data", Files.readAllBytes(directory.resolve(data + "sirix.data")));
        final int length = (int) Files.size(directory.resolve(data + "sirix.revisions"));
        headRegions(regions, prefix + "revisions: ", data + "sirix.revisions");
        final int records = Math.min((length - BLOCK) / REVISION_RECORD_BYTES, REVISIONS + 1);
        regions.add(new Region(prefix + "revisions: records", data + "sirix.revisions", BLOCK,
            records * REVISION_RECORD_BYTES));
      }
    }
    try (Stream<Path> files = Files.walk(directory)) {
      for (final Path file : files.filter(Files::isRegularFile).sorted().toList()) {
        final String name = directory.relativize(file).toString().replace('\\', '/');
        final int length = (int) Files.size(file);
        if (length > 0 && !name.contains("/data/") && !name.endsWith(".lock")) {
          regions.add(new Region((name.contains(DerivedIndexMaintainer.SUFFIX)
              ? "derived file "
              : "file ")
              + (name.contains("/indexes/")
                  ? "index catalogue"
                  : file.getFileName().toString()),
              name, 0, length));
        }
      }
    }
    return regions;
  }

  private static void headRegions(final List<Region> regions, final String prefix, final String file) {
    regions.add(new Region(prefix + "superblock", file, 0, SUPERBLOCK_BYTES));
    regions.add(new Region(prefix + "superblock slot rest", file, SUPERBLOCK_BYTES, BLOCK - SUPERBLOCK_BYTES));
  }

  private static void dataRegions(final List<Region> regions, final String prefix, final String file,
      final byte[] bytes) {
    final ByteBuffer data = ByteBuffer.wrap(bytes).order(ByteOrder.LITTLE_ENDIAN);
    headRegions(regions, prefix + "data: ", file);
    for (int slot = BLOCK; slot < PAGES_START; slot += BLOCK) {
      final int used = Integer.BYTES + data.getInt(slot) + Long.BYTES;
      regions.add(new Region(prefix + "data: beacon", file, slot, used));
      regions.add(new Region(prefix + "data: beacon slot rest", file, slot + used, BLOCK - RING_BYTES - used));
      regions.add(new Region(prefix + "data: beacon ring", file, slot + BLOCK - RING_BYTES, RING_BYTES));
    }
    int at = PAGES_START;
    while (at + Integer.BYTES < bytes.length) {
      final int length = data.getInt(at);
      if (length == 0) {
        at += Long.BYTES;
        continue;
      }
      final int image = at + Integer.BYTES;
      if (length < 0 || length > bytes.length - image) {
        throw new IllegalStateException("No page frame at " + at + " of " + file + ": length " + length);
      }
      final String kind = "kind " + bytes[image];
      regions.add(new Region(prefix + "length of " + kind, file, at, Integer.BYTES));
      regions.add(new Region(prefix + "image of " + kind, file, image, length));
      final int end = image + length;
      at = Math.ceilDiv(end, Long.BYTES) * Long.BYTES;
      if (at > end && at <= bytes.length) {
        regions.add(new Region(prefix + "padding behind a page", file, end, at - end));
      }
    }
  }

  // ---------------------------------------------------------------------------------------------
  // Which places are damaged
  // ---------------------------------------------------------------------------------------------

  /**
   * {@code trials} damages per stratum; half of the damages of an image are in its first 64 bytes.
   */
  static List<Damage> draw(final List<Region> regions, final int trials, final long seed) {
    final SplittableRandom random = new SplittableRandom(seed);
    final Map<String, List<Region>> strata = new TreeMap<>();
    for (final Region region : regions) {
      strata.computeIfAbsent(region.name(), _ -> new ArrayList<>()).add(region);
    }
    final List<Damage> damages = new ArrayList<>();
    for (final List<Region> stratum : strata.values()) {
      for (int trial = 0; trial < trials; trial++) {
        final Region region = stratum.get(random.nextInt(stratum.size()));
        final int bound = trial % 2 == 0
            ? Math.min(SUPERBLOCK_BYTES, region.length())
            : region.length();
        damages.add(new Damage(region, random.nextInt(bound), 1 << random.nextInt(Byte.SIZE)));
      }
      if (stratum.getFirst().name().endsWith("records")) {
        for (int recordIndex = 1; recordIndex < REVISIONS; recordIndex++) {
          damages.add(
              new Damage(stratum.getFirst(), recordIndex * REVISION_RECORD_BYTES, Damage.EXCHANGE_WITH_NEXT_RECORD));
        }
      }
    }
    return damages;
  }

  /**
   * Every byte of the newest region of {@code name}, one damage of a random bit each, at most
   * {@code limit}.
   */
  static List<Damage> sweep(final List<Region> regions, final String name, final int limit, final long seed) {
    final Region region = regions.stream()
                                 .filter(candidate -> candidate.name().equals(name))
                                 .reduce((_, last) -> last)
                                 .orElseThrow(() -> new IllegalArgumentException("No region " + name));
    final SplittableRandom random = new SplittableRandom(seed);
    final List<Damage> damages = new ArrayList<>();
    for (int offset = 0; offset < Math.min(limit, region.length()); offset++) {
      damages.add(new Damage(region, offset, 1 << random.nextInt(Byte.SIZE)));
    }
    return damages;
  }

  static void damage(final Path directory, final Damage damage) throws IOException {
    final Path file = directory.resolve(damage.region().file());
    final byte[] bytes = Files.readAllBytes(file);
    final int at = damage.region().start() + damage.offset();
    if (damage.mask() == Damage.EXCHANGE_WITH_NEXT_RECORD) {
      final byte[] recordBytes = Arrays.copyOfRange(bytes, at, at + REVISION_RECORD_BYTES);
      System.arraycopy(bytes, at + REVISION_RECORD_BYTES, bytes, at, REVISION_RECORD_BYTES);
      System.arraycopy(recordBytes, 0, bytes, at + REVISION_RECORD_BYTES, REVISION_RECORD_BYTES);
    } else {
      bytes[at] ^= (byte) damage.mask();
    }
    Files.write(file, bytes);
  }

  // ---------------------------------------------------------------------------------------------
  // What happened
  // ---------------------------------------------------------------------------------------------

  /** An answer: a hash of what was read, or the outcome of a read that gave none. */
  record Answer(Outcome outcome, long hash, long allocated, String detail) {
  }

  static Outcome classify(final Throwable failure) {
    Throwable cause = failure;
    while (true) {
      if (cause instanceof OutOfMemoryError) {
        return Outcome.OUT_OF_MEMORY;
      }
      if (cause instanceof SirixCorruptionException
          || String.valueOf(cause.getMessage()).toLowerCase(Locale.ROOT).contains("checksum")) {
        return Outcome.REFUSED_CHECKSUM;
      }
      if (cause.getCause() == null || cause.getCause() == cause) {
        break;
      }
      cause = cause.getCause();
    }
    final String name = cause.getClass().getName();
    return name.startsWith("io.sirix") || name.startsWith("com.google.gson") || cause instanceof IOException
        || cause instanceof SAXException || cause instanceof IllegalStateException
        || cause.getClass() == IllegalArgumentException.class
            ? Outcome.REFUSED
            : Outcome.RAW_FAILURE;
  }

  private static Answer ask(final JsonResourceSession session, final Probe probe) {
    final ThreadMXBean threads = (ThreadMXBean) ManagementFactory.getThreadMXBean();
    final long before = threads.getCurrentThreadAllocatedBytes();
    try {
      final String answer = probe.ask(session);
      final long allocated = threads.getCurrentThreadAllocatedBytes() - before;
      return answer == null
          ? new Answer(Outcome.DECLINED, 0, allocated, "declined")
          : new Answer(Outcome.UNCHANGED, LongHashFunction.xx3().hashChars(answer), allocated, "");
    } catch (final Exception | Error failure) {
      return failed(failure, threads.getCurrentThreadAllocatedBytes() - before);
    }
  }

  private static Answer failed(final Throwable failure, final long allocated) {
    final StackTraceElement[] trace = failure.getStackTrace();
    return new Answer(classify(failure), 0, allocated, (failure + (trace.length == 0
        ? ""
        : " at " + trace[0])).replaceAll("\\s+", " "));
  }

  /** Opens the store as a new process would and asks every probe. */
  static Map<String, Answer> askAll(final Path directory) {
    final Map<String, Answer> answers = new LinkedHashMap<>();
    Databases.clearGlobalCaches();
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(directory);
        JsonResourceSession session = database.beginResourceSession(RESOURCE)) {
      probes().forEach((name, probe) -> answers.put(name, ask(session, probe)));
    } catch (final Exception | Error failure) {
      answers.put("open", failed(failure, 0));
    } finally {
      Databases.clearGlobalCaches();
    }
    return answers;
  }

  /** The most harmful difference between the answers of the damaged and the undamaged store. */
  static String compare(final Map<String, Answer> expected, final Map<String, Answer> actual) {
    Outcome worst = Outcome.UNCHANGED;
    String where = "";
    for (final Map.Entry<String, Answer> entry : actual.entrySet()) {
      final Answer answer = entry.getValue();
      final Answer before = expected.get(entry.getKey());
      Outcome outcome = answer.outcome();
      if (before != null && before.outcome() == outcome) {
        outcome = before.hash() == answer.hash()
            ? Outcome.UNCHANGED
            : Outcome.WRONG_ANSWER;
      }
      if (before != null && outcome.ordinal() < Outcome.LARGE_ALLOCATION.ordinal()
          && answer.allocated() > before.allocated() + LARGE_ALLOCATION_BYTES) {
        outcome = Outcome.LARGE_ALLOCATION;
      }
      if (outcome.ordinal() > worst.ordinal()) {
        worst = outcome;
        where = entry.getKey() + '\t' + answer.detail();
      }
    }
    return worst + "\t" + (where.isEmpty()
        ? "\t"
        : where);
  }

  static void copy(final Path from, final Path to) throws IOException {
    if (Files.exists(to)) {
      try (Stream<Path> old = Files.walk(to)) {
        for (final Path path : old.sorted(Collections.reverseOrder()).toList()) {
          Files.delete(path);
        }
      }
    }
    try (Stream<Path> files = Files.walk(from)) {
      for (final Path path : files.sorted().toList()) {
        if (!path.toString().endsWith(".lock")) {
          Files.copy(path, to.resolve(from.relativize(path).toString()), StandardCopyOption.REPLACE_EXISTING);
        }
      }
    }
  }

  /** Clears the checksum setting of the resource and of its derived resource. */
  static void switchChecksumsOff(final Path directory) throws IOException {
    for (final String data : DATA_FILES) {
      final Path settings = directory.resolve(data).resolveSibling("ressetting.obj");
      if (Files.exists(settings)) {
        final String text = Files.readString(settings);
        final String changed = text.replace("\"verifyChecksumsOnRead\":true", "\"verifyChecksumsOnRead\":false");
        if (changed.equals(text)) {
          throw new IllegalStateException("No checksum setting in " + settings);
        }
        StoreTextFiles.writeSettings(settings, changed);
      }
    }
  }

  // ---------------------------------------------------------------------------------------------
  // The two processes
  // ---------------------------------------------------------------------------------------------

  private static List<Damage> plan(final Map<String, String> options, final Path pristine) throws IOException {
    final long seed = Long.parseLong(options.getOrDefault("seed", "1"));
    final int trials = Integer.parseInt(options.getOrDefault("trials", "20"));
    final Pattern only = Pattern.compile(options.getOrDefault("only", ".*").replace('_', ' '));
    final List<Region> regions =
        regions(pristine).stream().filter(region -> only.matcher(region.name()).matches()).toList();
    final List<Damage> all = options.containsKey("sweep")
        ? sweep(regions, options.get("sweep").replace('_', ' '), trials, seed)
        : draw(regions, trials, seed);
    final String[] part = options.getOrDefault("part", "0/1").split("/");
    final List<Damage> mine = new ArrayList<>();
    for (int i = Integer.parseInt(part[0]); i < all.size(); i += Integer.parseInt(part[1])) {
      mine.add(all.get(i));
    }
    return mine;
  }

  /** The child: works through the plan from {@code from} on and prints one line per damage. */
  private static void work(final Map<String, String> options, final int from) throws IOException {
    final PrintStream out = System.out;
    System.setOut(System.err);
    final Path base = Path.of(options.get("dir"));
    final Path pristine = base.resolve("pristine");
    final Path scratch = base.resolve("work-" + options.getOrDefault("part", "0/1").replace('/', '-'));
    final List<Damage> plan = plan(options, pristine);
    copy(pristine, scratch);
    final Map<String, Answer> expected = askAll(scratch);
    expected.forEach((name, answer) -> {
      if (answer.outcome() != Outcome.UNCHANGED) {
        throw new IllegalStateException("The undamaged store does not answer " + name + ": " + answer.detail());
      }
    });
    for (int i = from; i < plan.size(); i++) {
      copy(pristine, scratch);
      damage(scratch, plan.get(i));
      out.println(i + "\t" + compare(expected, askAll(scratch)));
      out.flush();
    }
    copy(pristine, scratch);
    final String undamaged = compare(expected, askAll(scratch));
    if (!undamaged.startsWith(Outcome.UNCHANGED.name())) {
      throw new IllegalStateException("The undamaged store answers differently after the damages: " + undamaged);
    }
    out.println("end");
  }

  private static List<String> childCommand(final String[] arguments, final int from) {
    final List<String> command = new ArrayList<>();
    command.add(Path.of(System.getProperty("java.home"), "bin", "java").toString());
    ManagementFactory.getRuntimeMXBean()
                     .getInputArguments()
                     .stream()
                     .filter(option -> option.startsWith("--") || option.startsWith("-Dsirix"))
                     .forEach(command::add);
    // No -ea: a user's process runs without assertions.
    command.addAll(List.of("-Xmx1g", "-XX:+UseSerialGC", "-Djava.awt.headless=true", "-cp",
        System.getProperty("java.class.path"), FormatDamageFuzz.class.getName(), "child=" + from));
    command.addAll(Arrays.asList(arguments));
    return command;
  }

  /** The parent: starts children until the plan is done and returns one report line per damage. */
  static List<String> run(final String... arguments) throws Exception {
    final Map<String, String> options = options(arguments);
    final Path pristine = Path.of(options.get("dir")).resolve("pristine");
    if (!Files.exists(pristine)) {
      build(pristine, VersioningType.valueOf(options.getOrDefault("versioning", "SLIDING_SNAPSHOT")));
    }
    if ("off".equals(options.get("checksums"))) {
      final Path settings = pristine.resolve(DATA_FILES[0]).resolveSibling("ressetting.obj");
      if (Files.readString(settings).contains("\"verifyChecksumsOnRead\":true")) {
        switchChecksumsOff(pristine);
      }
    }
    final List<Damage> plan = plan(options, pristine);
    final List<String> report = new ArrayList<>();
    final Path log = pristine.resolveSibling("child-" + options.getOrDefault("part", "0/1").replace('/', '-') + ".log");
    try (ExecutorService lines = Executors.newVirtualThreadPerTaskExecutor()) {
      while (report.size() < plan.size()) {
        final Process child =
            new ProcessBuilder(childCommand(arguments, report.size())).redirectError(log.toFile()).start();
        try (BufferedReader reader =
            new BufferedReader(new InputStreamReader(child.getInputStream(), StandardCharsets.UTF_8))) {
          boolean first = true;
          while (report.size() < plan.size()) {
            final Future<String> next = lines.submit(reader::readLine);
            String line;
            try {
              line = next.get(first
                  ? 3 * TIME_LIMIT_SECONDS
                  : TIME_LIMIT_SECONDS, TimeUnit.SECONDS);
            } catch (final TimeoutException _) {
              child.destroyForcibly();
              line = report.size() + "\t" + Outcome.NO_END + "\t\tno answer in " + TIME_LIMIT_SECONDS + " s";
            }
            if (line == null) {
              if (first) {
                throw new IllegalStateException(
                    "The child ended with " + child.waitFor() + " before the first damage, see " + log);
              }
              line = report.size() + "\t" + Outcome.PROCESS_DIED + "\t\texit code " + child.waitFor();
            }
            first = false;
            final Damage damage = plan.get(report.size());
            report.add(damage.region().name() + '\t' + damage.region().file() + '\t' + damage.region().start() + '\t'
                + damage.offset() + '\t' + damage.mask() + '\t' + line.substring(line.indexOf('\t') + 1));
            if (line.contains(Outcome.PROCESS_DIED.name()) || line.contains(Outcome.NO_END.name())) {
              break;
            }
          }
        } finally {
          child.waitFor(TIME_LIMIT_SECONDS, TimeUnit.SECONDS);
          child.destroyForcibly();
        }
      }
    }
    return report;
  }

  /** Counts per stratum and outcome, one row per stratum. */
  static String table(final List<String> report) {
    final Map<String, Map<Outcome, Integer>> counts = new TreeMap<>();
    for (final String line : report) {
      final String[] cells = line.split("\t", -1);
      counts.computeIfAbsent(cells[0], _ -> new EnumMap<>(Outcome.class))
            .merge(Outcome.valueOf(cells[5]), 1, Integer::sum);
    }
    final StringBuilder table = new StringBuilder("| place |");
    for (final Outcome outcome : Outcome.values()) {
      table.append(' ').append(outcome).append(" |");
    }
    table.append('\n').append("|---|").append("---:|".repeat(Outcome.values().length)).append('\n');
    counts.forEach((place, row) -> {
      table.append("| ").append(place).append(" |");
      for (final Outcome outcome : Outcome.values()) {
        table.append(' ').append(row.getOrDefault(outcome, 0)).append(" |");
      }
      table.append('\n');
    });
    return table.toString();
  }

  private static Map<String, String> options(final String[] arguments) {
    final Map<String, String> options = new LinkedHashMap<>();
    for (final String argument : arguments) {
      final int equals = argument.indexOf('=');
      if (equals < 1) {
        throw new IllegalArgumentException("Expected name=value but found " + argument);
      }
      options.put(argument.substring(0, equals), argument.substring(equals + 1));
    }
    if (!options.containsKey("dir")) {
      throw new IllegalArgumentException("dir=DIRECTORY is required");
    }
    return options;
  }

  public static void main(final String[] arguments) throws Exception {
    final Map<String, String> options = options(arguments);
    if (options.containsKey("child")) {
      work(options, Integer.parseInt(options.get("child")));
      // The background threads of the store must not keep a finished child alive.
      System.exit(0);
    }
    final List<String> report = run(arguments);
    if (options.containsKey("out")) {
      Files.write(Path.of(options.get("out")), report);
    }
    System.out.println(table(report));
  }
}
