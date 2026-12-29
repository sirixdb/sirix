package io.sirix.format.corpus;

import com.google.gson.JsonArray;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import com.google.gson.JsonPrimitive;
import io.sirix.access.DatabaseType;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.IndexController;
import io.sirix.api.Database;
import io.sirix.api.NodeCursor;
import io.sirix.api.NodeReadOnlyTrx;
import io.sirix.api.NodeTrx;
import io.sirix.api.ResourceSession;
import io.sirix.api.RevisionInfo;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.axis.DescendantAxis;
import io.sirix.diff.JsonDiffSidecar;
import io.sirix.index.IndexDef;
import io.sirix.index.IndexType;
import io.sirix.index.aggregate.AggregateSummary;
import io.sirix.index.aggregate.TemporalAggregateDomain;
import io.sirix.index.aggregate.TemporalAggregateParts;
import io.sirix.index.aggregate.TemporalAggregateStorage;
import io.sirix.index.cas.CASFilter;
import io.sirix.index.interval.IntervalDomain;
import io.sirix.index.interval.ValidTimeIntervalIndexFactory;
import io.sirix.index.name.NameFilter;
import io.sirix.index.path.summary.PathSummaryReader;
import io.sirix.index.projection.GlobalValueDictionary;
import io.sirix.index.projection.ProjectionIndexHOTStorage;
import io.sirix.index.projection.ProjectionIndexMetadata;
import io.sirix.index.projection.ProjectionIndexRowGroupPage;
import io.sirix.index.redblacktree.keyvalue.NodeReferences;
import io.sirix.index.vector.VectorSearchResult;
import io.sirix.index.vector.json.JsonVectorIndexImpl;
import io.sirix.node.NodeKind;
import io.sirix.service.json.serialize.JsonSerializer;
import io.sirix.service.xml.serialize.XmlSerializer;
import org.jspecify.annotations.Nullable;
import org.roaringbitmap.longlong.LongIterator;
import org.w3c.dom.Document;
import org.xml.sax.InputSource;

import javax.xml.parsers.DocumentBuilderFactory;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.StringReader;
import java.io.StringWriter;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HexFormat;
import java.util.Iterator;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.Set;
import java.util.SortedSet;
import java.util.TreeSet;

/**
 * Asks a member of the corpus everything a reader can answer (FMT-407).
 *
 * <p>
 * The contents are compared with the model at once, and so is how much every index of a JSON member
 * finds. Every answer also becomes a line of text: history, node keys, hashes, counts, index
 * entries, projection rows, nearest neighbours and aggregates of every revision. The lines hold
 * logical values only, so a release that stores the same answers in another way writes the same
 * lines.
 */
final class CorpusReader {

  /** The recorded answers, below the directory of a member. */
  static final String ANSWERS = "answers.txt";

  private final List<String> answers = new ArrayList<>();
  private final Path resource;

  /**
   * What the revision being read holds; null for XML, whose indexes are only compared with recorded
   * answers.
   */
  private @Nullable JsonElement model;

  private List<IndexDef> explicitIndexes = List.of();

  private CorpusReader(final Path member) {
    resource = member.resolve(CorpusHistory.STORE).resolve("resources").resolve(CorpusHistory.RESOURCE);
  }

  /**
   * Reads all revisions of a closed member.
   *
   * @param member the directory of the member; nothing in it changes
   * @return the answers, one a line
   * @throws IllegalStateException if a content differs from what the model expects
   */
  static List<String> answers(final Path member) throws IOException {
    return answers(member, null);
  }

  static List<String> answers(final Path member, final @Nullable List<IndexDef> explicit) throws IOException {
    Objects.requireNonNull(member);
    final Path store = member.resolve(CorpusHistory.STORE);
    final CorpusReader reader = new CorpusReader(member);
    final List<List<String>> expected = ExpectedContents.read(member.resolve(CorpusHistory.EXPECTED));
    if (Databases.getDatabaseType(store) == DatabaseType.JSON) {
      try (Database<JsonResourceSession> database = Databases.openJsonDatabase(store, CorpusHistory.USER);
          JsonResourceSession session = database.beginResourceSession(CorpusHistory.RESOURCE)) {
        for (final CorpusMember candidate : CorpusMembers.all()) {
          if (CorpusHistory.identity(candidate.name()).equals(session.getResourceConfig().resourceUuid)) {
            reader.explicitIndexes = candidate.explicitIndexes();
          }
        }
        if (explicit != null)
          reader.explicitIndexes = List.copyOf(explicit);
        reader.history(session, expected);
        for (int revision = 1; revision <= expected.size(); revision++) {
          try (JsonNodeReadOnlyTrx trx = session.beginNodeReadOnlyTrx(revision)) {
            final String document = JsonHistory.document(expected.get(revision - 1));
            reader.model = document.isEmpty()
                ? new JsonArray()
                : JsonParser.parseString(document);
            reader.jsonContent(session, revision, document);
            reader.nodes(session, trx);
            reader.indexes(session, trx);
            reader.jsonIndexes(session, trx);
          }
        }
        reader.changes(session, expected.size());
      }
    } else {
      try (Database<XmlResourceSession> database = Databases.openXmlDatabase(store, CorpusHistory.USER);
          XmlResourceSession session = database.beginResourceSession(CorpusHistory.RESOURCE)) {
        reader.history(session, expected);
        for (int revision = 1; revision <= expected.size(); revision++) {
          try (XmlNodeReadOnlyTrx trx = session.beginNodeReadOnlyTrx(revision)) {
            reader.xmlContent(session, revision, XmlHistory.document(expected.get(revision - 1)));
            reader.nodes(session, trx);
            reader.indexes(session, trx);
          }
        }
      }
    }
    return reader.answers;
  }

  /**
   * Compares what a member answers with its recorded answers.
   *
   * @param member the directory of the member; nothing in it changes
   * @return the differences, empty when there is none
   */
  static List<String> check(final Path member) throws IOException {
    final List<String> recorded = Files.readAllLines(member.resolve(ANSWERS));
    final List<String> given;
    try {
      given = answers(member);
    } catch (final RuntimeException e) {
      return List.of(member.getFileName() + " cannot be read: " + e);
    }
    final List<String> differences = new ArrayList<>();
    for (int i = 0; i < Math.max(recorded.size(), given.size()); i++) {
      final String expected = i < recorded.size()
          ? recorded.get(i)
          : "nothing";
      final String answer = i < given.size()
          ? given.get(i)
          : "nothing";
      if (!expected.equals(answer)) {
        differences.add(member.getFileName() + " answers " + answer + ", recorded is " + expected);
      }
    }
    return differences;
  }

  private void answer(final String format, final Object... values) {
    answers.add(String.format(Locale.ROOT, format, values));
  }

  private void history(final ResourceSession<?, ?> session, final List<List<String>> expected) {
    final int last = session.getMostRecentRevisionNumber();
    if (last != expected.size()) {
      throw new IllegalStateException("The store has " + last + " revisions, the model " + expected.size());
    }
    if (last == 0) {
      return;
    }
    final List<RevisionInfo> history = new ArrayList<>(session.getHistory());
    history.sort(Comparator.comparingInt(RevisionInfo::getRevision));
    for (final RevisionInfo revision : history) {
      answer("revision %d at %s by %s %s: %s", revision.getRevision(), revision.getRevisionTimestamp(),
          revision.getUser().getName(), revision.getUser().getId(), revision.getCommitMessage().orElse("-"));
    }
  }

  // ----------------------------------------------------------------------------------- contents

  private void jsonContent(final JsonResourceSession session, final int revision, final String expected) {
    final StringWriter out = new StringWriter();
    JsonSerializer.newBuilder(session, out, revision).build().call();
    final String content = out.toString();
    if (expected.isEmpty()
        ? !content.isEmpty()
        : !same(JsonParser.parseString(expected), JsonParser.parseString(content))) {
      throw new IllegalStateException("Revision " + revision + " does not hold what was written");
    }
    answer("%d content %s", revision, digest(content));
  }

  private void xmlContent(final XmlResourceSession session, final int revision, final String expected) {
    final ByteArrayOutputStream out = new ByteArrayOutputStream();
    XmlSerializer.newBuilder(session, out, revision).build().call();
    final String content = out.toString(StandardCharsets.UTF_8);
    if (expected.isEmpty()
        ? !content.isEmpty()
        : !document(expected).isEqualNode(document(content))) {
      throw new IllegalStateException("Revision " + revision + " does not hold what was written");
    }
    answer("%d content %s", revision, digest(content));
  }

  private static Document document(final String xml) {
    try {
      final DocumentBuilderFactory factory = DocumentBuilderFactory.newInstance();
      factory.setNamespaceAware(true);
      return factory.newDocumentBuilder().parse(new InputSource(new StringReader(xml)));
    } catch (final Exception e) {
      throw new IllegalStateException("Not a document: " + xml, e);
    }
  }

  /** Whether two JSON values are the same; a number is its value, not its spelling. */
  private static boolean same(final JsonElement one, final JsonElement other) {
    if (one instanceof JsonArray array && other instanceof JsonArray otherArray) {
      if (array.size() != otherArray.size()) {
        return false;
      }
      for (int i = 0; i < array.size(); i++) {
        if (!same(array.get(i), otherArray.get(i))) {
          return false;
        }
      }
      return true;
    }
    if (one instanceof JsonObject object && other instanceof JsonObject otherObject) {
      return List.copyOf(object.keySet()).equals(List.copyOf(otherObject.keySet()))
          && object.keySet().stream().allMatch(name -> same(object.get(name), otherObject.get(name)));
    }
    if (one instanceof JsonPrimitive value && value.isNumber() && other instanceof JsonPrimitive otherValue
        && otherValue.isNumber()) {
      return new BigDecimal(value.getAsString()).compareTo(new BigDecimal(otherValue.getAsString())) == 0;
    }
    return one.equals(other);
  }

  // -------------------------------------------------------------------------------------- nodes

  /** The identity, hash and counts of every node, in document order. */
  private <R extends NodeReadOnlyTrx & NodeCursor> void nodes(final ResourceSession<?, ?> session, final R trx) {
    final ResourceConfiguration configuration = session.getResourceConfig();
    final MessageDigest digest = CorpusFiles.sha256();
    int count = 0;
    trx.moveToDocumentRoot();
    final DescendantAxis axis = new DescendantAxis(trx);
    while (axis.hasNext()) {
      axis.nextLong();
      count++;
      final StringBuilder node = new StringBuilder();
      node.append(trx.getNodeKey()).append(' ').append(trx.getKind()).append(' ').append(trx.getPathNodeKey());
      node.append(' ').append(trx.getHash());
      if (configuration.storeChildCount()) {
        node.append(' ').append(trx.getChildCount());
      }
      if (configuration.hasDescendantCounts()) {
        node.append(' ').append(trx.getDescendantCount());
      }
      if (configuration.areDeweyIDsStored) {
        node.append(' ').append(trx.getDeweyID());
      }
      digest.update(node.append('\n').toString().getBytes(StandardCharsets.UTF_8));
    }
    answer("%d nodes %d up to %d %s", trx.getRevisionNumber(), count, trx.getMaxNodeKey(), hex(digest));
  }

  /**
   * The revisions in which the first records were written, and the changes stored beside the pages.
   */
  private void changes(final JsonResourceSession session, final int last) throws IOException {
    final ResourceConfiguration configuration = session.getResourceConfig();
    for (long nodeKey = 1; last > 0 && nodeKey <= 30; nodeKey++) {
      final StringBuilder revisions = new StringBuilder();
      session.scanRecordHistory(nodeKey, (revision, record) -> revisions.append(' ').append(revision));
      answer("node %d written in%s", nodeKey, revisions);
    }
    final Path directory = resource.resolve("update-operations");
    if (configuration.storeDiffs()) {
      for (int revision = 2; revision <= last; revision++) {
        final Path file = directory.resolve("diffFromRev" + (revision - 1) + "toRev" + revision + ".json");
        if (Files.exists(file)) {
          final JsonObject changes = JsonDiffSidecar.read(file, CorpusHistory.RESOURCE,
              configuration.getIncarnationId(), revision - 1, revision, configuration.areDeweyIDsStored);
          answer("%d changes %s", revision, digest(changes.getAsJsonArray("diffs").toString()));
        }
      }
    }
  }

  // ------------------------------------------------------------------------------------ indexes

  private List<IndexDef> definitions(final ResourceSession<?, ?> session, final int revision) {
    final List<IndexDef> definitions =
        new ArrayList<>(session.getRtxIndexController(revision).getIndexes().getIndexDefs());
    if (model != null && !model.getAsJsonArray().isEmpty()) {
      definitions.addAll(explicitIndexes);
    }
    definitions.sort(Comparator.comparing(IndexDef::getType).thenComparingInt(IndexDef::getID));
    return definitions;
  }

  /** The indexes both kinds of document have, and the paths of the document. */
  private <R extends NodeReadOnlyTrx & NodeCursor, W extends NodeTrx & NodeCursor> void indexes(
      final ResourceSession<R, W> session, final R trx) {
    final int revision = trx.getRevisionNumber();
    final StorageEngineReader reader = trx.getStorageEngineReader();
    if (session.getResourceConfig().withPathSummary) {
      try (PathSummaryReader summary = session.openPathSummary(revision)) {
        final SortedSet<String> paths = new TreeSet<>();
        final DescendantAxis axis = new DescendantAxis(summary);
        while (axis.hasNext()) {
          final long key = axis.nextLong();
          paths.add(key + " " + summary.getPath() + ' ' + summary.getReferences());
        }
        answer("%d paths %d %s", revision, paths.size(), digest(String.join("\n", paths)));
      }
    }
    final IndexController<R, W> controller = session.getRtxIndexController(revision);
    for (final IndexDef definition : definitions(session, revision)) {
      final Iterator<NodeReferences> postings = switch (definition.getType()) {
        case PATH -> controller.openPathIndex(reader, definition, null);
        case NAME -> controller.openNameIndex(reader, definition, new NameFilter(Set.of(), Set.of()));
        case CAS -> controller.openCASIndex(reader, definition, (CASFilter) null);
        default -> null;
      };
      if (postings != null) {
        // The order of the keys is an answer too: a range query depends on it.
        final MessageDigest digest = CorpusFiles.sha256();
        int keys = 0;
        long references = 0;
        while (postings.hasNext()) {
          final StringBuilder line = new StringBuilder();
          final LongIterator nodes = postings.next().nodeKeyIterator();
          while (nodes.hasNext()) {
            line.append(nodes.next()).append(' ');
            references++;
          }
          keys++;
          digest.update(line.append('\n').toString().getBytes(StandardCharsets.UTF_8));
        }
        answer("%d index %s %d: %d keys, %d nodes %s", revision, definition.getType(), definition.getID(), keys,
            references, hex(digest));
        if (model != null) {
          agree(definition, references, definition.getType() == IndexType.NAME
              ? fields(model)
              : definition.getPaths().isEmpty()
                  ? references
                  : definition.getPaths()
                              .stream()
                              .mapToLong(path -> at(indexed(definition, path.toString())).size())
                              .sum());
        }
      }
    }
  }

  /** The indexes only a JSON resource has. */
  private void jsonIndexes(final JsonResourceSession session, final JsonNodeReadOnlyTrx trx) {
    final int revision = trx.getRevisionNumber();
    final StorageEngineReader reader = trx.getStorageEngineReader();
    for (final IndexDef definition : definitions(session, revision)) {
      switch (definition.getType()) {
        case VALIDTIME -> {
          final IntervalDomain domain = new IntervalDomain();
          for (final String instant : List.of("2019-01-01T00:00:00Z", "2020-06-01T00:00:00Z", "2021-01-01T00:00:00Z")) {
            final SortedSet<Long> records = new TreeSet<>();
            ValidTimeIntervalIndexFactory.createReaderTree(reader, definition.getID(), domain)
                                         .stabHalfOpen(domain.toDomain(Instant.parse(instant).toEpochMilli()),
                                             records::add);
            answer("%d index VALIDTIME %d at %s: %d records %s", revision, definition.getID(), instant, records.size(),
                digest(records.toString()));
            agree(definition, records.size(), valid(instant, null).size());
          }
        }
        case PROJECTION -> projection(reader, definition.getID(), revision);
        case VECTOR -> {
          for (final float[] query : new float[][] {{1, 2, 3, 4}, {50, 50, 50, 50}, {99, 1, 99, 1}}) {
            final VectorSearchResult nearest = new JsonVectorIndexImpl().searchKnn(reader, definition, query, 3);
            if (nearest.nodeKeys().length != 3) {
              throw new IllegalStateException("Vector index returned fewer than three neighbors");
            }
            for (final long key : nearest.nodeKeys()) {
              if (key == 2L) {
                throw new IllegalStateException("Vector index returned a deleted vector");
              }
            }
            final long[] keys = nearest.nodeKeys().clone();
            Arrays.sort(keys);
            answer("%d index VECTOR %d near %s: %s", revision, definition.getID(), Arrays.toString(query),
                definition.getDistanceType().equals("INNER_PRODUCT")
                    ? "3 live candidates (approximate)"
                    : Arrays.toString(keys));
          }
        }
        case TEMPORAL_AGGREGATE -> aggregates(reader, definition, revision);
        default -> {
        }
      }
    }
  }

  private void projection(final StorageEngineReader reader, final int index, final int revision) {
    final ProjectionIndexMetadata metadata =
        ProjectionIndexMetadata.parse(ProjectionIndexHOTStorage.readMetadataBlob(reader, index));
    if (metadata.isStale()) {
      answer("%d index PROJECTION %d given up: %s", revision, index, metadata.staleReason());
      return;
    }
    final MessageDigest digest = CorpusFiles.sha256();
    int rows = 0;
    for (int group = 1; group <= metadata.rowGroupCount(); group++) {
      final byte[] stored = ProjectionIndexHOTStorage.readRowGroupFromColumnSegmentSlots(reader, index, group);
      if (stored == null) {
        continue;
      }
      final ProjectionIndexRowGroupPage page = ProjectionIndexRowGroupPage.deserialize(stored);
      final int[] offsets = new int[page.getColumnCount()];
      for (int row = 0; row < page.getRowCount(); row++) {
        final StringBuilder line = new StringBuilder().append(page.recordKeys()[row]);
        for (int column = 0; column < page.getColumnCount(); column++) {
          line.append(' ').append(cell(reader, metadata, page, column, row, offsets));
        }
        digest.update(line.append('\n').toString().getBytes(StandardCharsets.UTF_8));
        rows++;
      }
    }
    answer("%d index PROJECTION %d: %d rows %s", revision, index, rows, hex(digest));
    final int expectedRows = Objects.requireNonNull(model).getAsJsonArray().size();
    if (rows != expectedRows) {
      throw new IllegalStateException("The projection has " + rows + " rows for " + expectedRows + " records");
    }
  }

  private static String cell(final StorageEngineReader reader, final ProjectionIndexMetadata metadata,
      final ProjectionIndexRowGroupPage page, final int column, final int row, final int[] offsets) {
    if (!bit(page.presenceColumnBits(column), row)) {
      return "-";
    }
    final byte kind = page.columnKind(column);
    if (kind == ProjectionIndexRowGroupPage.COLUMN_KIND_BOOLEAN) {
      return Boolean.toString(bit(page.booleanColumnBits(column), row));
    }
    if (kind == ProjectionIndexRowGroupPage.COLUMN_KIND_STRING_DICT) {
      return text(page, column, page.stringDictIdColumn(column)[row]);
    }
    if (kind == ProjectionIndexRowGroupPage.COLUMN_KIND_STRING_SET) {
      final List<String> values = new ArrayList<>();
      for (int i = page.stringSetCountColumn(column)[row]; i > 0; i--) {
        values.add(text(page, column, page.stringSetIdColumn(column)[offsets[column]++]));
      }
      return values.toString();
    }
    if (kind == ProjectionIndexRowGroupPage.COLUMN_KIND_STRING_GLOBAL) {
      return GlobalValueDictionary.value(metadata.valueDictionaryHeaderKey(column),
          (int) page.numericColumn(column)[row], reader);
    }
    // An id of a segment dictionary means nothing outside its segment; the contents cover its text.
    return kind == ProjectionIndexRowGroupPage.COLUMN_KIND_STRING_SEGMENT
        ? "present"
        : Long.toString(page.numericColumn(column)[row]);
  }

  private static String text(final ProjectionIndexRowGroupPage page, final int column, final int id) {
    return new String(page.stringDictionary(column)[id], StandardCharsets.UTF_8);
  }

  private static boolean bit(final long[] bits, final int row) {
    return (bits[row >>> 6] & 1L << (row & 63)) != 0;
  }

  /** Counts, sums and extrema of every group at three instants. */
  private void aggregates(final StorageEngineReader source, final IndexDef definition, final int revision) {
    final StorageEngineReader stored = Objects.requireNonNull(source.getDerivedIndexReader());
    final TemporalAggregateDomain domain = new TemporalAggregateDomain();
    final TemporalAggregateParts parts =
        new TemporalAggregateParts(definition.getTemporalAggregateSpec(), domain.height());
    try (TemporalAggregateStorage.Reader storage = new TemporalAggregateStorage.Reader(stored, definition.getID())) {
      for (final String instant : List.of("2020-02-01T00:00:00Z", "2020-06-01T00:00:00Z", "2021-01-01T00:00:00Z")) {
        final SortedSet<String> expectedGroups = new TreeSet<>();
        for (final JsonObject record : valid(instant, null)) {
          expectedGroups.add(record.get("group").getAsString());
        }
        final SortedSet<String> foundGroups = new TreeSet<>();
        storage.groups(100, (key, group) -> {
          final AggregateSummary summary =
              parts.point(storage.parts(), group.parts(), domain.point(Instant.parse(instant)));
          final String name = printable(key);
          answer("%d index TEMPORAL_AGGREGATE %d at %s group %s: %d records, sum %s, max %d", revision,
              definition.getID(), instant, name, summary.count(), summary.sum(0), summary.max(0));
          final List<JsonObject> records = valid(instant, name);
          if (summary.count() > 0 && !foundGroups.add(name)) {
            throw new IllegalStateException("Duplicate aggregate group " + name);
          }
          agree(definition, summary.count(), records.size());
          agree(definition, summary.sum(0).longValueExact(),
              records.stream().mapToLong(record -> record.get("count").getAsLong()).sum());
          agree(definition, summary.max(0),
              records.stream().mapToLong(record -> record.get("count").getAsLong()).max().orElse(Long.MIN_VALUE));
        });
        if (!foundGroups.equals(expectedGroups)) {
          throw new IllegalStateException("Aggregate groups " + foundGroups + ", expected " + expectedGroups);
        }
      }
    }
  }

  /** The text in the key of a group. */
  private static String printable(final byte[] key) {
    return new String(key, StandardCharsets.UTF_8).replaceAll("\\P{Print}", "");
  }

  // -------------------------------------------------------------------------------------- model

  private static void agree(final IndexDef definition, final long found, final long expected) {
    if (found != expected) {
      throw new IllegalStateException("Index " + definition.getType() + ' ' + definition.getID() + " finds " + found
          + ", the document holds " + expected);
    }
  }

  /** A PATH index names an array by the path of its elements and holds the array itself. */
  private static String indexed(final IndexDef definition, final String path) {
    return definition.getType() == IndexType.PATH && path.endsWith("/[]")
        ? path.substring(0, path.length() - 3)
        : path;
  }

  /** The values of the model at a path such as {@code /[]/tags/[]}. */
  private List<JsonElement> at(final String path) {
    List<JsonElement> found = List.of(Objects.requireNonNull(model));
    for (final String step : path.substring(1).split("/")) {
      final List<JsonElement> below = new ArrayList<>();
      for (final JsonElement value : found) {
        if ("[]".equals(step)) {
          if (value.isJsonArray()) {
            value.getAsJsonArray().forEach(below::add);
          }
        } else if (value.isJsonObject() && value.getAsJsonObject().has(step)) {
          below.add(value.getAsJsonObject().get(step));
        }
      }
      found = below;
    }
    return found;
  }

  private static long fields(final JsonElement value) {
    long fields = 0;
    if (value.isJsonArray()) {
      for (final JsonElement element : value.getAsJsonArray()) {
        fields += fields(element);
      }
    } else if (value.isJsonObject()) {
      for (final String name : value.getAsJsonObject().keySet()) {
        fields += 1 + fields(value.getAsJsonObject().get(name));
      }
    }
    return fields;
  }

  /** The records valid at an instant, of one group or of all. */
  private List<JsonObject> valid(final String at, final @Nullable String group) {
    final Instant instant = Instant.parse(at);
    final List<JsonObject> records = new ArrayList<>();
    for (final JsonElement element : Objects.requireNonNull(model).getAsJsonArray()) {
      final JsonObject record = element.getAsJsonObject();
      if (!Instant.parse(record.get("validFrom").getAsString()).isAfter(instant)
          && Instant.parse(record.get("validTo").getAsString()).isAfter(instant)
          && (group == null || group.equals(record.get("group").getAsString()))) {
        records.add(record);
      }
    }
    return records;
  }

  // ------------------------------------------------------------------------------------ digests

  private static String hex(final MessageDigest digest) {
    return HexFormat.of().formatHex(digest.digest());
  }

  private static String digest(final String text) {
    return CorpusFiles.sha256(text);
  }
}
