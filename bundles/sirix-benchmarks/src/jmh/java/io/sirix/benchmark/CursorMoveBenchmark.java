package io.sirix.benchmark;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.NodeCursor;
import io.sirix.api.NodeReadOnlyTrx;
import io.sirix.api.NodeTrx;
import io.sirix.api.ResourceSession;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.service.xml.shredder.XmlShredder;
import io.sirix.settings.Constants;
import io.sirix.settings.VersioningType;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OperationsPerInvocation;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.TearDown;
import org.openjdk.jmh.annotations.Warmup;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.SplittableRandom;
import java.util.concurrent.TimeUnit;

/**
 * Moves of a node cursor over a store of records with an id, a name, a number and a nested part, as
 * JSON or as XML: what the cursor half of JAPI-114 costs. Only the public API is used, so the same
 * source measures any commit; {@code scripts/cursor-move-gate.sh} lays it over the reference
 * commit.
 *
 * <p>
 * {@code RANDOM} starts every operation at a random record of the store, so nearly every one
 * changes the page. {@code ONE_PAGE} starts at consecutive nodes of one page. {@code WRITE} is the
 * cursor of a write transaction that changed nothing, {@code WRITE_CHANGED} that of one with a
 * change on every page it visits.
 * </p>
 *
 * <p>
 * {@link CursorMoveCounts} runs the same operations under callgrind.
 * </p>
 */
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
@OperationsPerInvocation(CursorMoveBenchmark.OPERATIONS)
@Warmup(iterations = 5, time = 1)
@Measurement(iterations = 5, time = 1)
@Fork(value = 1,
    jvmArgsAppend = {"-Xms1g", "-Xmx1g", "-Dsirix.allocator.maxSize=1G", "--enable-preview", "--add-modules",
        "jdk.incubator.vector", "--enable-native-access=ALL-UNNAMED", "--add-opens", "java.base/sun.nio.ch=ALL-UNNAMED",
        "--add-opens", "java.base/java.nio=ALL-UNNAMED"})
@State(Scope.Benchmark)
public class CursorMoveBenchmark {

  /** Operations per invocation. */
  public static final int OPERATIONS = 4_096;

  private static final int PAGE_SPAN = 1 << Constants.NDP_NODE_COUNT_EXPONENT;

  /** One operation: the cursor starts anywhere and the key names a node of the kind it needs. */
  @FunctionalInterface
  interface Operation {
    long run(NodeCursor cursor, long key);
  }

  @Param({"JSON", "XML"})
  public String format;

  @Param("SLIDING_SNAPSHOT")
  public VersioningType versioning;

  @Param("READ")
  public String transaction;

  @Param({"RANDOM", "ONE_PAGE"})
  public String keys;

  @Param("20000")
  public int records;

  private Path directory;
  private Database<?> database;
  private ResourceSession<? extends NodeReadOnlyTrx, ? extends NodeTrx> session;
  private NodeCursor cursor;

  /** Start keys by what is there: any node, a record, a number, a text. */
  private long[] anyKeys;
  private long[] recordKeys;
  private long[] numberKeys;
  private long[] textKeys;

  @Setup(Level.Trial)
  public void setUp() throws IOException {
    if (records < 1_000) {
      throw new IllegalArgumentException("records must be at least 1000 to fill several pages: " + records);
    }
    final boolean json = switch (format) {
      case "JSON" -> true;
      case "XML" -> false;
      default -> throw new IllegalArgumentException("format must be JSON or XML: " + format);
    };
    directory = Files.createTempDirectory("cursor-move");
    final Path file = directory.resolve("db");
    final ResourceConfiguration config =
        ResourceConfiguration.newBuilder("r").versioningApproach(versioning).maxNumberOfRevisionsToRestore(3).build();
    if (json) {
      Databases.createJsonDatabase(new DatabaseConfiguration(file));
      final Database<JsonResourceSession> jsonDatabase = Databases.openJsonDatabase(file);
      jsonDatabase.createResource(config);
      final JsonResourceSession jsonSession = jsonDatabase.beginResourceSession("r");
      try (JsonNodeTrx writer = jsonSession.beginNodeTrx()) {
        writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(jsonDocument(records)));
      }
      database = jsonDatabase;
      session = jsonSession;
    } else {
      Databases.createXmlDatabase(new DatabaseConfiguration(file));
      final Database<XmlResourceSession> xmlDatabase = Databases.openXmlDatabase(file);
      xmlDatabase.createResource(config);
      final XmlResourceSession xmlSession = xmlDatabase.beginResourceSession("r");
      try (XmlNodeTrx writer = xmlSession.beginNodeTrx()) {
        writer.insertSubtreeAsFirstChild(XmlShredder.createStringReader(xmlDocument(records)));
      }
      database = xmlDatabase;
      session = xmlSession;
    }
    final List<Long> allRecords = findKeys(json);
    // A second and a third revision, so that pages of the incremental strategies have fragments.
    changeEveryPage(json, allRecords, true);
    changeEveryPage(json, allRecords, true);

    switch (transaction) {
      case "READ" -> cursor = (NodeCursor) session.beginNodeReadOnlyTrx();
      case "WRITE" -> cursor = (NodeCursor) session.beginNodeTrx();
      case "WRITE_CHANGED" -> cursor = changeEveryPage(json, allRecords, false);
      default -> throw new IllegalArgumentException("transaction must be READ, WRITE or WRITE_CHANGED: " + transaction);
    }
  }

  static String jsonDocument(final int records) {
    final StringBuilder document = new StringBuilder(records * 96);
    for (int i = 0; i < records; i++) {
      document.append(i == 0
          ? "[{\"id\":"
          : ",{\"id\":")
              .append(i)
              .append(",\"name\":\"record ")
              .append(i)
              .append("\",\"amount\":")
              .append(i % 997)
              .append(",\"open\":")
              .append((i & 1) == 0)
              .append(",\"part\":{\"unit\":\"piece\",\"count\":")
              .append(i % 31)
              .append("}}");
    }
    return document.append(']').toString();
  }

  static String xmlDocument(final int records) {
    final StringBuilder document = new StringBuilder(records * 128).append("<all>");
    for (int i = 0; i < records; i++) {
      document.append("<r><id>")
              .append(i)
              .append("</id><name>record ")
              .append(i)
              .append("</name><amount>")
              .append(i % 997)
              .append("</amount><part><unit>piece</unit><count>")
              .append(i % 31)
              .append("</count></part></r>");
    }
    return document.append("</all>").toString();
  }

  /** Collect the start keys of every operation; returns the key of every record. */
  private List<Long> findKeys(final boolean json) {
    final List<Long> allRecords = new ArrayList<>(records);
    final List<Long> any = new ArrayList<>(records * 8);
    final List<Long> numbers = new ArrayList<>(records);
    final List<Long> texts = new ArrayList<>(records);
    try (NodeReadOnlyTrx transactionOfCursor = session.beginNodeReadOnlyTrx()) {
      final NodeCursor reader = (NodeCursor) transactionOfCursor;
      reader.moveToDocumentRoot();
      reader.moveToFirstChild();
      reader.moveToFirstChild();
      do {
        final long record = reader.getNodeKey();
        allRecords.add(record);
        any.add(record);
        reader.moveToFirstChild();
        for (int member = 0;; member++) {
          any.add(reader.getNodeKey());
          if (member < 2) {
            // Member 0 is the id, member 1 the name; in XML the value is the text below.
            (member == 0
                ? numbers
                : texts).add(json
                    ? reader.getNodeKey()
                    : reader.getFirstChildKey());
          }
          if (!reader.moveToRightSibling()) {
            break;
          }
        }
        reader.moveTo(record);
      } while (reader.moveToRightSibling());
    }
    final SplittableRandom random = new SplittableRandom(20_261_228);
    anyKeys = pick(any, random);
    recordKeys = pick(allRecords, random);
    numberKeys = pick(numbers, random);
    textKeys = pick(texts, random);
    return allRecords;
  }

  private long[] pick(final List<Long> from, final SplittableRandom random) {
    final long[] picked = new long[OPERATIONS];
    if ("RANDOM".equals(keys)) {
      for (int i = 0; i < OPERATIONS; i++) {
        picked[i] = from.get(random.nextInt(from.size()));
      }
      return picked;
    }
    if (!"ONE_PAGE".equals(keys)) {
      throw new IllegalArgumentException("keys must be RANDOM or ONE_PAGE: " + keys);
    }
    final long page = from.get(from.size() / 2) / PAGE_SPAN;
    // Leave out the nodes at the end of the page, whose neighbours are on the next one.
    final long[] onPage = from.stream()
                              .mapToLong(Long::longValue)
                              .filter(key -> key / PAGE_SPAN == page && key % PAGE_SPAN < PAGE_SPAN - 32)
                              .toArray();
    for (int i = 0; i < OPERATIONS; i++) {
      picked[i] = onPage[i % onPage.length];
    }
    return picked;
  }

  /** Change a text on every page of the store; commits, or returns the cursor with its changes. */
  private NodeCursor changeEveryPage(final boolean json, final List<Long> allRecords, final boolean commit) {
    final NodeTrx writer = session.beginNodeTrx();
    final NodeCursor writeCursor = (NodeCursor) writer;
    long changedPage = -1;
    for (final long record : allRecords) {
      if (record / PAGE_SPAN == changedPage) {
        continue;
      }
      changedPage = record / PAGE_SPAN;
      writeCursor.moveTo(record);
      writeCursor.moveToFirstChild();
      writeCursor.moveToRightSibling();
      if (json) {
        ((JsonNodeTrx) writer).setStringValue("changed " + record);
      } else {
        writeCursor.moveToFirstChild();
        ((XmlNodeTrx) writer).setValue("changed " + record);
      }
    }
    if (!commit) {
      return writeCursor;
    }
    writer.commit();
    writer.close();
    return null;
  }

  @TearDown(Level.Trial)
  public void tearDown() throws Exception {
    if (cursor instanceof NodeTrx writer) {
      writer.rollback();
    }
    cursor.close();
    session.close();
    database.close();
    Databases.removeDatabase(directory.resolve("db"));
    Files.delete(directory);
  }

  private long run(final Operation operation, final long[] startKeys) {
    final NodeCursor on = cursor;
    long sum = 0;
    for (final long key : startKeys) {
      sum += operation.run(on, key);
    }
    return sum;
  }

  private static void require(final boolean moved, final long key) {
    if (!moved) {
      throw new IllegalStateException("no such move from " + key);
    }
  }

  /** The loop alone: what a count subtracts. */
  long nothing() {
    return run((on, key) -> key, anyKeys);
  }

  @Benchmark
  public long move() {
    return run((on, key) -> {
      require(on.moveTo(key), key);
      return on.getNodeKey();
    }, anyKeys);
  }

  @Benchmark
  public long firstChild() {
    return run((on, key) -> {
      require(on.moveTo(key) && on.moveToFirstChild(), key);
      return on.getNodeKey();
    }, recordKeys);
  }

  @Benchmark
  public long rightSibling() {
    return run((on, key) -> {
      require(on.moveTo(key), key);
      return on.moveToRightSibling()
          ? on.getNodeKey()
          : 0;
    }, anyKeys);
  }

  @Benchmark
  public long parent() {
    return run((on, key) -> {
      require(on.moveTo(key) && on.moveToParent(), key);
      return on.getNodeKey();
    }, anyKeys);
  }

  @Benchmark
  public long links() {
    return run((on, key) -> {
      require(on.moveTo(key), key);
      return on.getParentKey() + on.getFirstChildKey() + on.getLeftSiblingKey() + on.getRightSiblingKey()
          + on.getKind().getId();
    }, anyKeys);
  }

  /** A number in JSON; in XML the text of the id. */
  @Benchmark
  public long number() {
    return run((on, key) -> {
      require(on.moveTo(key), key);
      return on instanceof JsonNodeReadOnlyTrx json
          ? json.getNumberValue().intValue()
          : ((XmlNodeReadOnlyTrx) on).getValue().length();
    }, numberKeys);
  }

  @Benchmark
  public long text() {
    return run((on, key) -> {
      require(on.moveTo(key), key);
      return textLength(on);
    }, textKeys);
  }

  private static long textLength(final NodeCursor on) {
    return on instanceof JsonNodeReadOnlyTrx json
        ? json.getValue().length()
        : ((XmlNodeReadOnlyTrx) on).getValue().length();
  }

  /** The name of a member that has one: the parent of a text in XML, the member itself in JSON. */
  @Benchmark
  public long name() {
    return run((on, key) -> {
      require(on.moveTo(key), key);
      if (on instanceof JsonNodeReadOnlyTrx json) {
        return json.getName().getLocalName().length();
      }
      require(on.moveToParent(), key);
      return ((XmlNodeReadOnlyTrx) on).getName().getLocalName().length();
    }, textKeys);
  }

  /** The children of a record, one after the other. */
  @Benchmark
  public long children() {
    return run((on, key) -> {
      require(on.moveTo(key) && on.moveToFirstChild(), key);
      long sum = 0;
      do {
        sum += on.getNodeKey();
      } while (on.moveToRightSibling());
      return sum;
    }, recordKeys);
  }

  /** What a call of {@link CursorMoveCounts} needs to run the operations by name. */
  long runByName(final String operation) {
    return switch (operation) {
      case "nothing" -> nothing();
      case "move" -> move();
      case "firstChild" -> firstChild();
      case "rightSibling" -> rightSibling();
      case "parent" -> parent();
      case "links" -> links();
      case "number" -> number();
      case "text" -> text();
      case "name" -> name();
      case "children" -> children();
      default -> throw new IllegalArgumentException("unknown operation " + operation);
    };
  }
}
