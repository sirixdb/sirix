package io.sirix.query.function.sdb.trx;

import io.brackit.query.Query;
import io.brackit.query.atomic.QNm;
import io.brackit.query.util.io.IOUtils;
import io.brackit.query.util.serialize.StringSerializer;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.json.objectvalue.StringValue;
import io.sirix.api.Database;
import io.sirix.api.NodeCursor;
import io.sirix.api.NodeReadOnlyTrx;
import io.sirix.api.NodeTrx;
import io.sirix.api.ResourceSession;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.query.SirixCompileChain;
import io.sirix.query.SirixQueryContext;
import io.sirix.query.json.BasicJsonDBStore;
import io.sirix.query.node.BasicXmlDBStore;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.constraints.IntRange;
import net.jqwik.api.constraints.Size;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.function.Function;
import java.util.function.IntFunction;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * VER-207 for {@code sdb:item-history} on resources without a stored history: XML, and JSON that
 * opted out. The oracle opens every revision and compares each record's last-modified revision
 * (VER-206) with the one of the revision before; it follows no link from one revision to another.
 */
@Verifies("VER-207")
final class ItemHistoryAcrossRevertsPropertyTest {

  private static final String DB = "db";

  private static final String RESOURCE = "res";

  /** The object or root element; every other node is a child of it. */
  private static final long ROOT = 1;

  /** What one kind of tree does for a step. */
  private interface Tree<W> {
    void root(W writer);

    void insert(W writer, String name);

    void change(W writer, String value);
  }

  private static final Tree<JsonNodeTrx> JSON = new Tree<>() {
    @Override
    public void root(final JsonNodeTrx writer) {
      writer.insertObjectAsFirstChild();
    }

    @Override
    public void insert(final JsonNodeTrx writer, final String name) {
      writer.insertObjectRecordAsFirstChild(name, new StringValue(name));
    }

    @Override
    public void change(final JsonNodeTrx writer, final String value) {
      writer.setStringValue(value);
    }
  };

  private static final Tree<XmlNodeTrx> XML = new Tree<>() {
    @Override
    public void root(final XmlNodeTrx writer) {
      writer.insertElementAsFirstChild(new QNm("root"));
    }

    @Override
    public void insert(final XmlNodeTrx writer, final String name) {
      writer.insertElementAsFirstChild(new QNm(name));
    }

    @Override
    public void change(final XmlNodeTrx writer, final String value) {
      writer.setName(new QNm(value));
    }
  };

  @Property(tries = 40)
  void jsonWithoutAStoredHistory(
      @ForAll @Size(min = 4, max = 30) final List<@IntRange(min = 0, max = 7_999) Integer> steps,
      @ForAll final VersioningType versioning) throws IOException {
    final Path directory = Files.createTempDirectory("sirix-item-history-json-");
    try {
      final Path path = directory.resolve(DB);
      Databases.createJsonDatabase(new DatabaseConfiguration(path));
      final List<List<Integer>> expected;
      try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(path)) {
        assertTrue(database.createResource(configuration(versioning)));
        try (final JsonResourceSession session = database.beginResourceSession(RESOURCE)) {
          write(session, JSON, steps);
          expected = expected(session);
        }
      }
      try (final BasicJsonDBStore store = BasicJsonDBStore.newBuilder().location(directory).build();
          final SirixQueryContext ctx = SirixQueryContext.createWithJsonStore(store);
          final SirixCompileChain chain = SirixCompileChain.createWithJsonStore(store)) {
        check(expected, revision -> "jn:doc('" + DB + "','" + RESOURCE + "'," + revision + ")",
            query -> run(chain, ctx, query));
      }
    } finally {
      delete(directory);
    }
  }

  @Property(tries = 40)
  void xml(@ForAll @Size(min = 4, max = 30) final List<@IntRange(min = 0, max = 7_999) Integer> steps,
      @ForAll final VersioningType versioning) throws IOException {
    final Path directory = Files.createTempDirectory("sirix-item-history-xml-");
    try {
      final Path path = directory.resolve(DB);
      Databases.createXmlDatabase(new DatabaseConfiguration(path));
      final List<List<Integer>> expected;
      try (final Database<XmlResourceSession> database = Databases.openXmlDatabase(path)) {
        assertTrue(database.createResource(configuration(versioning)));
        try (final XmlResourceSession session = database.beginResourceSession(RESOURCE)) {
          write(session, XML, steps);
          expected = expected(session);
        }
      }
      try (final BasicXmlDBStore store = BasicXmlDBStore.newBuilder().location(directory).build();
          final SirixQueryContext ctx = SirixQueryContext.createWithNodeStore(store);
          final SirixCompileChain chain = SirixCompileChain.createWithNodeStore(store)) {
        check(expected, revision -> "xn:doc('" + DB + "','" + RESOURCE + "'," + revision + ")",
            query -> run(chain, ctx, query));
      }
    } finally {
      delete(directory);
    }
  }

  private static ResourceConfiguration configuration(final VersioningType versioning) {
    return ResourceConfiguration.newBuilder(RESOURCE).versioningApproach(versioning).storeNodeHistory(false).build();
  }

  /** A step's remainder by eight is the operation, its quotient the child or the revision. */
  private static <R extends NodeReadOnlyTrx & NodeCursor, W extends NodeTrx & NodeCursor> void write(
      final ResourceSession<R, W> session, final Tree<W> tree, final List<Integer> steps) {
    try (final W writer = session.beginNodeTrx()) {
      tree.root(writer);
      writer.commit();
      int named = 0;
      int head = 1;
      for (final int step : steps) {
        final int argument = step / 8;
        switch (step % 8) {
          case 0, 1 -> {
            assertTrue(writer.moveTo(ROOT));
            tree.insert(writer, "n" + named++);
          }
          case 2, 3 -> {
            if (moveToChild(writer, argument)) {
              tree.change(writer, "v" + named++);
            }
          }
          case 4 -> {
            if (moveToChild(writer, argument)) {
              writer.remove();
            }
          }
          case 5 -> {
            writer.commit();
            head++;
          }
          default -> {
            writer.commit();
            head++;
            writer.revertTo(1 + argument % head);
          }
        }
      }
      writer.commit();
    }
  }

  private static <W extends NodeTrx & NodeCursor> boolean moveToChild(final W writer, final int position) {
    assertTrue(writer.moveTo(ROOT));
    final List<Long> children = new ArrayList<>();
    for (boolean on = writer.moveToFirstChild(); on; on = writer.moveToRightSibling()) {
      children.add(writer.getNodeKey());
    }
    return !children.isEmpty() && writer.moveTo(children.get(position % children.size()));
  }

  /** For every node key from one on, the revisions the specification names; empty without any. */
  private static <R extends NodeReadOnlyTrx & NodeCursor, W extends NodeTrx & NodeCursor> List<List<Integer>> expected(
      final ResourceSession<R, W> session) {
    final int head = session.getMostRecentRevisionNumber();
    final long maxKey;
    try (final R newest = session.beginNodeReadOnlyTrx()) {
      maxKey = newest.getMaxNodeKey();
    }
    final int[][] stamps = new int[head + 1][(int) maxKey + 1];
    for (int revision = 1; revision <= head; revision++) {
      try (final R at = session.beginNodeReadOnlyTrx(revision)) {
        for (int key = 1; key <= maxKey; key++) {
          stamps[revision][key] = at.moveTo(key)
              ? at.getLastModifiedRevisionNumber()
              : 0;
        }
      }
    }
    final List<List<Integer>> expected = new ArrayList<>();
    for (int key = 1; key <= maxKey; key++) {
      final List<Integer> changes = new ArrayList<>();
      int newest = 0;
      for (int revision = 1; revision <= head; revision++) {
        if (stamps[revision][key] != 0) {
          newest = revision;
          if (stamps[revision][key] != stamps[revision - 1][key]) {
            changes.add(revision);
          }
        }
      }
      // The newest revision with the node stands for the last change.
      if (newest != 0) {
        changes.set(changes.size() - 1, newest);
      }
      expected.add(changes);
    }
    return expected;
  }

  private static void check(final List<List<Integer>> expected, final IntFunction<String> document,
      final Function<String, String> query) {
    for (int index = 0; index < expected.size(); index++) {
      final List<Integer> revisions = expected.get(index);
      if (!revisions.isEmpty()) {
        final long key = index + 1L;
        final String item = "sdb:select-item(" + document.apply(revisions.get(0)) + "," + key + ")";
        assertEquals(revisions.stream().map(String::valueOf).collect(Collectors.joining(" ")),
            query.apply("for $item in sdb:item-history(" + item + ") return sdb:revision($item)"),
            "the history of key " + key);
      }
    }
  }

  private static String run(final SirixCompileChain chain, final SirixQueryContext ctx, final String query) {
    final var buffer = IOUtils.createBuffer();
    try (final var serializer = new StringSerializer(buffer)) {
      serializer.serialize(new Query(chain, query).execute(ctx));
    }
    return buffer.toString();
  }

  private static void delete(final Path directory) throws IOException {
    Databases.clearGlobalCaches();
    try (final Stream<Path> files = Files.walk(directory)) {
      for (final Path file : files.sorted(Comparator.reverseOrder()).toList()) {
        Files.delete(file);
      }
    }
  }
}
