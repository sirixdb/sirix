package io.sirix.query;

import io.brackit.query.Query;
import io.brackit.query.QueryException;
import io.brackit.query.atomic.QNm;
import io.brackit.query.jdm.Type;
import io.brackit.query.util.path.Path;
import io.brackit.query.util.path.PathParser;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.IndexController;
import io.sirix.api.Axis;
import io.sirix.api.Database;
import io.sirix.api.NodeCursor;
import io.sirix.api.NodeReadOnlyTrx;
import io.sirix.api.NodeTrx;
import io.sirix.api.ResourceSession;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.axis.DescendantAxis;
import io.sirix.axis.IncludeSelf;
import io.sirix.index.IndexDef;
import io.sirix.index.IndexDefs;
import io.sirix.index.path.summary.PathSummaryReader;
import io.sirix.query.json.BasicJsonDBStore;
import io.sirix.query.node.BasicXmlDBStore;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.settings.VersioningType;

import java.io.BufferedReader;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;

/**
 * One resource of records as one process sees it: how its history is changed, and everything it is
 * asked. The same code runs in the process that keeps its caches through the whole history and in
 * one that opens the store for the first time.
 */
final class HistoryInAProcess implements AutoCloseable {

  /** What the resource holds. */
  enum Document {
    JSON, XML
  }

  /** A change that ends with a new newest revision, or with an older one. */
  enum Change {
    INSERT, REMOVE, RENAME, CREATE_INDEXES, REVERT, TRUNCATE, ROLL_BACK
  }

  private static final String RESOURCE = "r";
  private static final String[] NAMES = {"a", "b", "c", "d"};
  private static final String ANSWER = "A ";
  private static final String END = "end";

  private final Document document;
  private final Database<? extends ResourceSession<?, ?>> database;
  private final ResourceSession<?, ?> session;
  private final AutoCloseable store;
  private final SirixCompileChain chain;
  private final SirixQueryContext context;

  private HistoryInAProcess(final java.nio.file.Path root, final Document document) {
    this.document = document;
    if (document == Document.JSON) {
      final BasicJsonDBStore json = BasicJsonDBStore.newBuilder().location(root).build();
      store = json;
      chain = SirixCompileChain.createWithJsonStore(json);
      context = SirixQueryContext.createWithJsonStore(json);
      database = Databases.openJsonDatabase(root.resolve("db"));
    } else {
      final BasicXmlDBStore xml = BasicXmlDBStore.newBuilder().location(root).build();
      store = xml;
      chain = SirixCompileChain.createWithNodeStore(xml);
      context = SirixQueryContext.createWithNodeStore(xml);
      database = Databases.openXmlDatabase(root.resolve("db"));
    }
    session = database.beginResourceSession(RESOURCE);
  }

  static HistoryInAProcess open(final java.nio.file.Path root, final Document document) {
    return new HistoryInAProcess(root, document);
  }

  /**
   * A new resource whose first revision holds two records; the database is created if there is none.
   */
  static void create(final java.nio.file.Path root, final Document document, final VersioningType versioning,
      final int number) {
    final java.nio.file.Path path = root.resolve("db");
    if (!Databases.existsDatabase(path)) {
      if (document == Document.JSON) {
        Databases.createJsonDatabase(new DatabaseConfiguration(path));
      } else {
        Databases.createXmlDatabase(new DatabaseConfiguration(path));
      }
    }
    try (Database<? extends ResourceSession<?, ?>> database = openDatabase(root, document)) {
      database.createResource(ResourceConfiguration.newBuilder(RESOURCE)
                                                   .buildPathSummary(true)
                                                   .buildPathStatistics(document == Document.JSON)
                                                   .versioningApproach(versioning)
                                                   .maxNumberOfRevisionsToRestore(3)
                                                   .build());
      try (ResourceSession<?, ?> session = database.beginResourceSession(RESOURCE);
          NodeTrx writer = session.beginNodeTrx()) {
        if (writer instanceof JsonNodeTrx json) {
          json.insertSubtreeAsFirstChild(JsonShredder.createStringReader("[]"), JsonNodeTrx.Commit.NO);
        } else {
          ((XmlNodeTrx) writer).insertElementAsFirstChild(new QNm("root"));
        }
        insert(writer, number);
        insert(writer, number + 1);
        writer.commit();
      }
    }
  }

  /** Removes the resource, or its whole database, so that the name is free. */
  static void remove(final java.nio.file.Path root, final Document document, final boolean wholeDatabase) {
    if (wholeDatabase) {
      Databases.removeDatabase(root.resolve("db"));
      return;
    }
    try (Database<? extends ResourceSession<?, ?>> database = openDatabase(root, document)) {
      database.removeResource(RESOURCE);
    }
  }

  private static Database<? extends ResourceSession<?, ?>> openDatabase(final java.nio.file.Path root,
      final Document document) {
    return document == Document.JSON
        ? Databases.openJsonDatabase(root.resolve("db"))
        : Databases.openXmlDatabase(root.resolve("db"));
  }

  /** The store has its own handle of the database, and the readers that queries keep belong to it. */
  private ResourceSession<?, ?> sessionOfQueries() {
    return store instanceof BasicJsonDBStore json
        ? json.lookup("db").getDatabase().beginResourceSession(RESOURCE)
        : ((BasicXmlDBStore) store).lookup("db").getDatabase().beginResourceSession(RESOURCE);
  }

  int newestRevision() {
    return session.getMostRecentRevisionNumber();
  }

  /**
   * One writer, one change; {@code number} chooses the name, the value and the revision it refers to.
   */
  void change(final Change change, final int number) {
    final int chosen = 1 + number % newestRevision();
    try (NodeTrx writer = session.beginNodeTrx()) {
      switch (change) {
        case INSERT -> insert(writer, number);
        case REMOVE -> remove(writer);
        case RENAME -> rename(writer, number);
        case CREATE_INDEXES -> createIndexes(writer);
        case REVERT -> {
          writer.revertTo(chosen);
          insert(writer, number);
        }
        case TRUNCATE -> {
          TruncationBesideReaders.truncate(writer, chosen, session, sessionOfQueries());
          return;
        }
        case ROLL_BACK -> {
          insert(writer, number);
          rename(writer, number + 1);
          writer.rollback();
          return;
        }
      }
      writer.commit();
    }
  }

  private static void insert(final NodeTrx writer, final int number) {
    moveToRecords(writer);
    final String first = NAMES[number % NAMES.length];
    final String second = NAMES[(number + 1) % NAMES.length];
    if (writer instanceof JsonNodeTrx json) {
      json.insertSubtreeAsFirstChild(JsonShredder.createStringReader(
          "{\"" + first + "\":" + number % 9 + ",\"" + second + "\":[" + number % 5 + "]}"), JsonNodeTrx.Commit.NO);
      return;
    }
    final XmlNodeTrx xml = (XmlNodeTrx) writer;
    xml.insertElementAsFirstChild(new QNm(first));
    xml.insertAttribute(new QNm(second), String.valueOf(number % 5));
    xml.moveToParent();
    xml.insertTextAsFirstChild(String.valueOf(number % 9));
  }

  private static void remove(final NodeTrx writer) {
    if (moveToRecords(writer) && ((NodeCursor) writer).moveToFirstChild()) {
      writer.remove();
    }
  }

  private static void rename(final NodeTrx writer, final int number) {
    if (!moveToRecords(writer) || !((NodeCursor) writer).moveToFirstChild()) {
      return;
    }
    if (writer instanceof XmlNodeTrx xml) {
      xml.setName(new QNm(NAMES[number % NAMES.length]));
      return;
    }
    final JsonNodeTrx json = (JsonNodeTrx) writer;
    json.moveToFirstChild();
    final String present = json.getName().getLocalName();
    final String other = json.moveToRightSibling()
        ? json.getName().getLocalName()
        : "";
    json.moveToParent();
    json.moveToFirstChild();
    for (int i = number;; i++) {
      final String name = NAMES[i % NAMES.length];
      if (!name.equals(present) && !name.equals(other)) {
        json.setObjectKeyName(name);
        return;
      }
    }
  }

  private static boolean moveToRecords(final NodeTrx writer) {
    final NodeCursor cursor = (NodeCursor) writer;
    return cursor.moveToDocumentRoot() && cursor.moveToFirstChild();
  }

  /** An index of each kind over everything it can hold, unless the newest revision has them. */
  private void createIndexes(final NodeTrx writer) {
    if (writer instanceof JsonNodeTrx json) {
      final var controller = ((JsonResourceSession) session).getWtxIndexController(json.getRevisionNumber());
      if (controller.getIndexes().getIndexDefs().isEmpty()) {
        controller.createIndexes(definitions(), json);
      }
      return;
    }
    final XmlNodeTrx xml = (XmlNodeTrx) writer;
    final var controller = ((XmlResourceSession) session).getWtxIndexController(xml.getRevisionNumber());
    if (controller.getIndexes().getIndexDefs().isEmpty()) {
      controller.createIndexes(definitions(), xml);
    }
  }

  private Set<IndexDef> definitions() {
    final boolean json = document == Document.JSON;
    final IndexDef.DbType type = json
        ? IndexDef.DbType.JSON
        : IndexDef.DbType.XML;
    final Path<QNm> path = json
        ? Path.parse("/[]/a", PathParser.Type.JSON)
        : Path.parse("/root/a");
    return Set.of(IndexDefs.createPathIdxDef(Set.of(), 0, type), IndexDefs.createNameIdxDef(0, type),
        IndexDefs.createCASIdxDef(false, Type.INR, Set.of(path), 0, type));
  }

  /** Everything this process says about a revision, one line for each question. */
  List<String> answers(final int revision) {
    final List<String> answers = new ArrayList<>();
    final String records = document == Document.JSON
        ? "jn:doc('db','r'," + revision + ")"
        : "xn:doc('db','r'," + revision + ")";
    answers.add(ask(records));
    for (final String name : NAMES) {
      if (document == Document.JSON) {
        answers.add(ask("count(" + records + "[]." + name + ")"));
        answers.add(ask("count(" + records + "[]." + name + "[])"));
        answers.add(ask("count(for $r in " + records + "[] where $r." + name + " gt 3 return $r)"));
        answers.add(ask("count(" + records + "[][?$$." + name + " eq 4])"));
        answers.add(ask("count(jn:scan-path-index(" + records + ", 0, '/[]/" + name + "'))"));
        answers.add(ask("count(jn:scan-name-index(" + records + ", 0, '" + name + "'))"));
      } else {
        answers.add(ask("count(" + records + "/root/" + name + ")"));
        answers.add(ask("count(" + records + "//@" + name + ")"));
        answers.add(ask("count(" + records + "/root/" + name + "[. = 4])"));
        answers.add(ask("count(xn:scan-path-index(" + records + ", 0, '/root/" + name + "'))"));
        answers.add(ask("count(xn:scan-name-index(" + records + ", 0, fn:QName('', '" + name + "')))"));
      }
    }
    answers.add("definitions " + definitionsOf(revision));
    answers.add("paths " + pathsOf(revision));
    answers.add("nodes " + nodesOf(revision));
    return answers;
  }

  private String ask(final String query) {
    final ByteArrayOutputStream out = new ByteArrayOutputStream();
    try (PrintStream printer = new PrintStream(out, true, StandardCharsets.UTF_8)) {
      new Query(chain, query).serialize(context, printer);
    } catch (final QueryException refusal) {
      return query + " -> " + refusal.getCode();
    }
    return query + " -> " + out.toString(StandardCharsets.UTF_8).trim().replaceAll("\\s+", " ");
  }

  private String definitionsOf(final int revision) {
    final IndexController<?, ?> controller = session.getRtxIndexController(revision);
    final Map<String, String> definitions = new TreeMap<>();
    for (final IndexDef definition : controller.getIndexes().getIndexDefs()) {
      definitions.put(definition.getType() + " " + definition.getID(), String.valueOf(definition.getPaths()));
    }
    return definitions.toString();
  }

  private String pathsOf(final int revision) {
    final Map<String, Long> paths = new TreeMap<>();
    try (PathSummaryReader summary = session.openPathSummary(revision)) {
      for (final Axis axis = new DescendantAxis(summary); axis.hasNext();) {
        axis.nextLong();
        paths.put(summary.getPath() + " " + summary.getPathKind(), summary.getReferences());
      }
    }
    return paths.toString();
  }

  private String nodesOf(final int revision) {
    final StringBuilder nodes = new StringBuilder();
    try (NodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx(revision)) {
      for (final Axis axis = new DescendantAxis((NodeCursor) reader, IncludeSelf.YES); axis.hasNext();) {
        nodes.append(axis.nextLong())
             .append(':')
             .append(((NodeCursor) reader).getKind())
             .append(':')
             .append(reader.getName())
             .append(':')
             .append(reader.getHash())
             .append(' ');
      }
      final Instant committed = reader.getRevisionTimestamp();
      nodes.append(reader.getMaxNodeKey())
           .append(' ')
           .append(committed)
           .append(" is revision ")
           .append(session.getRevisionNumber(committed))
           .append(" after ")
           .append(session.getRevisionNumber(committed.minusNanos(1000)));
    }
    return nodes.toString();
  }

  @Override
  public void close() throws Exception {
    session.close();
    database.close();
    chain.close();
    context.close();
    store.close();
  }

  /** Another process that does what it is told, one line at a time. */
  static final class Other implements AutoCloseable {
    private final Process process;
    private final BufferedReader answers;
    private final PrintStream orders;

    Other(final java.nio.file.Path log) throws IOException {
      process =
          new ProcessBuilder(List.of(java.nio.file.Path.of(System.getProperty("java.home"), "bin", "java").toString(),
              "-Xmx256m", "-XX:TieredStopAtLevel=1", "--enable-preview", "--enable-native-access=ALL-UNNAMED",
              "--add-modules=jdk.incubator.vector", "-Dsirix.allocator.maxSize=128M", "-cp",
              System.getProperty("java.class.path"), HistoryInAProcess.class.getName())).redirectError(log.toFile())
                                                                                        .start();
      answers = process.inputReader(StandardCharsets.UTF_8);
      orders = new PrintStream(process.getOutputStream(), true, StandardCharsets.UTF_8);
    }

    /** What the other process says about every revision of the store. */
    List<List<String>> answers(final java.nio.file.Path root, final Document document) throws IOException {
      final List<List<String>> revisions = new ArrayList<>();
      for (final String line : order("ask " + document + " 0 " + root)) {
        if (line.isEmpty()) {
          revisions.add(new ArrayList<>());
        } else {
          revisions.getLast().add(line);
        }
      }
      return revisions;
    }

    /** Lets the other process cut the history and go on with it. */
    void truncateAndContinue(final java.nio.file.Path root, final Document document, final int number)
        throws IOException {
      order("edit " + document + " " + number + " " + root);
    }

    private List<String> order(final String order) throws IOException {
      orders.println(order);
      final List<String> lines = new ArrayList<>();
      for (String line = answers.readLine(); !END.equals(line); line = answers.readLine()) {
        if (line == null) {
          throw new IllegalStateException("the other process died on: " + order);
        }
        if (line.startsWith(ANSWER)) {
          lines.add(line.substring(ANSWER.length()));
        }
      }
      return lines;
    }

    @Override
    public void close() throws InterruptedException {
      orders.close();
      if (!process.waitFor(20, TimeUnit.SECONDS)) {
        process.destroyForcibly();
      }
    }
  }

  /** Each line: {@code ask|edit}, the kind of document, a number, the directory of the store. */
  public static void main(final String[] args) throws Exception {
    final BufferedReader orders = new BufferedReader(new InputStreamReader(System.in, StandardCharsets.UTF_8));
    final PrintStream out = new PrintStream(System.out, true, StandardCharsets.UTF_8);
    for (String line = orders.readLine(); line != null; line = orders.readLine()) {
      final String[] order = line.split(" ", 4);
      final int number = Integer.parseInt(order[2]);
      try (HistoryInAProcess history = open(java.nio.file.Path.of(order[3]), Document.valueOf(order[1]))) {
        if ("edit".equals(order[0])) {
          // The caches of this process know the removed revisions as well.
          history.answers(history.newestRevision());
          history.change(Change.TRUNCATE, number);
          history.change(Change.INSERT, number + 1);
          history.change(Change.RENAME, number + 2);
        } else {
          for (int revision = 1; revision <= history.newestRevision(); revision++) {
            out.println(ANSWER);
            history.answers(revision).forEach(answer -> out.println(ANSWER + answer));
          }
        }
      }
      out.println(END);
    }
  }
}
