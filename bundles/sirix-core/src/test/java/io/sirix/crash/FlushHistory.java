package io.sirix.crash;

import com.google.gson.stream.JsonReader;
import io.brackit.query.atomic.QNm;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.AfterCommitState;
import io.sirix.access.trx.node.HashType;
import io.sirix.access.trx.node.json.objectvalue.StringValue;
import io.sirix.api.Database;
import io.sirix.api.NodeCursor;
import io.sirix.api.NodeReadOnlyTrx;
import io.sirix.api.NodeTrx;
import io.sirix.api.ResourceSession;
import io.sirix.api.StorageEngineWriter;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.index.path.summary.PathSummaryOracle;
import io.sirix.index.path.summary.PathSummaryReader;
import io.sirix.io.StorageType;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.service.xml.shredder.XmlShredder;
import io.sirix.settings.VersioningType;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.TreeMap;
import java.util.function.IntConsumer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * TXN-314: a random history of one resource whose transactions flush at random places, next to a
 * model of the document that knows nothing of the store.
 *
 * <p>
 * The document is a list of rows and a row is a list of named values: an array of objects in JSON,
 * elements with attributes and child elements in XML. The model holds the rows as they must be
 * read. Every committed revision is compared with the rows the model had at that commit, value by
 * value and in order, and its path summary with the names the model counts.
 */
final class FlushHistory implements AutoCloseable {

  static final String RESOURCE = PowerLossSimulationTest.RESOURCE;

  /** Names of an ordinary row; few, so that rows share paths and a path loses its last record. */
  private static final int NAMES = 40;

  /** Names of a wide row: more than one page of the path summary holds. */
  private static final int WIDE = 1_100;

  enum Action {
    IMPORT, WIDE, SET, SET_LONG, REWRITE, RENAME, ADD, REMOVE_VALUE, REMOVE_ROW, FLUSH, FLUSH_AND_WAIT, COMMIT, ROLLBACK, REOPEN
  }

  /** @param pick chooses rows, values and names of the step */
  record Step(Action action, int amount, long pick) {
  }

  record Store(boolean json, VersioningType versioning, HashType hash, int changesPerFlush) {
  }

  /** One named value; {@code key} is the record that carries the name. */
  private static final class Value {
    private final long key;
    private String name;
    private String text;

    private Value(final long key, final String name, final String text) {
      this.key = key;
      this.name = name;
      this.text = text;
    }
  }

  private static final class Row {
    private final long key;
    private final List<Value> values = new ArrayList<>();

    private Row(final long key) {
      this.key = key;
    }

    private boolean has(final String name) {
      return values.stream().anyMatch(value -> value.name.equals(name));
    }
  }

  private final Path directory;
  private final Store store;
  private final IntConsumer acknowledged;
  private final Map<Integer, List<String>> revisions = new TreeMap<>();
  private List<Row> rows = new ArrayList<>();
  private List<Row> committed = new ArrayList<>();
  private int flushes;

  private Database<? extends ResourceSession<?, ?>> database;
  private ResourceSession<?, ?> session;
  private Document document;

  /**
   * @param acknowledged is told every revision as soon as its commit has returned
   */
  FlushHistory(final Path directory, final Store store, final IntConsumer acknowledged) {
    this.directory = directory;
    this.store = store;
    this.acknowledged = acknowledged;
    create(directory, store);
    open();
    document.begin();
    commit();
  }

  private static void create(final Path directory, final Store store) {
    final ResourceConfiguration configuration = ResourceConfiguration.newBuilder(RESOURCE)
                                                                     .storageType(StorageType.FILE_CHANNEL)
                                                                     .versioningApproach(store.versioning)
                                                                     .hashType(store.hash)
                                                                     .buildPathSummary(true)
                                                                     .storeChildCount(true)
                                                                     .storeDiffs(false)
                                                                     .build();
    if (store.json) {
      Databases.createJsonDatabase(new DatabaseConfiguration(directory));
      try (final var database = Databases.openJsonDatabase(directory)) {
        database.createResource(configuration);
      }
    } else {
      Databases.createXmlDatabase(new DatabaseConfiguration(directory));
      try (final var database = Databases.openXmlDatabase(directory)) {
        database.createResource(configuration);
      }
    }
  }

  private void open() {
    if (store.json) {
      final var opened = Databases.openJsonDatabase(directory);
      final JsonResourceSession json = opened.beginResourceSession(RESOURCE);
      database = opened;
      session = json;
      document = new JsonDocument(json.beginNodeTrx(store.changesPerFlush, AfterCommitState.KEEP_OPEN_ASYNC_FLUSH));
    } else {
      final var opened = Databases.openXmlDatabase(directory);
      final XmlResourceSession xml = opened.beginResourceSession(RESOURCE);
      database = opened;
      session = xml;
      document = new XmlDocument(xml.beginNodeTrx(store.changesPerFlush, AfterCommitState.KEEP_OPEN_ASYNC_FLUSH));
    }
  }

  int flushes() {
    return flushes;
  }

  Map<Integer, List<String>> revisions() {
    return revisions;
  }

  void run(final List<Step> steps) {
    for (final Step step : steps) {
      apply(step);
    }
    commit();
  }

  private void apply(final Step step) {
    final Random random = new Random(step.pick);
    switch (step.action) {
      case IMPORT -> {
        for (int i = 0; i < step.amount; i++) {
          insertRow(names(random, 1 + random.nextInt(NAMES)), random);
        }
      }
      case WIDE -> {
        final List<String> names = new ArrayList<>(WIDE);
        for (int i = 0; i < WIDE; i++) {
          names.add("w" + i);
        }
        insertRow(names, random);
      }
      case SET -> set(random, step.amount, 1 + random.nextInt(60));
      case SET_LONG -> set(random, step.amount, 900 + random.nextInt(1_500));
      case REWRITE -> {
        // The same few records again and again, until the heap of their page is full of old ones.
        for (int i = 0; i < 40; i++) {
          final Random same = new Random(step.pick);
          set(same, step.amount, 300 + i);
        }
      }
      case RENAME -> {
        for (int i = 0; i < step.amount && !rows.isEmpty(); i++) {
          final Row row = rows.get(random.nextInt(rows.size()));
          if (!row.values.isEmpty()) {
            final Value value = row.values.get(random.nextInt(row.values.size()));
            final String name = value.name.charAt(0) + "r" + random.nextInt(NAMES);
            if (!row.has(name)) {
              document.rename(value.key, name);
              value.name = name;
            }
          }
        }
      }
      case ADD -> {
        for (int i = 0; i < step.amount && !rows.isEmpty(); i++) {
          final Row row = rows.get(random.nextInt(rows.size()));
          final String name = "e" + random.nextInt(NAMES);
          if (!row.has(name)) {
            final String text = text(random, 1 + random.nextInt(60));
            row.values.add(new Value(document.add(row, name, text), name, text));
          }
        }
      }
      case REMOVE_VALUE -> {
        for (int i = 0; i < step.amount && !rows.isEmpty(); i++) {
          final Row row = rows.get(random.nextInt(rows.size()));
          if (!row.values.isEmpty()) {
            document.remove(row.values.remove(random.nextInt(row.values.size())).key);
          }
        }
      }
      case REMOVE_ROW -> {
        for (int i = 0; i < step.amount && !rows.isEmpty(); i++) {
          document.remove(rows.remove(random.nextInt(rows.size())).key);
        }
      }
      case FLUSH -> flush(false);
      case FLUSH_AND_WAIT -> flush(true);
      case COMMIT -> commit();
      case ROLLBACK -> {
        document.trx().rollback();
        rows = copy(committed);
      }
      case REOPEN -> {
        // The open transaction ends without a commit.
        close();
        Databases.clearGlobalCaches();
        rows = copy(committed);
        open();
      }
    }
    if (step.action != Action.FLUSH) {
      assertEquals(lines(rows), document.read(), () -> "uncommitted state after " + step);
    }
  }

  private void flush(final boolean wait) {
    final StorageEngineWriter writer = document.trx().getStorageEngineWriter();
    writer.asyncFlush();
    if (wait) {
      writer.awaitPendingAsyncFlush();
    }
    flushes++;
  }

  private void insertRow(final List<String> names, final Random random) {
    final List<Value> values = new ArrayList<>(names.size());
    for (final String name : names) {
      values.add(new Value(-1, name, text(random, 1 + random.nextInt(30))));
    }
    final boolean first = random.nextInt(4) == 0;
    final Row stored = document.insertRow(values, first);
    // Keys come from the store, names and texts from the model. XML does not order attributes.
    final Map<String, String> texts = new LinkedHashMap<>();
    values.forEach(value -> texts.put(value.name, value.text));
    final Row row = new Row(stored.key);
    for (final Value value : stored.values) {
      row.values.add(new Value(value.key, value.name, texts.remove(value.name)));
    }
    assertTrue(texts.isEmpty(), () -> "values that were not stored: " + texts);
    rows.add(first
        ? 0
        : rows.size(), row);
  }

  private void set(final Random random, final int amount, final int length) {
    for (int i = 0; i < amount && !rows.isEmpty(); i++) {
      final Row row = rows.get(random.nextInt(rows.size()));
      if (!row.values.isEmpty()) {
        final Value value = row.values.get(random.nextInt(row.values.size()));
        value.text = text(random, length);
        document.set(value.key, value.text);
      }
    }
  }

  /** Distinct names: attributes start with an a and come first, as XML stores them. */
  private static List<String> names(final Random random, final int count) {
    final Set<String> attributes = new LinkedHashSet<>();
    final Set<String> elements = new LinkedHashSet<>();
    for (int i = 0; i < count; i++) {
      final int name = random.nextInt(NAMES);
      if (name % 4 == 0) {
        attributes.add("a" + name);
      } else {
        elements.add("e" + name);
      }
    }
    final List<String> names = new ArrayList<>(attributes);
    names.addAll(elements);
    return names;
  }

  private static String text(final Random random, final int length) {
    final char[] text = new char[length];
    for (int i = 0; i < length; i++) {
      text[i] = (char) ('A' + random.nextInt(26));
    }
    return new String(text);
  }

  private void commit() {
    document.trx().commit();
    final int revision = session.getMostRecentRevisionNumber();
    revisions.put(revision, lines(rows));
    committed = copy(rows);
    acknowledged.accept(revision);
  }

  private static List<Row> copy(final List<Row> rows) {
    final List<Row> copy = new ArrayList<>(rows.size());
    for (final Row row : rows) {
      final Row copied = new Row(row.key);
      for (final Value value : row.values) {
        copied.values.add(new Value(value.key, value.name, value.text));
      }
      copy.add(copied);
    }
    return copy;
  }

  private static List<String> lines(final List<Row> rows) {
    final List<String> lines = new ArrayList<>();
    for (final Row row : rows) {
      lines.add("row " + row.key);
      for (final Value value : row.values) {
        lines.add(value.key + " " + value.name + "=" + value.text);
      }
    }
    return lines;
  }

  /** Reads every revision of the closed resource again. */
  void verifyClosed() {
    verify(directory, store, revisions, revisions.size(), revisions.size());
  }

  /**
   * Opens the store at {@code directory} without anything cached and compares every revision with the
   * model.
   *
   * @param least the newest revision whose commit had returned
   * @param most the revision a commit was writing, or {@code least}
   * @return the newest revision of the store
   */
  static int verify(final Path directory, final Store store, final Map<Integer, List<String>> revisions,
      final int least, final int most) {
    Databases.clearGlobalCaches();
    if (store.json) {
      try (final var database = Databases.openJsonDatabase(directory);
          final var session = database.beginResourceSession(RESOURCE)) {
        return verify(session, least, most, revision -> {
          try (final JsonNodeReadOnlyTrx trx = session.beginNodeReadOnlyTrx(revision);
              final PathSummaryReader summary = session.openPathSummary(revision)) {
            verify(trx, summary, readJson(trx), revisions.get(revision), revision);
          }
        });
      }
    }
    try (final var database = Databases.openXmlDatabase(directory);
        final var session = database.beginResourceSession(RESOURCE)) {
      return verify(session, least, most, revision -> {
        try (final XmlNodeReadOnlyTrx trx = session.beginNodeReadOnlyTrx(revision);
            final PathSummaryReader summary = session.openPathSummary(revision)) {
          verify(trx, summary, readXml(trx), revisions.get(revision), revision);
        }
      });
    }
  }

  private static int verify(final ResourceSession<?, ?> session, final int least, final int most,
      final IntConsumer check) {
    final int newest = session.getMostRecentRevisionNumber();
    assertTrue(newest >= least && newest <= most,
        () -> "newest revision " + newest + ", acknowledged " + least + ", attempted " + most);
    for (int revision = 1; revision <= newest; revision++) {
      check.accept(revision);
    }
    return newest;
  }

  private static <R extends NodeReadOnlyTrx & NodeCursor> void verify(final R trx, final PathSummaryReader summary,
      final List<String> read, final List<String> expected, final int revision) {
    assertEquals(expected, read, () -> "revision " + revision);
    PathSummaryOracle.assertConsistent(trx, summary, true, "revision " + revision);
    final Map<String, Integer> references = new TreeMap<>();
    PathSummaryOracle.snapshot(summary).values().forEach(entry -> {
      final String name = entry.name() == null
          ? ""
          : entry.name().getLocalName();
      if (name.matches("[aew]r?\\d+")) {
        references.merge(name, entry.references(), Integer::sum);
      }
    });
    final Map<String, Integer> names = new TreeMap<>();
    for (final String line : expected) {
      if (!line.startsWith("row ")) {
        names.merge(line.substring(line.indexOf(' ') + 1, line.indexOf('=')), 1, Integer::sum);
      }
    }
    assertEquals(names, references, () -> "names of revision " + revision);
  }

  /**
   * A writer opens the store a crash left, flushes, rolls back, flushes again and commits; the
   * revisions before it stay as they were.
   */
  static void verifyRecovery(final Path directory, final Store store, final Map<Integer, List<String>> revisions,
      final int newest) {
    Databases.clearGlobalCaches();
    final List<String> before = revisions.get(newest);
    if (store.json) {
      try (final var database = Databases.openJsonDatabase(directory);
          final var session = database.beginResourceSession(RESOURCE);
          final JsonNodeTrx trx = session.beginNodeTrx(256, AfterCommitState.KEEP_OPEN_ASYNC_FLUSH)) {
        recover(new JsonDocument(trx), before);
      }
    } else {
      try (final var database = Databases.openXmlDatabase(directory);
          final var session = database.beginResourceSession(RESOURCE);
          final XmlNodeTrx trx = session.beginNodeTrx(256, AfterCommitState.KEEP_OPEN_ASYNC_FLUSH)) {
        recover(new XmlDocument(trx), before);
      }
    }
    final Map<Integer, List<String>> all = new TreeMap<>(revisions);
    all.keySet().removeIf(revision -> revision > newest);
    all.put(newest + 1, before);
    verify(directory, store, all, newest + 1, newest + 1);
  }

  private static void recover(final Document document, final List<String> before) {
    final Random random = new Random(7);
    for (int pass = 0; pass < 2; pass++) {
      if (!document.moveToRoot()) {
        document.begin();
      }
      final List<Row> added = new ArrayList<>();
      for (int i = 0; i < 12; i++) {
        final List<Value> values = new ArrayList<>();
        for (final String name : names(random, NAMES)) {
          values.add(new Value(-1, name, text(random, 20)));
        }
        added.add(document.insertRow(values, true));
      }
      document.trx().getStorageEngineWriter().asyncFlush();
      if (pass == 0) {
        document.trx().rollback();
      } else {
        added.forEach(row -> document.remove(row.key));
      }
      assertEquals(before == null
          ? List.of()
          : before, document.read(), "writer after a crash");
    }
    document.trx().commit();
  }

  @Override
  public void close() {
    if (document != null) {
      final NodeTrx trx = document.trx();
      trx.rollback();
      trx.close();
      session.close();
      database.close();
      document = null;
    }
  }

  // ---------------------------------------------------------------- JSON and XML

  /** The operations of a history on a writer. */
  private interface Document {
    NodeTrx trx();

    /** Moves to the root the rows hang below; false if there is none, with the cursor above it. */
    boolean moveToRoot();

    /** Inserts the root the rows hang below and stays on it. */
    void begin();

    Row insertRow(List<Value> values, boolean first);

    long add(Row row, String name, String text);

    void set(long key, String text);

    void rename(long key, String name);

    void remove(long key);

    List<String> read();
  }

  private static final class JsonDocument implements Document {
    private final JsonNodeTrx trx;

    private JsonDocument(final JsonNodeTrx trx) {
      this.trx = trx;
    }

    @Override
    public NodeTrx trx() {
      return trx;
    }

    @Override
    public boolean moveToRoot() {
      assertTrue(trx.moveToDocumentRoot());
      return trx.moveToFirstChild();
    }

    @Override
    public void begin() {
      trx.insertArrayAsFirstChild();
    }

    @Override
    public Row insertRow(final List<Value> values, final boolean first) {
      final StringBuilder json = new StringBuilder("{");
      for (final Value value : values) {
        json.append(json.length() == 1
            ? "\""
            : ",\"").append(value.name).append("\":\"").append(value.text).append('"');
      }
      assertTrue(trx.moveToDocumentRoot() && trx.moveToFirstChild());
      final long array = trx.getNodeKey();
      final JsonReader reader = JsonShredder.createStringReader(json.append('}').toString());
      if (first) {
        trx.insertSubtreeAsFirstChild(reader, JsonNodeTrx.Commit.NO);
        assertTrue(trx.moveTo(array) && trx.moveToFirstChild());
      } else {
        trx.insertSubtreeAsLastChild(reader, JsonNodeTrx.Commit.NO);
        assertTrue(trx.moveTo(array) && trx.moveToLastChild());
      }
      final Row row = new Row(trx.getNodeKey());
      for (boolean more = trx.moveToFirstChild(); more; more = trx.moveToRightSibling()) {
        row.values.add(new Value(trx.getNodeKey(), trx.getName().getLocalName(), trx.getValue()));
      }
      return row;
    }

    @Override
    public long add(final Row row, final String name, final String text) {
      if (row.values.isEmpty()) {
        assertTrue(trx.moveTo(row.key));
        trx.insertObjectRecordAsFirstChild(name, new StringValue(text));
      } else {
        assertTrue(trx.moveTo(row.values.getLast().key));
        trx.insertObjectRecordAsRightSibling(name, new StringValue(text));
      }
      return trx.getNodeKey();
    }

    @Override
    public void set(final long key, final String text) {
      assertTrue(trx.moveTo(key));
      trx.setStringValue(text);
    }

    @Override
    public void rename(final long key, final String name) {
      assertTrue(trx.moveTo(key));
      trx.setObjectKeyName(name);
    }

    @Override
    public void remove(final long key) {
      assertTrue(trx.moveTo(key));
      trx.remove();
    }

    @Override
    public List<String> read() {
      return readJson(trx);
    }
  }

  private static List<String> readJson(final JsonNodeReadOnlyTrx trx) {
    final List<String> lines = new ArrayList<>();
    assertTrue(trx.moveToDocumentRoot());
    if (!trx.moveToFirstChild()) {
      return lines;
    }
    for (boolean rows = trx.moveToFirstChild(); rows; rows = trx.moveToRightSibling()) {
      final long row = trx.getNodeKey();
      lines.add("row " + row);
      for (boolean more = trx.moveToFirstChild(); more; more = trx.moveToRightSibling()) {
        lines.add(trx.getNodeKey() + " " + trx.getName().getLocalName() + "=" + trx.getValue());
      }
      assertTrue(trx.moveTo(row));
    }
    return lines;
  }

  private static final class XmlDocument implements Document {
    private final XmlNodeTrx trx;

    private XmlDocument(final XmlNodeTrx trx) {
      this.trx = trx;
    }

    @Override
    public NodeTrx trx() {
      return trx;
    }

    @Override
    public boolean moveToRoot() {
      assertTrue(trx.moveToDocumentRoot());
      return trx.moveToFirstChild();
    }

    @Override
    public void begin() {
      trx.insertElementAsFirstChild(new QNm("rows"));
    }

    @Override
    public Row insertRow(final List<Value> values, final boolean first) {
      final StringBuilder xml = new StringBuilder("<row");
      for (final Value value : values) {
        if (value.name.charAt(0) == 'a') {
          xml.append(' ').append(value.name).append("=\"").append(value.text).append('"');
        }
      }
      xml.append('>');
      for (final Value value : values) {
        if (value.name.charAt(0) != 'a') {
          xml.append('<').append(value.name).append('>').append(value.text).append("</").append(value.name).append('>');
        }
      }
      final var reader = XmlShredder.createStringReader(xml.append("</row>").toString());
      assertTrue(trx.moveToDocumentRoot() && trx.moveToFirstChild());
      final long parent = trx.getNodeKey();
      if (first || !trx.moveToLastChild()) {
        assertTrue(trx.moveTo(parent));
        trx.insertSubtreeAsFirstChild(reader, XmlNodeTrx.Commit.No);
        assertTrue(trx.moveTo(parent) && trx.moveToFirstChild());
      } else {
        trx.insertSubtreeAsRightSibling(reader, XmlNodeTrx.Commit.No);
        assertTrue(trx.moveTo(parent) && trx.moveToLastChild());
      }
      final Row row = new Row(trx.getNodeKey());
      readRow(trx, row.key, (key, name, text) -> row.values.add(new Value(key, name, text)));
      return row;
    }

    @Override
    public long add(final Row row, final String name, final String text) {
      assertTrue(trx.moveTo(row.key));
      if (trx.moveToLastChild()) {
        trx.insertElementAsRightSibling(new QNm(name));
      } else {
        trx.insertElementAsFirstChild(new QNm(name));
      }
      final long key = trx.getNodeKey();
      trx.insertTextAsFirstChild(text);
      return key;
    }

    @Override
    public void set(final long key, final String text) {
      assertTrue(trx.moveTo(key));
      if (trx.isElement()) {
        assertTrue(trx.moveToFirstChild());
      }
      trx.setValue(text);
    }

    @Override
    public void rename(final long key, final String name) {
      assertTrue(trx.moveTo(key));
      trx.setName(new QNm(name));
    }

    @Override
    public void remove(final long key) {
      assertTrue(trx.moveTo(key));
      trx.remove();
    }

    @Override
    public List<String> read() {
      return readXml(trx);
    }
  }

  private interface NamedValue {
    void accept(long key, String name, String text);
  }

  /** Attributes in the order they are stored, then child elements; the cursor returns to the row. */
  private static void readRow(final XmlNodeReadOnlyTrx trx, final long row, final NamedValue values) {
    for (int i = 0, n = trx.getAttributeCount(); i < n; i++) {
      assertTrue(trx.moveToAttribute(i));
      values.accept(trx.getNodeKey(), trx.getName().getLocalName(), trx.getValue());
      assertTrue(trx.moveTo(row));
    }
    for (boolean more = trx.moveToFirstChild(); more; more = trx.moveToRightSibling()) {
      final long element = trx.getNodeKey();
      final String name = trx.getName().getLocalName();
      assertTrue(trx.moveToFirstChild());
      values.accept(element, name, trx.getValue());
      assertTrue(trx.moveTo(element));
    }
    assertTrue(trx.moveTo(row));
  }

  private static List<String> readXml(final XmlNodeReadOnlyTrx trx) {
    final List<String> lines = new ArrayList<>();
    assertTrue(trx.moveToDocumentRoot());
    if (!trx.moveToFirstChild()) {
      return lines;
    }
    for (boolean rows = trx.moveToFirstChild(); rows; rows = trx.moveToRightSibling()) {
      final long row = trx.getNodeKey();
      lines.add("row " + row);
      readRow(trx, row, (key, name, text) -> lines.add(key + " " + name + "=" + text));
    }
    return lines;
  }
}
