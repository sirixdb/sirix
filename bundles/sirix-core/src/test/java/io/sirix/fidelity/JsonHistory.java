package io.sirix.fidelity;

import static java.util.Objects.requireNonNull;

import com.google.gson.stream.JsonReader;
import io.brackit.query.atomic.QNm;
import io.brackit.query.jdm.Type;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.AfterCommitState;
import io.sirix.access.trx.node.HashType;
import io.sirix.access.trx.node.json.objectvalue.ArrayValue;
import io.sirix.access.trx.node.json.objectvalue.BooleanValue;
import io.sirix.access.trx.node.json.objectvalue.NullValue;
import io.sirix.access.trx.node.json.objectvalue.NumberValue;
import io.sirix.access.trx.node.json.objectvalue.ObjectRecordValue;
import io.sirix.access.trx.node.json.objectvalue.ObjectValue;
import io.sirix.access.trx.node.json.objectvalue.StringValue;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.exception.SirixUsageException;
import io.sirix.index.IndexDef;
import io.sirix.index.IndexDefs;
import io.sirix.index.path.summary.PathSummaryReader;
import io.sirix.io.StorageType;
import io.sirix.io.bytepipe.ByteHandlerPipeline;
import io.sirix.io.bytepipe.FFILz4Compressor;
import io.sirix.node.NodeKind;
import io.sirix.service.json.serialize.JsonSerializer;
import io.sirix.service.json.shredder.JacksonJsonShredder;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.settings.RegionCompressionType;
import io.sirix.settings.StringCompressionType;
import io.sirix.settings.VersioningType;
import java.io.StringReader;
import java.io.StringWriter;
import java.math.BigDecimal;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.SplittableRandom;
import java.util.TreeSet;
import org.jspecify.annotations.Nullable;

/**
 * One random history of a JSON resource beside a model in plain Java objects. The seed decides the
 * settings of the resource, every call and every value, so a failure is repeated by its seed and
 * number of steps.
 */
final class JsonHistory implements AutoCloseable {

  private static final String RESOURCE = "resource";

  /**
   * A node of the model. {@code value} is a String, Number or Boolean; {@code null} for the others.
   */
  static final class Node {
    long key = -1;
    @Nullable
    String name;
    Kind kind;
    @Nullable
    Object value;
    /** The number came from JSON text: its type is not prescribed, its value is. */
    boolean literal;
    @Nullable
    Node parent;
    final List<Node> children = new ArrayList<>();

    Node(final @Nullable String name, final Kind kind, final @Nullable Object value) {
      this.name = name;
      this.kind = kind;
      this.value = value;
    }

    Node copy() {
      final Node copy = new Node(name, kind, value);
      copy.key = key;
      copy.literal = literal;
      for (final Node child : children) {
        copy.add(copy.children.size(), child.copy());
      }
      return copy;
    }

    void add(final int position, final Node child) {
      child.parent = this;
      children.add(position, child);
    }

    boolean container() {
      return kind == Kind.OBJECT || kind == Kind.ARRAY;
    }

    int index() {
      return requireNonNull(parent).children.indexOf(this);
    }
  }

  enum Kind {
    OBJECT, ARRAY, STRING, NUMBER, BOOLEAN, NULL
  }

  private final SplittableRandom random;
  private final int halfPairs;
  private final Path store;
  private final ResourceConfiguration configuration;
  private final AfterCommitState afterCommit;
  private final int autoCommit;
  private final boolean indexes;
  final List<String> log = new ArrayList<>();
  /** The document of every revision; {@code null} for one an automatic commit made. */
  private final List<@Nullable Node> revisions = new ArrayList<>();
  private Database<JsonResourceSession> database;
  private JsonResourceSession session;
  private JsonNodeTrx writer;
  private Node document = new Node(null, Kind.ARRAY, null);
  int refused;
  int commits;

  JsonHistory(final Path store, final long seed, final int halfPairs) {
    this.store = store;
    this.halfPairs = halfPairs;
    random = new SplittableRandom(seed);
    final VersioningType versioning =
        VersioningType.values()[(int) Math.floorMod(seed, VersioningType.values().length)];
    final boolean pathSummary = random.nextInt(4) != 0;
    final HashType hash = random.nextBoolean()
        ? HashType.ROLLING
        : HashType.NONE;
    final ResourceConfiguration.Builder builder =
        ResourceConfiguration.newBuilder(RESOURCE)
                             .versioningApproach(versioning)
                             .maxNumberOfRevisionsToRestore(1 + random.nextInt(5))
                             .hashType(hash)
                             .descendantCounts(hash != HashType.NONE || random.nextBoolean())
                             .useDeweyIDs(random.nextInt(3) == 0)
                             .deweyIdSiblingDistance(2 + 2 * random.nextInt(9))
                             .useTextCompression(random.nextBoolean())
                             .buildPathSummary(pathSummary)
                             .buildPathStatistics(pathSummary && random.nextBoolean())
                             .storeChildCount(random.nextInt(4) != 0)
                             .storeNodeHistory(random.nextInt(4) != 0)
                             .storeDiffs(random.nextInt(4) != 0)
                             .storageType(random.nextBoolean()
                                 ? StorageType.FILE_CHANNEL
                                 : StorageType.MEMORY_MAPPED)
                             .requirePreconditions(random.nextBoolean())
                             .customCommitTimestamps(random.nextBoolean())
                             .verifyChecksumsOnRead(random.nextInt(4) != 0)
                             .saltRecordPages(random.nextInt(4) != 0)
                             .repairBulkInsertHashes(random.nextBoolean())
                             .regionCompressionType(
                                 RegionCompressionType.values()[random.nextInt(RegionCompressionType.values().length)])
                             .stringCompressionType(random.nextBoolean()
                                 ? StringCompressionType.FSST
                                 : StringCompressionType.NONE);
    if (random.nextInt(4) == 0) {
      builder.byteHandlerPipeline(new ByteHandlerPipeline(new FFILz4Compressor()));
    }
    configuration = builder.build();
    afterCommit = random.nextInt(3) == 0
        ? AfterCommitState.KEEP_OPEN_ASYNC_FLUSH
        : AfterCommitState.KEEP_OPEN;
    autoCommit = random.nextInt(5) == 0
        ? 2 + random.nextInt(9)
        : 0;
    indexes = pathSummary && random.nextInt(3) != 0;
    log.add(configuration + " auto=" + autoCommit + " " + afterCommit + " indexes=" + indexes);
    Databases.createJsonDatabase(new DatabaseConfiguration(store));
    database = Databases.openJsonDatabase(store);
    database.createResource(configuration);
    session = database.beginResourceSession(RESOURCE);
    writer = begin();
    writer.insertArrayAsFirstChild();
    document.key = writer.getNodeKey();
    revisions.add(null);
    if (indexes) {
      createIndexes();
    }
    commit();
  }

  private JsonNodeTrx begin() {
    return autoCommit > 0
        ? session.beginNodeTrx(autoCommit, afterCommit)
        : session.beginNodeTrx();
  }

  private void createIndexes() {
    session.getWtxIndexController(writer.getRevisionNumber())
           .createIndexes(Set.of(IndexDefs.createNameIdxDef(0, IndexDef.DbType.JSON),
               IndexDefs.createPathIdxDef(Set.of(), 0, IndexDef.DbType.JSON),
               IndexDefs.createCASIdxDef(false, Type.STR, Set.of(), 0, IndexDef.DbType.JSON)), writer);
  }

  void run(final int steps) {
    for (int step = 0; step < steps; step++) {
      step(step);
    }
    commit();
    reopen();
    checkRevisions(revisions.size());
  }

  private void step(final int step) {
    switch (random.nextInt(20)) {
      case 0, 1 -> commit();
      case 2 -> {
        commit();
        reopen();
        checkRevisions(3);
      }
      case 3 -> {
        if (random.nextInt(3) == 0 && autoCommit == 0) {
          log.add("rollback");
          writer.rollback();
          document = requireNonNull(revisions.getLast()).copy();
        }
      }
      case 4 -> {
        final int target = 1 + random.nextInt(revisions.size() - 1);
        final Node model = revisions.get(target);
        if (random.nextInt(3) == 0 && model != null) {
          commit();
          log.add("revertTo " + target);
          writer.revertTo(target);
          document = model.copy();
          commit();
        }
      }
      case 5, 6 -> rename();
      case 7, 8 -> remove();
      case 9, 10 -> move();
      case 11, 12 -> setValue();
      case 13 -> replace();
      case 14, 15 -> insertText();
      default -> insert();
    }
  }

  // ---- calls ----

  /** Runs a call that is refused exactly if one of the texts holds half a pair. */
  private boolean attempt(final String what, final Runnable call, final @Nullable String... texts) {
    log.add(what);
    final List<String> positions = new ArrayList<>();
    for (final String text : texts) {
      final int half = text == null
          ? -1
          : RandomText.firstHalfPair(text);
      if (half >= 0) {
        positions.add(
            "U+" + Integer.toHexString(text.charAt(half)).toUpperCase(Locale.ROOT) + " at index " + half + ",");
      }
    }
    if (positions.isEmpty()) {
      call.run();
      return true;
    }
    refused++;
    try {
      call.run();
    } catch (final SirixUsageException refusal) {
      if (positions.stream().noneMatch(String.valueOf(refusal.getMessage())::contains)) {
        throw new AssertionError("The refusal does not name " + positions + ": " + refusal.getMessage());
      }
      return false;
    }
    throw new AssertionError("Half a surrogate pair was accepted: " + positions);
  }

  private void insert() {
    final Node anchor = any(true);
    final boolean below = anchor.parent == null || anchor.container() && random.nextBoolean();
    final Node parent = below
        ? anchor
        : requireNonNull(anchor.parent);
    final String name = parent.kind == Kind.OBJECT
        ? RandomText.name(random, halfPairs)
        : null;
    final Node node = scalarOrEmpty(name);
    final int where = random.nextInt(2);
    writer.moveTo(anchor.key);
    if (attempt("insert " + (below
        ? "child "
        : "sibling ") + where + " of " + anchor.key + ": " + show(node), () -> insert(node, below, where), name,
        node.value instanceof String text
            ? text
            : null)) {
      node.key = writer.getNodeKey();
      parent.add(below
          ? (where == 0
              ? 0
              : parent.children.size())
          : anchor.index() + where, node);
    }
  }

  private void insert(final Node node, final boolean below, final int where) {
    if (node.name != null) {
      final ObjectRecordValue<?> value = recordValue(node);
      if (below && where == 0) {
        writer.insertObjectRecordAsFirstChild(node.name, value);
      } else if (below) {
        writer.insertObjectRecordAsLastChild(node.name, value);
      } else if (where == 0) {
        writer.insertObjectRecordAsLeftSibling(node.name, value);
      } else {
        writer.insertObjectRecordAsRightSibling(node.name, value);
      }
      return;
    }
    final int call = (below
        ? 0
        : 2) + where;
    switch (node.kind) {
      case STRING -> {
        final String text = (String) requireNonNull(node.value);
        switch (call) {
          case 0 -> writer.insertStringValueAsFirstChild(text);
          case 1 -> writer.insertStringValueAsLastChild(text);
          case 2 -> writer.insertStringValueAsLeftSibling(text);
          default -> writer.insertStringValueAsRightSibling(text);
        }
      }
      case NUMBER -> {
        final Number number = (Number) requireNonNull(node.value);
        switch (call) {
          case 0 -> writer.insertNumberValueAsFirstChild(number);
          case 1 -> writer.insertNumberValueAsLastChild(number);
          case 2 -> writer.insertNumberValueAsLeftSibling(number);
          default -> writer.insertNumberValueAsRightSibling(number);
        }
      }
      case BOOLEAN -> {
        final boolean value = (Boolean) requireNonNull(node.value);
        switch (call) {
          case 0 -> writer.insertBooleanValueAsFirstChild(value);
          case 1 -> writer.insertBooleanValueAsLastChild(value);
          case 2 -> writer.insertBooleanValueAsLeftSibling(value);
          default -> writer.insertBooleanValueAsRightSibling(value);
        }
      }
      case NULL -> {
        switch (call) {
          case 0 -> writer.insertNullValueAsFirstChild();
          case 1 -> writer.insertNullValueAsLastChild();
          case 2 -> writer.insertNullValueAsLeftSibling();
          default -> writer.insertNullValueAsRightSibling();
        }
      }
      case OBJECT -> {
        switch (call) {
          case 0 -> writer.insertObjectAsFirstChild();
          case 1 -> writer.insertObjectAsLastChild();
          case 2 -> writer.insertObjectAsLeftSibling();
          default -> writer.insertObjectAsRightSibling();
        }
      }
      case ARRAY -> {
        switch (call) {
          case 0 -> writer.insertArrayAsFirstChild();
          case 1 -> writer.insertArrayAsLastChild();
          case 2 -> writer.insertArrayAsLeftSibling();
          default -> writer.insertArrayAsRightSibling();
        }
      }
    }
  }

  private static ObjectRecordValue<?> recordValue(final Node node) {
    return switch (node.kind) {
      case STRING -> new StringValue((String) requireNonNull(node.value));
      case NUMBER -> new NumberValue((Number) requireNonNull(node.value));
      case BOOLEAN -> new BooleanValue((Boolean) requireNonNull(node.value));
      case NULL -> new NullValue();
      case OBJECT -> new ObjectValue();
      case ARRAY -> new ArrayValue();
    };
  }

  /** Inserts a document given as JSON text through one of the two parsers. */
  private void insertText() {
    final Node parent = any(true);
    if (parent.kind != Kind.ARRAY) {
      return;
    }
    Node node = tree(null, 3);
    while (!node.container()) {
      node = tree(null, 3);
    }
    final String json = json(node, random.nextBoolean());
    final boolean gson = random.nextBoolean();
    writer.moveTo(parent.key);
    log.add("insert text below " + parent.key + (gson
        ? " gson "
        : " jackson ") + shorten(json));
    if (gson) {
      final JsonReader reader = JsonShredder.createStringReader(json);
      writer.insertSubtreeAsFirstChild(reader, JsonNodeTrx.Commit.NO);
    } else {
      writer.insertSubtreeAsFirstChild(JacksonJsonShredder.createStringParser(json), JsonNodeTrx.Commit.NO);
    }
    parent.add(0, node);
    writer.moveTo(parent.key);
    writer.moveToFirstChild();
    bind(writer, node);
  }

  private void rename() {
    final Node node = any(false);
    if (node.name == null) {
      return;
    }
    final String name = RandomText.name(random, halfPairs);
    writer.moveTo(node.key);
    if (attempt("rename " + node.key + " to " + shorten(name), () -> writer.setObjectKeyName(name), name)) {
      node.name = name;
    }
  }

  private void remove() {
    final Node node = any(false);
    if (node.parent != null) {
      log.add("remove " + node.key);
      writer.moveTo(node.key);
      writer.remove();
      node.parent.children.remove(node);
    }
  }

  private void move() {
    final Node node = any(false);
    final Node target = any(false);
    if (node.parent == null || target == node || target.parent == null) {
      return;
    }
    for (Node up = target; up != null; up = up.parent) {
      if (up == node) {
        return;
      }
    }
    final boolean member = node.name != null;
    final boolean below = target.container() && (target.kind == Kind.OBJECT) == member && random.nextBoolean();
    if (!below && (target.name != null) != member) {
      return;
    }
    if (below && !target.children.isEmpty() && target.children.getFirst() == node) {
      return;
    }
    log.add("move " + node.key + (below
        ? " below "
        : " right of ") + target.key);
    writer.moveTo(target.key);
    if (below) {
      writer.moveSubtreeToFirstChild(node.key);
    } else {
      writer.moveSubtreeToRightSibling(node.key);
    }
    node.parent.children.remove(node);
    if (below) {
      target.add(0, node);
    } else {
      target.parent.add(target.index() + 1, node);
    }
  }

  private void setValue() {
    final Node node = any(false);
    writer.moveTo(node.key);
    switch (node.kind) {
      case STRING -> {
        final String text = RandomText.text(random, halfPairs);
        if (attempt("set " + node.key + " to " + shorten(text), () -> writer.setStringValue(text), text)) {
          node.value = text;
        }
      }
      case NUMBER -> {
        final Number number = RandomNumber.number(random);
        log.add("set " + node.key + " to " + number.getClass().getSimpleName() + " " + shorten(number.toString()));
        writer.setNumberValue(number);
        node.value = number;
        node.literal = false;
      }
      case BOOLEAN -> {
        final boolean value = random.nextBoolean();
        log.add("set " + node.key + " to " + value);
        writer.setBooleanValue(value);
        node.value = value;
      }
      default -> {
      }
    }
  }

  private void replace() {
    final Node node = any(false);
    if (node.name == null) {
      return;
    }
    final Node value = scalarOrEmpty(node.name);
    writer.moveTo(node.key);
    if (attempt("replace the value of " + node.key + " by " + show(value),
        () -> writer.replaceObjectRecordValue(recordValue(value)), value.value instanceof String text
            ? text
            : null)) {
      final int at = node.index();
      final Node parent = requireNonNull(node.parent);
      parent.children.remove(at);
      parent.add(at, value);
      writer.moveTo(parent.key);
      writer.moveToFirstChild();
      for (int i = 0; i < at; i++) {
        writer.moveToRightSibling();
      }
      value.key = writer.getNodeKey();
    }
  }

  private Node any(final boolean containerOften) {
    final List<Node> all = new ArrayList<>();
    collect(document, all);
    Node node = all.get(random.nextInt(all.size()));
    if (containerOften && !node.container() && random.nextInt(3) != 0) {
      node = requireNonNull(node.parent);
    }
    return node;
  }

  private static void collect(final Node node, final List<Node> all) {
    all.add(node);
    node.children.forEach(child -> collect(child, all));
  }

  private Node scalarOrEmpty(final @Nullable String name) {
    return switch (random.nextInt(8)) {
      case 0 -> new Node(name, Kind.OBJECT, null);
      case 1 -> new Node(name, Kind.ARRAY, null);
      case 2 -> new Node(name, Kind.NULL, null);
      case 3 -> new Node(name, Kind.BOOLEAN, random.nextBoolean());
      case 4, 5 -> new Node(name, Kind.NUMBER, RandomNumber.number(random));
      default -> new Node(name, Kind.STRING, RandomText.text(random, halfPairs));
    };
  }

  private Node tree(final @Nullable String name, final int depth) {
    final int kind = random.nextInt(depth == 0
        ? 4
        : 8);
    if (kind == 0) {
      return new Node(name, Kind.NULL, null);
    }
    if (kind == 1) {
      return new Node(name, Kind.BOOLEAN, random.nextBoolean());
    }
    if (kind == 2) {
      final Node number = new Node(name, Kind.NUMBER, new BigDecimal(RandomNumber.literal(random)));
      number.literal = true;
      return number;
    }
    if (kind == 3) {
      return new Node(name, Kind.STRING, RandomText.text(random, 0));
    }
    final Node container = new Node(name, kind < 6
        ? Kind.OBJECT
        : Kind.ARRAY, null);
    for (int i = random.nextInt(5); i > 0; i--) {
      container.add(container.children.size(), tree(container.kind == Kind.OBJECT
          ? RandomText.name(random, 0)
          : null, depth - 1));
    }
    return container;
  }

  // ---- commits and checks ----

  private void commit() {
    log.add("commit -> " + writer.getRevisionNumber());
    check(writer, document, "the writer before the commit");
    writer.commit();
    commits++;
    final int newest = session.getMostRecentRevisionNumber();
    while (revisions.size() < newest) {
      revisions.add(null);
    }
    if (revisions.size() == newest) {
      revisions.add(document.copy());
    } else {
      revisions.set(newest, document.copy());
    }
    check(writer, document, "the writer after the commit");
    try (JsonNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx()) {
      check(reader, document, "revision " + newest + " after the commit");
    }
  }

  private void reopen() {
    log.add("reopen");
    writer.close();
    session.close();
    database.close();
    Databases.clearGlobalCaches();
    database = Databases.openJsonDatabase(store);
    session = database.beginResourceSession(RESOURCE);
    writer = begin();
    check(writer, document, "the writer after a reopen");
  }

  private void checkRevisions(final int count) {
    for (int revision = revisions.size() - 1; revision >= Math.max(1, revisions.size() - count); revision--) {
      final Node model = revisions.get(revision);
      if (model != null) {
        try (JsonNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx(revision)) {
          check(reader, model, "revision " + revision + " after a reopen");
          checkText(reader, model, revision);
          if (configuration.withPathSummary) {
            checkPaths(reader, model, revision);
          }
          if (indexes) {
            checkNames(reader, model, revision);
          }
        }
      }
    }
  }

  /**
   * Members with one path have one class in the path summary, and the names on the way to it are
   * theirs.
   */
  private void checkPaths(final JsonNodeReadOnlyTrx reader, final Node model, final int revision) {
    final List<Node> all = new ArrayList<>();
    collect(model, all);
    final Map<List<String>, Long> classes = new HashMap<>();
    final Map<Long, Integer> references = new HashMap<>();
    try (PathSummaryReader summary = session.openPathSummary(revision)) {
      for (final Node node : all) {
        if (node.name == null) {
          continue;
        }
        final String at = "member " + node.key + " of revision " + revision + ": ";
        same(true, reader.moveTo(node.key), at + "exists");
        same(reader.getStorageEngineReader().keyForName(node.name, reader.getKind()), reader.getNameKey(),
            at + "name key");
        final long pathKey = reader.getPathNodeKey();
        final List<String> path = new ArrayList<>();
        final List<String> steps = new ArrayList<>();
        for (Node up = node; up != null; up = up.parent) {
          if (up.kind == Kind.ARRAY) {
            steps.add(null);
          }
          if (up.name != null) {
            path.add(up.name);
            steps.add(up.name);
          }
        }
        final Long known = classes.putIfAbsent(steps, pathKey);
        same(known == null
            ? pathKey
            : known, pathKey, at + "path class");
        references.merge(pathKey, 1, Integer::sum);
        final List<String> found = new ArrayList<>();
        same(true, summary.moveTo(pathKey), at + "path class exists");
        if (node.kind == Kind.ARRAY) {
          // An array has a class of its own below the one of its name.
          references.merge(summary.getParentKey(), 1, Integer::sum);
        }
        do {
          if (summary.getPathKind() == NodeKind.OBJECT_NAMED_OBJECT) {
            found.add(requireNonNull(summary.getName()).getLocalName());
          }
        } while (summary.moveToParent() && !summary.isDocumentRoot());
        same(path, found, at + "path");
      }
      same(classes.size(), (int) classes.values().stream().distinct().count(), "path classes of revision " + revision);
      references.forEach((pathKey, count) -> {
        summary.moveTo(pathKey);
        final long read = summary.getReferences();
        same(count.longValue(), read, "references of path " + pathKey + " of revision " + revision);
      });
    }
  }

  private void checkNames(final JsonNodeReadOnlyTrx reader, final Node model, final int revision) {
    final var controller = session.getRtxIndexController(revision);
    final IndexDef names =
        controller.getIndexes().getIndexDefs().stream().filter(IndexDef::isNameIndex).findFirst().orElseThrow();
    final List<Node> all = new ArrayList<>();
    collect(model, all);
    final Set<String> known = new TreeSet<>(Arrays.asList("Aa", "BB", "", "?", "nowhere"));
    all.forEach(node -> {
      if (node.name != null) {
        known.add(node.name);
      }
    });
    for (final String name : known) {
      final Set<Long> expected = new TreeSet<>();
      all.forEach(node -> {
        if (name.equals(node.name)) {
          expected.add(node.key);
        }
      });
      final Set<Long> found = new TreeSet<>();
      final var hits =
          controller.openNameIndex(reader.getStorageEngineReader(), names, controller.createNameFilter(Set.of(name)));
      while (hits.hasNext()) {
        hits.next().getNodeKeys().forEach(found::add);
      }
      same(expected, found, "members named " + shorten(name) + " in the name index of revision " + revision);
    }
  }

  private void checkText(final JsonNodeReadOnlyTrx reader, final Node model, final int revision) {
    if (!printable(model)) {
      return;
    }
    final StringWriter text = new StringWriter();
    JsonSerializer.newBuilder(session, text, revision).build().call();
    final Node parsed = JsonText.parse(new StringReader(text.toString()));
    compare(model, parsed, "the text of revision " + revision + " at ");
  }

  private static boolean printable(final Node node) {
    return !(node.value instanceof Double number && !Double.isFinite(number))
        && node.children.stream().allMatch(JsonHistory::printable);
  }

  static void compare(final Node expected, final Node actual, final String where) {
    same(expected.kind, actual.kind, where + "kind");
    same(expected.name, actual.name, where + "name");
    if (expected.value instanceof Number number) {
      final BigDecimal wanted = decimal(number);
      if (wanted.compareTo(decimal((Number) requireNonNull(actual.value))) != 0) {
        same(number, actual.value, where + "number");
      }
    } else {
      same(expected.value, actual.value, where + "value");
    }
    same(expected.children.size(), actual.children.size(), where + "children");
    for (int i = 0; i < expected.children.size(); i++) {
      compare(expected.children.get(i), actual.children.get(i), where + "/" + i);
    }
  }

  static BigDecimal decimal(final Number number) {
    return new BigDecimal(number.toString());
  }

  /** The cursor stands on the first node; every node of the subtree has to be as in the model. */
  private void check(final JsonNodeReadOnlyTrx reader, final Node model, final String where) {
    reader.moveToDocumentRoot();
    if (!reader.moveToFirstChild()) {
      throw new AssertionError(where + ": the document is empty");
    }
    walk(reader, model, where, false);
    same(false, reader.hasRightSibling(), where + ": a second root");
  }

  private void bind(final JsonNodeReadOnlyTrx reader, final Node model) {
    walk(reader, model, "the inserted text", true);
  }

  private void walk(final JsonNodeReadOnlyTrx reader, final Node model, final String where, final boolean bind) {
    if (bind) {
      model.key = reader.getNodeKey();
    }
    final String at = where + ", node " + reader.getNodeKey() + ": ";
    same(model.key, reader.getNodeKey(), at + "key");
    same(model.kind, kind(reader.getKind()), at + "kind");
    final QNm name = reader.getName();
    same(model.name, model.name == null && (reader.getKind() == NodeKind.ARRAY || reader.getKind() == NodeKind.OBJECT)
        ? null
        : name == null
            ? null
            : name.getLocalName(),
        at + "name");
    switch (model.kind) {
      case STRING -> same(model.value, reader.getValue(), at + "text");
      case NUMBER -> {
        final Number number = requireNonNull(reader.getNumberValue(), at + "number");
        if (!model.literal) {
          same(model.value, number, at + "number");
        } else if (decimal(number).compareTo((BigDecimal) requireNonNull(model.value)) != 0) {
          same(model.value, number, at + "number");
        }
      }
      case BOOLEAN -> same(model.value, reader.getBooleanValue(), at + "boolean");
      default -> {
      }
    }
    if (configuration.storeChildCount() && model.container()) {
      same((long) model.children.size(), reader.getChildCount(), at + "child count");
    }
    if (configuration.areDeweyIDsStored && reader.getDeweyID() == null) {
      throw new AssertionError(at + "no DeweyID");
    }
    if (model.children.isEmpty()) {
      same(false, reader.hasFirstChild(), at + "a child");
      return;
    }
    same(true, reader.moveToFirstChild(), at + "first child");
    for (int i = 0; i < model.children.size(); i++) {
      if (i > 0) {
        same(true, reader.moveToRightSibling(), at + "child " + i);
      }
      walk(reader, model.children.get(i), where, bind);
    }
    same(false, reader.hasRightSibling(), at + "one child more");
    reader.moveToParent();
  }

  private static Kind kind(final NodeKind kind) {
    return switch (kind) {
      case OBJECT, OBJECT_NAMED_OBJECT -> Kind.OBJECT;
      case ARRAY, OBJECT_NAMED_ARRAY -> Kind.ARRAY;
      case STRING_VALUE, OBJECT_NAMED_STRING -> Kind.STRING;
      case NUMBER_VALUE, OBJECT_NAMED_NUMBER -> Kind.NUMBER;
      case BOOLEAN_VALUE, OBJECT_NAMED_BOOLEAN -> Kind.BOOLEAN;
      case NULL_VALUE, OBJECT_NAMED_NULL -> Kind.NULL;
      default -> throw new AssertionError("A node of kind " + kind);
    };
  }

  private static void same(final @Nullable Object expected, final @Nullable Object actual, final String where) {
    if (!Objects.equals(expected, actual)) {
      throw new AssertionError(
          where + ": expected " + shorten(String.valueOf(expected)) + " but read " + shorten(String.valueOf(actual)));
    }
  }

  private static String show(final Node node) {
    return (node.name == null
        ? ""
        : shorten(node.name) + ": ") + node.kind
        + (node.value == null
            ? ""
            : " " + node.value.getClass().getSimpleName() + " " + shorten(node.value.toString()));
  }

  static String shorten(final String text) {
    final StringBuilder shown = new StringBuilder();
    for (int i = 0; i < Math.min(60, text.length()); i++) {
      final char c = text.charAt(i);
      if (c >= ' ' && c < 0x7f) {
        shown.append(c);
      } else {
        shown.append(String.format("\\u%04x", (int) c));
      }
    }
    return "'" + shown + (text.length() > 60
        ? "...'(" + text.length() + ")"
        : "'");
  }

  /** {@code escapes}: every char but ASCII as an escape; else only what JSON demands. */
  static String json(final Node node, final boolean escapes) {
    final StringBuilder json = new StringBuilder();
    JsonText.write(node, escapes, json);
    return json.toString();
  }

  @Override
  public void close() {
    try {
      writer.close();
    } finally {
      try {
        session.close();
      } finally {
        database.close();
        Databases.clearGlobalCaches();
      }
    }
  }
}
