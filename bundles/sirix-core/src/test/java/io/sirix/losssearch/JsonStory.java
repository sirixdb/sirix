/*
 * Copyright (c) 2027, SirixDB. All rights reserved.
 */
package io.sirix.losssearch;

import com.fasterxml.jackson.core.JsonParser;
import com.google.gson.Strictness;
import com.google.gson.stream.JsonWriter;
import io.brackit.query.atomic.Bool;
import io.brackit.query.atomic.Dbl;
import io.brackit.query.atomic.Dec;
import io.brackit.query.atomic.Int32;
import io.brackit.query.atomic.Null;
import io.brackit.query.atomic.QNm;
import io.brackit.query.atomic.Str;
import io.brackit.query.jdm.Item;
import io.brackit.query.jdm.Sequence;
import io.brackit.query.jsonitem.array.DArray;
import io.brackit.query.jsonitem.object.CompactObject;
import io.sirix.access.trx.node.AfterCommitState;
import io.sirix.access.trx.node.HashType;
import io.sirix.access.trx.node.json.JsonIndexController;
import io.sirix.access.trx.node.json.ParallelBulkJsonImporter;
import io.sirix.access.trx.node.json.objectvalue.ArrayValue;
import io.sirix.access.trx.node.json.objectvalue.BooleanValue;
import io.sirix.access.trx.node.json.objectvalue.NullValue;
import io.sirix.access.trx.node.json.objectvalue.NumberValue;
import io.sirix.access.trx.node.json.objectvalue.ObjectRecordValue;
import io.sirix.access.trx.node.json.objectvalue.ObjectValue;
import io.sirix.access.trx.node.json.objectvalue.StringValue;
import io.sirix.api.Database;
import io.sirix.api.ResourceSession;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonNodeTrx.CheckParentNode;
import io.sirix.api.json.JsonNodeTrx.Commit;
import io.sirix.api.json.JsonNodeTrx.LdjsonResult;
import io.sirix.api.json.JsonNodeTrx.SkipRootToken;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.index.IndexType;
import io.sirix.losssearch.Model.Node;
import io.sirix.losssearch.Model.Rec;
import io.sirix.service.InsertPosition;
import io.sirix.service.json.shredder.JacksonJsonShredder;
import io.sirix.service.json.shredder.JsonShredder;

import java.io.IOException;
import java.io.OutputStream;
import java.io.StringReader;
import java.io.StringWriter;
import java.io.UncheckedIOException;
import java.math.BigDecimal;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;

/** A JSON history. */
final class JsonStory extends Story<JsonNodeReadOnlyTrx, JsonNodeTrx> {

  JsonStory(final Scenario plan, final String resource, final OutputStream file, final Model model) {
    super(plan, resource, file, model);
  }

  @Override
  ResourceSession<JsonNodeReadOnlyTrx, JsonNodeTrx> session(final Database<?> database) {
    return (JsonResourceSession) database.beginResourceSession(resource);
  }

  // -------------------------------------------------------------------------------------- new trees

  private boolean big(final Random random) {
    return plan.scale == Scenario.Scale.TEXT && random.nextInt(4) == 0
        || random.nextInt(400) == 0 && plan.scale != Scenario.Scale.ARRAY;
  }

  private Node scalar(final Random random, final String name) {
    return switch (random.nextInt(8)) {
      case 0 -> new Node(Model.NULL, name, null);
      case 1 -> new Node(Model.BOOLEAN, name, random.nextBoolean());
      case 2, 3, 4 -> new Node(Model.NUMBER, name, Values.number(random));
      default -> new Node(Model.STRING, name, Values.text(random, big(random)));
    };
  }

  private Node tree(final Random random, final String name, final int size, final int depth) {
    if (size <= 1 || depth > 12) {
      return random.nextInt(6) == 0
          ? new Node(random.nextBoolean()
              ? Model.OBJECT
              : Model.ARRAY, name, null)
          : scalar(random, name);
    }
    final Node node = new Node(random.nextBoolean()
        ? Model.OBJECT
        : Model.ARRAY, name, null);
    int left = size - 1;
    while (left > 0) {
      final int part = random.nextInt(4) == 0
          ? 1 + random.nextInt(left)
          : 1;
      final String member = node.kind == Model.OBJECT
          ? free(random, node)
          : null;
      add(node, tree(random, member, part, depth + 1));
      left -= part;
    }
    return node;
  }

  private static void add(final Node parent, final Node child) {
    child.parent = parent;
    parent.children.add(child);
  }

  private static String free(final Random random, final Node object) {
    String name = Values.name(random, false);
    while (holds(object, name)) {
      name = "m" + random.nextInt(1_000_000);
    }
    return name;
  }

  private static boolean holds(final Node object, final String name) {
    for (final Node child : object.children) {
      if (name.equals(child.name)) {
        return true;
      }
    }
    return false;
  }

  /** A record with the fields the projection and the valid-time index read. */
  private Node record(final Random random) {
    final Node record = new Node(Model.OBJECT, null, null);
    if (random.nextInt(20) != 0) {
      add(record, new Node(Model.NUMBER, "id", random.nextInt(1_000)));
    }
    if (random.nextInt(10) != 0) {
      add(record, new Node(Model.STRING, "s", Values.text(random, false)));
    }
    if (random.nextInt(10) != 0) {
      add(record, new Node(Model.BOOLEAN, "b", random.nextBoolean()));
    }
    if (random.nextInt(3) != 0) {
      add(record, new Node(Model.NUMBER, "n", Values.narrow(random.nextInt(4) == 0
          ? random.nextLong()
          : random.nextInt(100))));
    }
    if (random.nextInt(8) != 0) {
      final int from = random.nextInt(360);
      add(record, new Node(Model.STRING, "from", day(from)));
      add(record, new Node(Model.STRING, "to", day(from + 1 + random.nextInt(60))));
    }
    if (Scenario.FORMS) {
      forms(random, record);
    }
    if (random.nextInt(8) == 0) {
      add(record, tree(random, free(random, record), 1 + random.nextInt(8), 1));
    }
    return record;
  }

  /** The fields that the other kinds of columns read. */
  private static void forms(final Random random, final Node record) {
    for (final String name : new String[] {"at", "day"}) {
      if (random.nextInt(5) != 0) {
        add(record, new Node(Model.STRING, name, time(name, random)));
      }
    }
    for (final String name : new String[] {"dec", "dbl"}) {
      if (random.nextInt(5) != 0) {
        add(record, new Node(Model.NUMBER, name, random.nextInt(3) == 0
            ? Values.number(random)
            : random.nextInt(4_000) * 0.25));
      }
    }
    if (random.nextInt(5) != 0) {
      final Node tags = new Node(Model.ARRAY, "tags", null);
      for (int i = random.nextInt(5); i > 0; i--) {
        add(tags, new Node(Model.STRING, null, "t" + random.nextInt(40)));
      }
      add(record, tags);
    }
  }

  private static String day(final int day) {
    return Instant.parse("2020-01-01T00:00:00Z").plusSeconds(day * 86_400L).toString();
  }

  /** Whether a column of times reads this field, so that it has to hold one. */
  private static boolean timed(final Node node) {
    return "from".equals(node.name) || "to".equals(node.name)
        || Scenario.FORMS && ("at".equals(node.name) || "day".equals(node.name));
  }

  private static String time(final String name, final Random random) {
    final String day = day(random.nextInt(400));
    return switch (name) {
      case "day" -> day.substring(0, 10);
      case "at" -> random.nextInt(8) == 0
          ? day
          : day.substring(0, 19);
      default -> day;
    };
  }

  static String json(final Node node) {
    final StringWriter text = new StringWriter();
    try (JsonWriter writer = new JsonWriter(text)) {
      writer.setStrictness(Strictness.LENIENT);
      write(node, writer);
    } catch (final IOException e) {
      throw new UncheckedIOException(e);
    }
    return text.toString();
  }

  private static void write(final Node node, final JsonWriter writer) throws IOException {
    switch (node.kind) {
      case Model.OBJECT -> {
        writer.beginObject();
        for (final Node child : node.children) {
          writer.name(child.name);
          write(child, writer);
        }
        writer.endObject();
      }
      case Model.ARRAY -> {
        writer.beginArray();
        for (final Node child : node.children) {
          write(child, writer);
        }
        writer.endArray();
      }
      case Model.STRING -> writer.value((String) node.value);
      case Model.NUMBER -> writer.value((Number) node.value);
      case Model.BOOLEAN -> writer.value((boolean) node.value);
      default -> writer.nullValue();
    }
  }

  private static final boolean BULK = Boolean.parseBoolean(System.getProperty("loss.bulk", "true"));

  @Override
  void begin(final Random random) {
    final Node root;
    if (plan.records) {
      root = new Node(Model.ARRAY, null, null);
      for (int i = 0, n = random.nextInt(size() / 4 + 1); i < n; i++) {
        add(root, record(random));
      }
    } else {
      root = tree(random, null, 2 + random.nextInt(size()), 0);
    }
    final boolean armed = Scenario.FORMS && plan.records && plan.summary && random.nextBoolean() && arm(random);
    if ((root.kind == Model.ARRAY || !plan.nodeHistory) && bulk(random, armed)) {
      // What a store uses to load a document: pages are built by several threads, chunk by chunk.
      final String text = json(root);
      final int chunk = 1 + random.nextInt(random.nextBoolean()
          ? 300
          : 20_000);
      final int builders = 1 + random.nextInt(4);
      trace("bulk import of " + text.length() + " characters in chunks of " + chunk + " by " + builders);
      // Its pages may only be read once they are committed, so the model says before what there will be.
      announced(root, () -> ParallelBulkJsonImporter.assemble(w, new StringReader(text), chunk, builders));
      bulks++;
      return;
    }
    importAt(root, model.document, 0);
    if (armed) {
      // Until its commit an index that is built while loading takes nothing but further records at the end.
      commit(random);
    }
  }

  /** The bulk import takes neither hashes nor Dewey ids nor these two kinds of indexes. */
  private boolean bulk(final Random random, final boolean armed) {
    // An auto-commit in the middle of it ends with an exception, and so does a document that was emptied
    // after it had more than one page.
    return BULK && random.nextInt(3) > 0 && w.getMaxNodeKey() < 1_000
        && (plan.autoCommit == 0 || plan.after == AfterCommitState.KEEP_OPEN_ASYNC_FLUSH)
        && plan.hashes == HashType.NONE && !plan.dewey
        && model.indexes.stream().noneMatch(index -> index.type().equals("PROJECTION") && !armed
            || index.type().equals("VALIDTIME"));
  }

  /** Declares a projection index that is built from the import that comes next. */
  private boolean arm(final Random random) {
    pending();
    if (model.indexes.stream().anyMatch(index -> index.type().equals("PROJECTION"))) {
      return false;
    }
    final Projection projection = projection(random, next(IndexType.PROJECTION));
    trace("build while loading " + projection.content() + ' ' + projection.paths());
    w.moveToDocumentRoot();
    final JsonIndexController controller =
        ((JsonResourceSession) session).getWtxIndexController(w.getRevisionNumber());
    controller.createProjectionIndexAtLoadStart(projection.definition(), w, random.nextBoolean()
        ? -1
        : 2_000);
    pending();
    declared(projection.definition(), projection.content(), projection.paths());
    return true;
  }

  private int size() {
    return switch (plan.scale) {
      case TINY -> 40;
      case MIDDLE -> 1_500;
      case ARRAY -> 12_000;
      case TEXT -> 120;
      case HUGE -> 8_000;
    };
  }

  // ----------------------------------------------------------------------------------- the changes

  @Override
  void edit(final Random random) {
    if (Scenario.FORMS && plan.records && model.document.children.getFirst().kind == Model.ARRAY) {
      switch (random.nextInt(12)) {
        case 0 -> {
          files(random);
          return;
        }
        case 1, 2, 3 -> {
          across(random);
          return;
        }
        default -> {
          // an edit as in the other histories
        }
      }
    }
    if (plan.records && random.nextInt(3) == 0) {
      final Node root = model.document.children.getFirst();
      if (root.kind == Model.ARRAY) {
        importAt(record(random), root, random.nextBoolean()
            ? root.children.size()
            : random.nextInt(root.children.size() + 1));
        return;
      }
    }
    if (Scenario.CALLS && random.nextInt(6) == 0) {
      comeBack(random);
      return;
    }
    switch (random.nextInt(14)) {
      case 0, 1, 2 -> insert(random);
      case 3, 4 -> subtree(random);
      case 5, 6, 7 -> set(random);
      case 8 -> replace(random);
      case 9 -> rename(random);
      case 10, 11 -> remove(random);
      case 12 -> move(random);
      default -> copy(random);
    }
  }

  /** Loads some files beside what is there: all their records become records of the one array. */
  private void files(final Random random) {
    final Node root = model.document.children.getFirst();
    for (int file = 1 + random.nextInt(3); file > 0; file--) {
      final Node around = new Node(Model.ARRAY, null, null);
      for (int i = 1 + random.nextInt(size() / 4); i > 0; i--) {
        add(around, record(random));
      }
      final boolean behind = random.nextInt(4) != 0;
      final String text = json(around);
      trace("file of " + around.children.size() + " records, " + text.length() + " characters, " + (behind
          ? "behind"
          : "before") + " the " + root.children.size() + " of " + root.key);
      w.moveTo(root.key);
      load(text, behind
          ? LAST
          : FIRST, SkipRootToken.YES, around, random);
      arrived(List.copyOf(around.children), root, behind
          ? root.children.size()
          : 0, true);
    }
  }

  /** Moves or copies a record, or what a record holds into another one. */
  private void across(final Random random) {
    final Node root = model.document.children.getFirst();
    if (root.children.size() < 2) {
      return;
    }
    final boolean whole = random.nextInt(3) == 0;
    if (random.nextBoolean()) {
      Node node = root.children.get(random.nextInt(root.children.size()));
      if (whole) {
        move(random, node, root);
        return;
      }
      if (node.kind != Model.OBJECT || node.children.isEmpty()) {
        return;
      }
      node = node.children.get(random.nextInt(node.children.size()));
      final Node to = root.children.get(random.nextInt(root.children.size()));
      if (to.kind == Model.OBJECT && to != node.parent && !holds(to, node.name)) {
        move(random, node, to);
      }
      return;
    }
    pending();
    w.awaitPendingAsyncCommit();
    final int from = model.head() == 0
        ? 0
        : 1 + random.nextInt(model.head());
    final Rec[] records = model.revisions.get(from).records();
    if (records.length == 0 || records[0].kind() != Model.ARRAY) {
      return;
    }
    final Set<Long> rows = new HashSet<>();
    final List<Rec> sources = new ArrayList<>();
    for (final Rec rec : records) {
      if (rec.parent() == records[0].key()) {
        rows.add(rec.key());
        if (whole) {
          sources.add(rec);
        }
      } else if (!whole && rec.name() != null && rows.contains(rec.parent())) {
        sources.add(rec);
      }
    }
    if (sources.isEmpty()) {
      return;
    }
    final Rec chosen = sources.get(random.nextInt(sources.size()));
    final Node to = whole
        ? root
        : root.children.get(random.nextInt(root.children.size()));
    if (chosen.descendants() <= 300 && (whole || to.kind == Model.OBJECT && !holds(to, chosen.name()))) {
      copy(random, from, records, chosen, to);
    }
  }

  private Node container(final Random random) {
    if (random.nextInt(4) == 0) {
      return model.document.children.getFirst().container()
          ? model.document.children.getFirst()
          : null;
    }
    return pick(random, Node::container);
  }

  private static int position(final Random random, final Node parent) {
    final int children = parent.children.size();
    return random.nextInt(3) == 0
        ? children
        : random.nextInt(children + 1);
  }

  private static ObjectRecordValue<?> value(final Node node) {
    return switch (node.kind) {
      case Model.STRING -> new StringValue((String) node.value);
      case Model.NUMBER -> new NumberValue((Number) node.value);
      case Model.BOOLEAN -> new BooleanValue((Boolean) node.value);
      case Model.NULL -> new NullValue();
      case Model.OBJECT -> new ObjectValue();
      default -> new ArrayValue();
    };
  }

  private void insert(final Random random) {
    final Node parent = container(random);
    if (parent == null) {
      return;
    }
    final int at = position(random, parent);
    final Node node = random.nextInt(6) == 0
        ? new Node(random.nextBoolean()
            ? Model.OBJECT
            : Model.ARRAY, parent.kind == Model.OBJECT
                ? free(random, parent)
                : null, null)
        : scalar(random, parent.kind == Model.OBJECT
            ? free(random, parent)
            : null);
    if (barred(node, parent)) {
      return;
    }
    final int how = how(random, parent, at);
    trace("insert kind " + node.kind + ' ' + Model.brief(node.name) + '=' + Model.brief(node.value) + " at " + at
        + " of " + parent.key + " as " + how);
    if (Scenario.CALLS && node.name != null && !node.container() && (how == FIRST || how == RIGHT)) {
      trace("in one call");
      if (how == FIRST) {
        w.insertObjectRecordWithPrimitiveAsFirstChild(node.name, value(node));
      } else {
        w.insertObjectRecordWithPrimitiveAsRightSibling(node.name, value(node));
      }
    } else if (node.name != null) {
      switch (how) {
        case FIRST -> w.insertObjectRecordAsFirstChild(node.name, value(node));
        case LAST -> w.insertObjectRecordAsLastChild(node.name, value(node));
        case RIGHT -> w.insertObjectRecordAsRightSibling(node.name, value(node));
        default -> w.insertObjectRecordAsLeftSibling(node.name, value(node));
      }
    } else {
      plain(node, how);
    }
    arrived(node, parent, at, false);
  }

  private static final int FIRST = 0;
  private static final int LAST = 1;
  private static final int RIGHT = 2;
  private static final int LEFT = 3;

  /** Chooses one of the ways to name a place and puts the cursor on its anchor. */
  private int how(final Random random, final Node parent, final int at) {
    final int children = parent.children.size();
    if (at == 0 && (children == 0 || random.nextBoolean())) {
      w.moveTo(parent.key);
      return children == 0 && parent != model.document && random.nextBoolean()
          ? LAST
          : FIRST;
    }
    if (at == children && random.nextBoolean()) {
      w.moveTo(parent.key);
      return LAST;
    }
    if (at > 0 && (at == children || random.nextBoolean())) {
      w.moveTo(parent.children.get(at - 1).key);
      return RIGHT;
    }
    w.moveTo(parent.children.get(at).key);
    return LEFT;
  }

  private void plain(final Node node, final int how) {
    switch (node.kind) {
      case Model.STRING -> {
        final String value = (String) node.value;
        switch (how) {
          case FIRST -> w.insertStringValueAsFirstChild(value);
          case LAST -> w.insertStringValueAsLastChild(value);
          case RIGHT -> w.insertStringValueAsRightSibling(value);
          default -> w.insertStringValueAsLeftSibling(value);
        }
      }
      case Model.NUMBER -> {
        final Number value = (Number) node.value;
        switch (how) {
          case FIRST -> w.insertNumberValueAsFirstChild(value);
          case LAST -> w.insertNumberValueAsLastChild(value);
          case RIGHT -> w.insertNumberValueAsRightSibling(value);
          default -> w.insertNumberValueAsLeftSibling(value);
        }
      }
      case Model.BOOLEAN -> {
        final boolean value = (Boolean) node.value;
        switch (how) {
          case FIRST -> w.insertBooleanValueAsFirstChild(value);
          case LAST -> w.insertBooleanValueAsLastChild(value);
          case RIGHT -> w.insertBooleanValueAsRightSibling(value);
          default -> w.insertBooleanValueAsLeftSibling(value);
        }
      }
      case Model.NULL -> {
        switch (how) {
          case FIRST -> w.insertNullValueAsFirstChild();
          case LAST -> w.insertNullValueAsLastChild();
          case RIGHT -> w.insertNullValueAsRightSibling();
          default -> w.insertNullValueAsLeftSibling();
        }
      }
      case Model.OBJECT -> {
        switch (how) {
          case FIRST -> w.insertObjectAsFirstChild();
          case LAST -> w.insertObjectAsLastChild();
          case RIGHT -> w.insertObjectAsRightSibling();
          default -> w.insertObjectAsLeftSibling();
        }
      }
      default -> {
        switch (how) {
          case FIRST -> w.insertArrayAsFirstChild();
          case LAST -> w.insertArrayAsLastChild();
          case RIGHT -> w.insertArrayAsRightSibling();
          default -> w.insertArrayAsLeftSibling();
        }
      }
    }
  }

  /** An array among the records of a projection, which the index does not notice. */
  private boolean barred(final Node node, final Node parent) {
    return Scenario.AVOID && node.kind == Model.ARRAY && parent.parent == model.document
        && parent.kind == Model.ARRAY && model.indexes.stream().anyMatch(index -> index.type().equals("PROJECTION"));
  }

  private void subtree(final Random random) {
    final Node parent = container(random);
    if (parent == null) {
      return;
    }
    final int most = switch (plan.scale) {
      case TINY, TEXT -> 12;
      case MIDDLE, HUGE -> 60;
      case ARRAY -> 2_500;
    };
    final Node node = tree(random, parent.kind == Model.OBJECT
        ? free(random, parent)
        : null, 2 + random.nextInt(most), 1);
    if (barred(node, parent)) {
      return;
    }
    importAt(node, parent, position(random, parent));
  }

  private void importAt(final Node node, final Node parent, final int wanted) {
    final int at = node.name == null || wanted == 0
        ? wanted
        : parent.children.size();
    final Random random = new Random(at * 31L + node.children.size());
    final int how;
    if (node.name == null) {
      how = how(random, parent, at);
    } else {
      // Members without their object can only go to the ends of an object.
      how = at == 0
          ? FIRST
          : LAST;
      w.moveTo(parent.key);
    }
    final SkipRootToken skip = node.name == null
        ? SkipRootToken.NO
        : SkipRootToken.YES;
    final String text = node.name == null
        ? json(node)
        : member(node);
    trace("import " + (text.length() < Integer.getInteger("loss.long", 3_000)
        ? text
        : Model.brief(text)) + " at " + at + " of " + parent.key + " as " + how);
    load(text, how, skip, node, random);
    arrived(node, parent, at, true);
  }

  /** Inserts a text, with {@link Scenario#WAYS} through any of the loaders: each has to make the same nodes. */
  private void load(final String text, final int how, final SkipRootToken skip, final Node node, final Random random) {
    final int way = Scenario.WAYS
        ? random.nextInt(4)
        : 0;
    final boolean container = text.charAt(0) == '{' || text.charAt(0) == '[';
    if (way == 1 && container) {
      trace("as an item");
      final Item item = text.charAt(0) == '{' && node.name != null
          ? new CompactObject(new QNm[] {new QNm(node.name)}, new Sequence[] {item(node)})
          : item(node);
      switch (how) {
        case FIRST -> w.insertSubtreeAsFirstChild(item, Commit.NO, CheckParentNode.YES, skip);
        case LAST -> w.insertSubtreeAsLastChild(item, Commit.NO, CheckParentNode.YES, skip);
        case RIGHT -> w.insertSubtreeAsRightSibling(item, Commit.NO, CheckParentNode.YES, skip);
        default -> w.insertSubtreeAsLeftSibling(item, Commit.NO, CheckParentNode.YES, skip);
      }
    } else if (way == 2 && skip == SkipRootToken.NO && node.kind == Model.ARRAY && (how == FIRST || how == LAST)
        && node.children.stream().allMatch(child -> child.kind == Model.OBJECT || child.kind == Model.ARRAY)) {
      trace("as lines");
      final StringBuilder lines = new StringBuilder();
      node.children.forEach(child -> lines.append(json(child)).append('\n'));
      try (JsonParser parser = JacksonJsonShredder.createStringParser(lines.toString())) {
        final LdjsonResult result = how == FIRST
            ? w.insertLdjsonAsFirstChild(parser, Commit.NO)
            : w.insertLdjsonAsLastChild(parser, Commit.NO);
        Checker.same((long) node.children.size(), result.documentCount(), "lines that were loaded");
      } catch (final IOException e) {
        throw new UncheckedIOException(e);
      }
    } else if (way > 0) {
      trace("with the other parser");
      try (JsonParser parser = JacksonJsonShredder.createStringParser(text)) {
        switch (how) {
          case FIRST -> w.insertSubtreeAsFirstChild(parser, Commit.NO, CheckParentNode.YES, skip);
          case LAST -> w.insertSubtreeAsLastChild(parser, Commit.NO, CheckParentNode.YES, skip);
          case RIGHT -> w.insertSubtreeAsRightSibling(parser, Commit.NO, CheckParentNode.YES, skip);
          default -> w.insertSubtreeAsLeftSibling(parser, Commit.NO, CheckParentNode.YES, skip);
        }
      } catch (final IOException e) {
        throw new UncheckedIOException(e);
      }
    } else {
      switch (how) {
        case FIRST ->
          w.insertSubtreeAsFirstChild(JsonShredder.createStringReader(text), Commit.NO, CheckParentNode.YES, skip);
        case LAST ->
          w.insertSubtreeAsLastChild(JsonShredder.createStringReader(text), Commit.NO, CheckParentNode.YES, skip);
        case RIGHT ->
          w.insertSubtreeAsRightSibling(JsonShredder.createStringReader(text), Commit.NO, CheckParentNode.YES, skip);
        default ->
          w.insertSubtreeAsLeftSibling(JsonShredder.createStringReader(text), Commit.NO, CheckParentNode.YES, skip);
      }
    }
  }

  /** The value of a node as an item of a query, without its name. */
  private static Item item(final Node node) {
    return switch (node.kind) {
      case Model.OBJECT -> new CompactObject(node.children.stream().map(child -> new QNm(child.name)).toArray(QNm[]::new),
          node.children.stream().map(JsonStory::item).toArray(Sequence[]::new));
      case Model.ARRAY -> {
        final List<Sequence> values = new ArrayList<>();
        node.children.forEach(child -> values.add(item(child)));
        yield new DArray(values);
      }
      case Model.STRING -> new Str((String) node.value);
      case Model.NUMBER -> switch ((Number) node.value) {
        case final BigDecimal number -> new Dec(number);
        case final Double number -> new Dbl(number);
        case final Number number -> Int32.parse(number.toString());
      };
      case Model.BOOLEAN -> new Bool((boolean) node.value);
      default -> new Null();
    };
  }

  private static String member(final Node node) {
    final Node around = new Node(Model.OBJECT, null, null);
    around.children.add(node);
    return json(around);
  }

  private void set(final Random random) {
    final Node node = pick(random, at -> at.kind == Model.STRING || at.kind == Model.NUMBER || at.kind == Model.BOOLEAN);
    if (node == null) {
      return;
    }
    final boolean record = plan.records && timed(node);
    final Object value = switch (node.kind) {
      case Model.STRING -> record
          ? time(node.name, random)
          : Values.text(random, big(random));
      case Model.NUMBER -> Values.number(random);
      default -> random.nextBoolean();
    };
    change(node, value, random.nextBoolean());
  }

  private void change(final Node node, final Object value, final boolean byRecord) {
    if (Model.sameValue(node.value, value)) {
      // Whether a write of an equal value is a write is left open, so the history has none.
      return;
    }
    trace("set " + node.key + " from " + Model.brief(node.value) + " to " + Model.brief(value));
    w.moveTo(node.key);
    if (node.name != null && byRecord) {
      w.replaceObjectRecordValue(switch (value) {
        case String text -> new StringValue(text);
        case Number number -> new NumberValue(number);
        default -> new BooleanValue((Boolean) value);
      });
    } else {
      switch (value) {
        case String text -> w.setStringValue(text);
        case Number number -> w.setNumberValue(number);
        default -> w.setBooleanValue((Boolean) value);
      }
    }
    final int revision = pending();
    node.value = value;
    node.wrote(revision);
  }

  private void replace(final Random random) {
    final Node node = pick(random, at -> at.name != null && !timed(at));
    if (node == null) {
      return;
    }
    final Node fresh = random.nextInt(5) == 0
        ? new Node(random.nextBoolean()
            ? Model.OBJECT
            : Model.ARRAY, node.name, null)
        : scalar(random, node.name);
    if (fresh.kind == node.kind && !node.container()) {
      if (node.kind != Model.NULL) {
        change(node, fresh.value, true);
      }
      return;
    }
    trace("replace " + node.key + " by kind " + fresh.kind + ' ' + Model.brief(fresh.value));
    w.moveTo(node.key);
    w.replaceObjectRecordValue(value(fresh));
    final int revision = pending();
    final Node parent = node.parent;
    final int at = detach(node, revision);
    arrived(fresh, parent, at, false);
  }

  private void rename(final Random random) {
    final Node node = pick(random, at -> at.name != null);
    if (node == null) {
      return;
    }
    final String name = free(random, node.parent);
    trace("rename " + node.key + " from " + Model.brief(node.name) + " to " + Model.brief(name));
    w.moveTo(node.key);
    w.setObjectKeyName(name);
    final int revision = pending();
    node.name = name;
    node.wrote(revision);
  }

  @Override
  boolean hasOneRoot() {
    return true;
  }

  @Override
  void empty() {
    final Node root = model.document.children.getFirst();
    trace("remove all " + root.key);
    w.moveTo(root.key);
    w.remove();
    detach(root, pending());
  }

  private void remove(final Random random) {
    Node node = pick(random, at -> at.parent != model.document || random.nextInt(50) == 0);
    for (int i = 0; i < 3 && node != null && node.children.size() > 40 && random.nextInt(8) != 0; i++) {
      node = pick(random, at -> at.parent != model.document);
    }
    if (node == null || barred(node, node.parent)) {
      return;
    }
    trace("remove " + node.key + " kind " + node.kind + " with " + node.children.size() + " children");
    w.moveTo(node.key);
    w.remove();
    detach(node, pending());
  }

  private void move(final Random random) {
    final Node node = pick(random, at -> at.parent != model.document);
    if (node == null) {
      return;
    }
    final Node parent = pick(random, at -> at.container() && !at.within(node) && (at.kind == Model.OBJECT) == (node.name
        != null) && (at == node.parent || node.name == null || !holds(at, node.name)));
    if (parent == null || barred(node, parent) || barred(node, node.parent)) {
      return;
    }
    move(random, node, parent);
  }

  private void move(final Random random, final Node node, final Node parent) {
    final int at = random.nextInt(parent.children.size() + 1);
    final int old = node.index();
    if (parent == node.parent && (at == old || at == old + 1)) {
      return;
    }
    final int way = how(random, parent, at);
    if (way == LAST && !parent.children.isEmpty()) {
      w.moveTo(parent.children.getLast().key);
      w.moveSubtreeToRightSibling(node.key);
    } else if (way == RIGHT) {
      w.moveSubtreeToRightSibling(node.key);
    } else if (way == LEFT) {
      w.moveSubtreeToLeftSibling(node.key);
    } else {
      w.moveSubtreeToFirstChild(node.key);
    }
    trace("move " + node.key + " from " + old + " of " + node.parent.key + " to " + at + " of " + parent.key + " as "
        + way);
    final int revision = pending();
    final boolean before = parent == node.parent && old < at;
    detach(node, revision);
    attach(node, parent, before
        ? at - 1
        : at, revision, false);
  }

  /** Copies a subtree of a committed revision. */
  /** A node of an older revision comes back with the key it had then, if no node has that key now. */
  private void comeBack(final Random random) {
    pending();
    w.awaitPendingAsyncCommit();
    final int from = model.head() == 0
        ? 0
        : 1 + random.nextInt(model.head());
    final Rec[] records = model.revisions.get(from).records();
    final Set<Long> taken = new HashSet<>();
    final List<Node> living = new ArrayList<>();
    model.document.collect(living, true);
    living.forEach(node -> taken.add(node.key));
    final List<Rec> gone = Arrays.stream(records).filter(rec -> !taken.contains(rec.key())).toList();
    if (gone.isEmpty()) {
      return;
    }
    final Rec chosen = gone.get(random.nextInt(gone.size()));
    final Node parent = pick(random, at -> at.container() && (at.kind == Model.OBJECT) == (chosen.name() != null)
        && (chosen.name() == null || !holds(at, chosen.name())));
    final Node node = new Node(chosen.kind(), chosen.name(), chosen.value());
    if (parent == null || barred(node, parent)) {
      return;
    }
    final int at = random.nextInt(parent.children.size() + 1);
    trace("node " + chosen.key() + " of revision " + from + " comes back at " + at + " of " + parent.key);
    try (JsonNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx(from)) {
      reader.moveTo(chosen.key());
      if (at == 0) {
        w.moveTo(parent.key);
        w.copyNodeWithKey(reader, InsertPosition.AS_FIRST_CHILD);
      } else if (at < parent.children.size() && random.nextBoolean()) {
        w.moveTo(parent.children.get(at).key);
        w.copyNodeWithKey(reader, InsertPosition.AS_LEFT_SIBLING);
      } else {
        w.moveTo(parent.children.get(at - 1).key);
        w.copyNodeWithKey(reader, InsertPosition.AS_RIGHT_SIBLING);
      }
    }
    arrived(node, parent, at, false);
    Checker.same(chosen.key(), node.key, "key of the node that came back");
  }

  private void copy(final Random random) {
    pending();
    w.awaitPendingAsyncCommit();
    final int from = model.head() == 0
        ? 0
        : 1 + random.nextInt(model.head());
    final Rec[] records = model.revisions.get(from).records();
    if (records.length == 0) {
      return;
    }
    Rec source = records[random.nextInt(records.length)];
    for (int i = 0; i < 5 && source.descendants() > 300; i++) {
      source = records[random.nextInt(records.length)];
    }
    if (source.parent() == 0 && source.descendants() > 300) {
      return;
    }
    final Rec chosen = source;
    final Node parent = pick(random, at -> at.container() && (at.kind == Model.OBJECT) == (chosen.name() != null)
        && (chosen.name() == null || !holds(at, chosen.name())));
    if (parent != null) {
      copy(random, from, records, chosen, parent);
    }
  }

  private void copy(final Random random, final int from, final Rec[] records, final Rec chosen, final Node parent) {
    final Node node = subtree(records, chosen);
    if (barred(node, parent)) {
      return;
    }
    int at = random.nextInt(parent.children.size() + 1);
    final int children = parent.children.size();
    trace("copy " + chosen.key() + " of revision " + from + " to " + at + " of " + parent.key);
    try (JsonNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx(from)) {
      reader.moveTo(chosen.key());
      if (at == 0) {
        w.moveTo(parent.key);
        w.copySubtreeAsFirstChild(reader);
      } else if (at < children && random.nextBoolean()) {
        w.moveTo(parent.children.get(at).key);
        w.copySubtreeAsLeftSibling(reader);
      } else {
        w.moveTo(parent.children.get(at - 1).key);
        w.copySubtreeAsRightSibling(reader);
      }
    }
    arrived(node, parent, at, false);
  }

  private static Node subtree(final Rec[] records, final Rec root) {
    final Map<Long, Node> nodes = new HashMap<>();
    Node top = null;
    final List<Node> order = new ArrayList<>();
    for (final Rec rec : records) {
      if (rec == root || nodes.containsKey(rec.parent())) {
        final Node node = new Node(rec.kind(), rec.name(), rec.value());
        nodes.put(rec.key(), node);
        order.add(node);
        if (rec == root) {
          top = node;
        } else {
          add(nodes.get(rec.parent()), node);
        }
      }
    }
    return top;
  }
}
