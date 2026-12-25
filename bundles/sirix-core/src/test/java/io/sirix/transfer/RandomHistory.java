package io.sirix.transfer;

import io.brackit.query.atomic.QNm;
import io.brackit.query.jdm.Type;
import io.brackit.query.util.path.Path;
import io.brackit.query.util.path.PathParser;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.DatabaseType;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.User;
import io.sirix.access.trx.node.HashType;
import io.sirix.access.trx.node.json.JsonIndexController;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.axis.DescendantAxis;
import io.sirix.index.IndexDef;
import io.sirix.index.IndexDefs;
import io.sirix.index.IndexType;
import io.sirix.node.NodeKind;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.settings.VersioningType;
import io.sirix.transfer.PlainDocument.Item;
import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.Combinators;
import net.jqwik.api.Tuple;
import org.jspecify.annotations.Nullable;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.function.Predicate;

/**
 * A random history of a JSON resource: commits of edits, reverts, index changes and empty commits,
 * applied to a store and to a {@link PlainDocument} side by side.
 */
record RandomHistory(Settings settings, List<Commit> commits) {

  static final String RESOURCE = "resource";

  private static final List<User> AUTHORS =
      List.of(new User("ada", UUID.fromString("00000000-0000-0000-0000-0000000000ad")),
          new User("böb \"b\"", UUID.fromString("00000000-0000-0000-0000-0000000000bb")));

  /**
   * Two names with the same hash, one that needs an escape and one outside ASCII. The empty name is
   * tested on its own: a resource with a NAME index refuses it.
   */
  private static final List<String> NAMES = List.of("Aa", "BB", "a", "q\"\\", "日");

  private static final List<Item> VALUES = List.of(Item.scalar(null, "1"), Item.scalar(null, "\"text\""),
      Item.scalar(null, "true"), Item.scalar(null, "null"),
      Item.container(null, false, Item.scalar(null, "2"), Item.scalar(null, "\"zwölf\""), Item.container(null, false)),
      Item.container(null, true, Item.scalar("Aa", "3.25"), Item.scalar("BB", "\"\""),
          Item.container("a", false, Item.scalar(null, "false"), Item.scalar(null, "4"))),
      Item.container(null, true), Item.scalar(null, "12345678901234567890123"));

  private static final List<String> MESSAGES = List.of("", "first", "line\nbreak \"quoted\" \\ ü \uD83D\uDE00");

  enum Kind {
    INSERT, UPDATE, REMOVE, RENAME, MOVE, REVERT, CREATE_INDEX, DROP_INDEX
  }

  record Edit(Kind kind, int target, int other, int position) {
  }

  record Commit(List<Edit> edits, int message, int author) {
  }

  record Settings(VersioningType versioning, HashType hash, boolean deweyIDs, boolean pathSummary, boolean statistics,
      boolean history, boolean counts, boolean compression) {
  }

  static Arbitrary<RandomHistory> histories() {
    final var settings = Combinators.combine(Arbitraries.of(VersioningType.values()), Arbitraries.of(HashType.values()),
        bool(), Arbitraries.frequency(Tuple.of(4, true), Tuple.of(1, false)), bool(), bool(), bool(), bool())
                                    .as(Settings::new);
    final var edits = Combinators
                                 .combine(Arbitraries.of(Kind.values()), Arbitraries.integers().between(0, 40),
                                     Arbitraries.integers().between(0, 40), Arbitraries.integers().between(0, 3))
                                 .as(Edit::new);
    final var commits = Combinators.combine(edits.list().ofMinSize(0).ofMaxSize(4),
        Arbitraries.integers().between(-1, MESSAGES.size() - 1), Arbitraries.integers().between(0, 9)).as(Commit::new);
    return Combinators.combine(settings, commits.list().ofMinSize(1).ofMaxSize(14)).as(RandomHistory::new);
  }

  private static Arbitrary<Boolean> bool() {
    return Arbitraries.of(true, false);
  }

  /**
   * Write the history to a new database.
   *
   * @return the document of every revision, from 0
   */
  List<String> write(final java.nio.file.Path database) {
    Databases.createJsonDatabase(new DatabaseConfiguration(database));
    try (var opened = Databases.openJsonDatabase(database, AUTHORS.getFirst())) {
      opened.createResource(ResourceConfiguration.newBuilder(RESOURCE)
                                                 .versioningApproach(settings.versioning())
                                                 .hashType(settings.hash())
                                                 .useDeweyIDs(settings.deweyIDs())
                                                 .buildPathSummary(settings.pathSummary())
                                                 .buildPathStatistics(settings.pathSummary() && settings.statistics())
                                                 .storeNodeHistory(settings.history())
                                                 .storeChildCount(settings.counts() || settings.hash() != HashType.NONE)
                                                 .useTextCompression(settings.compression())
                                                 .build());
    }
    final List<PlainDocument> revisions = new ArrayList<>();
    revisions.add(new PlainDocument());
    int next = 0;
    while (next < commits.size()) {
      final int author = author(next);
      try (var opened = Databases.openJsonDatabase(database, AUTHORS.get(author));
          var session = opened.beginResourceSession(RESOURCE);
          var writer = session.beginNodeTrx()) {
        do {
          final Commit commit = commits.get(next);
          PlainDocument document = revisions.getLast().copy();
          for (final Edit edit : commit.edits()) {
            document = apply(edit, writer, session, document, revisions);
          }
          if (commit.message() < 0) {
            writer.commit();
          } else {
            writer.commit(MESSAGES.get(commit.message()));
          }
          revisions.add(document);
          next++;
        } while (next < commits.size() && author(next) == author);
      }
    }
    return revisions.stream().map(PlainDocument::toString).toList();
  }

  private int author(final int commit) {
    return commits.get(commit).author() < 9
        ? 0
        : 1;
  }

  private PlainDocument apply(final Edit edit, final JsonNodeTrx writer, final JsonResourceSession session,
      final PlainDocument document, final List<PlainDocument> revisions) {
    switch (edit.kind()) {
      case INSERT -> insert(edit, writer, document);
      case UPDATE -> update(edit, writer, document);
      case REMOVE -> {
        final Item item = select(edit.target(), writer, document, _ -> true);
        if (item != null) {
          writer.remove();
          document.siblings(item).remove(item);
        }
      }
      case RENAME -> {
        final Item item = select(edit.target(), writer, document, candidate -> candidate.name != null);
        final String name = NAMES.get(edit.other() % NAMES.size());
        if (item != null && !document.parent(item).hasField(name)) {
          writer.setObjectKeyName(name);
          item.name = name;
        }
      }
      case MOVE -> move(edit, writer, document);
      case REVERT -> {
        if (revisions.size() > 1) {
          final int revision = 1 + edit.target() % (revisions.size() - 1);
          writer.revertTo(revision);
          return revisions.get(revision).copy();
        }
      }
      case CREATE_INDEX -> createIndex(edit, writer, session);
      case DROP_INDEX -> {
        final var controller = controller(writer, session);
        final List<IndexDef> definitions = controller.getIndexes().getIndexDefsInOrder();
        if (!definitions.isEmpty()) {
          controller.dropIndexes(Set.of(definitions.get(edit.target() % definitions.size())), writer);
        }
      }
    }
    return document;
  }

  private static JsonIndexController controller(final JsonNodeTrx writer, final JsonResourceSession session) {
    return session.getWtxIndexController(writer.getRevisionNumber());
  }

  private void createIndex(final Edit edit, final JsonNodeTrx writer, final JsonResourceSession session) {
    if (!settings.pathSummary()) {
      return;
    }
    final var controller = controller(writer, session);
    for (int id = 0; id < 40; id++) {
      final IndexDef definition = definition(edit.other() % 6, id);
      if (controller.getIndexes().getIndexDef(id, definition.getType()) != null || isUsed(definition, writer)) {
        continue;
      }
      controller.createIndexes(Set.of(definition), writer);
      return;
    }
  }

  private static boolean isUsed(final IndexDef definition, final JsonNodeTrx writer) {
    final var storage = writer.getStorageEngineWriter();
    final var root = storage.getActualRevisionRootPage();
    return definition.getType() == IndexType.PATH && storage.getPathPage(root).isIndexInitialized(definition.getID())
        || definition.getType() == IndexType.CAS && storage.getCASPage(root).isIndexInitialized(definition.getID())
        || definition.getType() == IndexType.NAME
            && storage.getNamePage(root).isSecondaryNameIndexInitialized(DatabaseType.JSON, definition.getID());
  }

  private static IndexDef definition(final int choice, final int id) {
    return switch (choice) {
      case 0 -> IndexDefs.createPathIdxDef(Set.of(), id, IndexDef.DbType.JSON);
      case 1 -> IndexDefs.createCASIdxDef(false, Type.STR, Set.of(), id, IndexDef.DbType.JSON);
      case 2 -> IndexDefs.createCASIdxDef(false, Type.DEC, Set.of(), id, IndexDef.DbType.JSON);
      case 3 -> IndexDefs.createCASIdxDef(false, Type.STR, Set.of(path("//a/[]")), id, IndexDef.DbType.JSON);
      case 4 -> IndexDefs.createPathIdxDef(Set.of(path("//Aa")), id, IndexDef.DbType.JSON);
      default -> IndexDefs.createNameIdxDef(id + 4, IndexDef.DbType.JSON);
    };
  }

  private static Path<QNm> path(final String text) {
    return Path.parse(text, PathParser.Type.JSON);
  }

  private static void insert(final Edit edit, final JsonNodeTrx writer, final PlainDocument document) {
    final Item value = VALUES.get(edit.other() % VALUES.size()).copy();
    if (document.top.isEmpty()) {
      final Item first = value.isContainer()
          ? value
          : Item.container(null, false, value);
      writer.moveToDocumentRoot();
      writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(text(first)), JsonNodeTrx.Commit.NO);
      document.top.add(first);
      return;
    }
    final Item parent = select(edit.target(), writer, document, Item::isContainer);
    if (parent == null) {
      return;
    }
    if (parent.object) {
      insertField(edit, writer, parent, value);
      return;
    }
    final int size = parent.children.size();
    if (edit.position() < 2 || size == 0) {
      if (edit.position() == 0) {
        insertValue(writer, value, Place.FIRST);
        parent.children.addFirst(value);
      } else {
        insertValue(writer, value, Place.LAST);
        parent.children.addLast(value);
      }
      return;
    }
    final int neighbour = edit.other() % size;
    writer.moveToFirstChild();
    for (int i = 0; i < neighbour; i++) {
      writer.moveToRightSibling();
    }
    if (edit.position() == 2) {
      insertValue(writer, value, Place.LEFT);
      parent.children.add(neighbour, value);
    } else {
      insertValue(writer, value, Place.RIGHT);
      parent.children.add(neighbour + 1, value);
    }
  }

  private enum Place {
    FIRST, LAST, LEFT, RIGHT
  }

  private static void insertValue(final JsonNodeTrx writer, final Item value, final Place place) {
    final String literal = value.literal;
    if (literal == null) {
      final var reader = JsonShredder.createStringReader(text(value));
      switch (place) {
        case FIRST -> writer.insertSubtreeAsFirstChild(reader, JsonNodeTrx.Commit.NO);
        case LAST -> writer.insertSubtreeAsLastChild(reader, JsonNodeTrx.Commit.NO);
        case LEFT -> writer.insertSubtreeAsLeftSibling(reader, JsonNodeTrx.Commit.NO);
        case RIGHT -> writer.insertSubtreeAsRightSibling(reader, JsonNodeTrx.Commit.NO);
      }
    } else if (literal.startsWith("\"")) {
      final String text = literal.substring(1, literal.length() - 1);
      switch (place) {
        case FIRST -> writer.insertStringValueAsFirstChild(text);
        case LAST -> writer.insertStringValueAsLastChild(text);
        case LEFT -> writer.insertStringValueAsLeftSibling(text);
        case RIGHT -> writer.insertStringValueAsRightSibling(text);
      }
    } else if (literal.equals("null")) {
      switch (place) {
        case FIRST -> writer.insertNullValueAsFirstChild();
        case LAST -> writer.insertNullValueAsLastChild();
        case LEFT -> writer.insertNullValueAsLeftSibling();
        case RIGHT -> writer.insertNullValueAsRightSibling();
      }
    } else if (literal.equals("true")) {
      switch (place) {
        case FIRST -> writer.insertBooleanValueAsFirstChild(true);
        case LAST -> writer.insertBooleanValueAsLastChild(true);
        case LEFT -> writer.insertBooleanValueAsLeftSibling(true);
        case RIGHT -> writer.insertBooleanValueAsRightSibling(true);
      }
    } else {
      final Number number = new BigDecimal(literal);
      switch (place) {
        case FIRST -> writer.insertNumberValueAsFirstChild(number);
        case LAST -> writer.insertNumberValueAsLastChild(number);
        case LEFT -> writer.insertNumberValueAsLeftSibling(number);
        case RIGHT -> writer.insertNumberValueAsRightSibling(number);
      }
    }
  }

  private static void insertField(final Edit edit, final JsonNodeTrx writer, final Item parent, final Item value) {
    value.name = NAMES.get((edit.target() + edit.other()) % NAMES.size());
    if (parent.hasField(value.name)) {
      return;
    }
    final var object = Item.container(null, true, value);
    if (edit.position() % 2 == 0) {
      writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(text(object)), JsonNodeTrx.Commit.NO,
          JsonNodeTrx.CheckParentNode.YES, JsonNodeTrx.SkipRootToken.YES);
      parent.children.addFirst(value);
    } else {
      writer.insertSubtreeAsLastChild(JsonShredder.createStringReader(text(object)), JsonNodeTrx.Commit.NO,
          JsonNodeTrx.CheckParentNode.YES, JsonNodeTrx.SkipRootToken.YES);
      parent.children.addLast(value);
    }
  }

  private static String text(final Item item) {
    final var out = new StringBuilder();
    item.write(out);
    return out.toString();
  }

  private static void update(final Edit edit, final JsonNodeTrx writer, final PlainDocument document) {
    final Item item = select(edit.target(), writer, document, candidate -> !candidate.isContainer());
    if (item == null) {
      return;
    }
    switch (writer.getKind()) {
      case STRING_VALUE, OBJECT_NAMED_STRING -> {
        final String text = "s\"" + edit.other() + "\\\u00e9";
        writer.setStringValue(text);
        item.literal = PlainDocument.quoted(text);
      }
      case NUMBER_VALUE, OBJECT_NAMED_NUMBER -> {
        final Number number = number(edit.other());
        writer.setNumberValue(number);
        item.literal = number.toString();
      }
      case BOOLEAN_VALUE, OBJECT_NAMED_BOOLEAN -> {
        writer.setBooleanValue(edit.other() % 2 == 0);
        item.literal = Boolean.toString(edit.other() % 2 == 0);
      }
      default -> {
        // A null has no other value.
      }
    }
  }

  private static Number number(final int choice) {
    return switch (choice % 7) {
      case 0 -> choice;
      case 1 -> Long.MIN_VALUE + choice;
      case 2 -> 0.1 + choice;
      case 3 -> 0.1f + choice;
      case 4 -> new BigInteger("987654321098765432109876543210").add(BigInteger.valueOf(choice));
      case 5 -> new BigDecimal("1.50");
      default -> -7;
    };
  }

  private static void move(final Edit edit, final JsonNodeTrx writer, final PlainDocument document) {
    final Item item = select(edit.target(), writer, document, candidate -> !document.isTop(candidate));
    if (item == null) {
      return;
    }
    final long key = writer.getNodeKey();
    final var inside = new ArrayList<Item>();
    inside.add(item);
    for (int i = 0; i < inside.size(); i++) {
      inside.addAll(inside.get(i).children);
    }
    final Item parent = select(edit.other(), writer, document,
        candidate -> candidate.isContainer() && candidate.object == (item.name != null) && !inside.contains(candidate));
    if (parent == null || (parent.object && !parent.children.contains(item) && parent.hasField(item.name))) {
      return;
    }
    if (edit.position() < 2 || parent.children.isEmpty() || parent.children.getFirst() == item) {
      if (!parent.children.isEmpty() && parent.children.getFirst() == item) {
        return;
      }
      writer.moveSubtreeToFirstChild(key);
      document.siblings(item).remove(item);
      parent.children.addFirst(item);
    } else {
      writer.moveToFirstChild();
      writer.moveSubtreeToRightSibling(key);
      final Item first = parent.children.getFirst();
      document.siblings(item).remove(item);
      parent.children.add(parent.children.indexOf(first) + 1, item);
    }
  }

  /** Choose an item, and move the cursor to its node: both sides count in document order. */
  private static @Nullable Item select(final int choice, final JsonNodeTrx writer, final PlainDocument document,
      final Predicate<Item> filter) {
    final List<Item> all = document.items(_ -> true);
    final List<Item> candidates = document.items(filter);
    if (candidates.isEmpty()) {
      return null;
    }
    final Item item = candidates.get(choice % candidates.size());
    int position = 0;
    while (all.get(position) != item) {
      position++;
    }
    writer.moveToDocumentRoot();
    final var axis = new DescendantAxis(writer);
    for (int i = 0; i <= position; i++) {
      axis.nextLong();
    }
    if (item.name != null && !writer.getKind().playsObjectKeyRole()
        || item.isContainer() != isContainer(writer.getKind())) {
      throw new AssertionError("The store has another document than the model: " + document);
    }
    return item;
  }

  private static boolean isContainer(final NodeKind kind) {
    return switch (kind) {
      case OBJECT, ARRAY, OBJECT_NAMED_OBJECT, OBJECT_NAMED_ARRAY -> true;
      default -> false;
    };
  }
}
