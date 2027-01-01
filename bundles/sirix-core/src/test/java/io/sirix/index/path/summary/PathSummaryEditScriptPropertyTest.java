package io.sirix.index.path.summary;

import io.brackit.query.atomic.QNm;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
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
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.axis.DescendantAxis;
import io.sirix.node.NodeKind;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.service.xml.shredder.XmlShredder;
import it.unimi.dsi.fastutil.longs.Long2LongOpenHashMap;
import it.unimi.dsi.fastutil.longs.LongArrayList;
import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.Combinators;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;
import net.jqwik.api.Tuple;
import net.jqwik.api.statistics.Statistics;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.function.IntPredicate;

import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * TXN-911 under random edit scripts, for XML and JSON.
 *
 * <p>
 * A script is a random document and a short list of steps: inserts, renames, moves, removals,
 * flushes as a large transaction makes them before its commit, commits and a commit with the resource
 * closed and opened again. Every step names its records by a
 * position in document order and takes the first record from there on that fits it; a step that no
 * record fits is left out, so any list is a legal script and a failing one shrinks. Names come from
 * small alphabets, so that records share path classes and renames split and merge them.
 *
 * <p>
 * After the import and after every step, or in half of the scripts only after the last one, because a
 * check reads every name and the writer remembers what was read, the maintained path summary must equal the one a fresh
 * resource builds for the same document (the same paths, kinds, levels, reference counts and
 * children, and every record assigned the same path), and every link it stores must resolve in both
 * directions ({@link PathSummaryOracle}). After a reopen the same holds for the summary read from
 * disk. {@code -Dsirix.pathSummaryProperty.maxSteps} lengthens the scripts.
 */
class PathSummaryEditScriptPropertyTest {

  private static final String RESOURCE = "resource";

  private static final int MAX_STEPS = Integer.getInteger("sirix.pathSummaryProperty.maxSteps", 8);

  private static final long NO_KEY = -1;

  /**
   * Member names: more than the generated documents use, so that a rename or an insert finds a free
   * name in most objects and still meets the documents' names elsewhere. {@code "Aa"} and
   * {@code "BB"} have the same hash code, so they compete for one key of the name dictionary, and the
   * second takes the key of the first once no record has the first any more.
   */
  private static final String[] MEMBER_NAMES = {"k0", "k1", "k2", "Aa", "BB"};

  private static final QNm[] ELEMENT_NAMES = {new QNm("a"), new QNm("b"), new QNm("c"), new QNm("Aa"), new QNm("BB")};

  private static final QNm[] ATTRIBUTE_NAMES = {new QNm("x"), new QNm("y"), new QNm("z"), new QNm("Aa"), new QNm("BB")};

  /** UPDATE, COPY, REPLACE, REVERT and ROLLBACK are for {@link PathSummaryHistory} only. */
  enum Op {
    INSERT, UPDATE, RENAME, MOVE, REMOVE, COPY, REPLACE, FLUSH, COMMIT, REVERT, ROLLBACK, REOPEN
  }

  enum Position {
    FIRST_CHILD, RIGHT_SIBLING, LEFT_SIBLING
  }

  /**
   * One step. {@code target} and {@code anchor} are positions in document order from which the first
   * fitting record is taken, {@code position} selects where an inserted or moved record goes,
   * {@code value} selects the kind and the name.
   */
  record Step(Op op, int target, int anchor, int position, int value) {
  }

  /**
   * The records of a document in document order, an element's namespaces and attributes behind it.
   */
  static final class Records {
    private final LongArrayList keys = new LongArrayList();
    private final List<NodeKind> kinds = new ArrayList<>();
    private final List<NodeKind> parentKinds = new ArrayList<>();
    final Long2LongOpenHashMap parents = new Long2LongOpenHashMap();

    Records(final XmlNodeReadOnlyTrx trx) {
      parents.defaultReturnValue(NO_KEY);
      trx.moveToDocumentRoot();
      for (final var axis = new DescendantAxis(trx); axis.hasNext();) {
        final long key = axis.nextLong();
        add(key, trx.getKind(), trx.getParentKind(), trx.getParentKey());
        if (trx.getKind() == NodeKind.ELEMENT) {
          for (int i = 0, n = trx.getNamespaceCount(); i < n; i++) {
            assertTrue(trx.moveToNamespace(i));
            add(trx.getNodeKey(), NodeKind.NAMESPACE, NodeKind.ELEMENT, key);
            assertTrue(trx.moveTo(key));
          }
          for (int i = 0, n = trx.getAttributeCount(); i < n; i++) {
            assertTrue(trx.moveToAttribute(i));
            add(trx.getNodeKey(), NodeKind.ATTRIBUTE, NodeKind.ELEMENT, key);
            assertTrue(trx.moveTo(key));
          }
        }
      }
    }

    Records(final JsonNodeReadOnlyTrx trx) {
      parents.defaultReturnValue(NO_KEY);
      trx.moveToDocumentRoot();
      for (final var axis = new DescendantAxis(trx); axis.hasNext();) {
        final long key = axis.nextLong();
        add(key, trx.getKind(), trx.getParentKind(), trx.getParentKey());
      }
    }

    private void add(final long key, final NodeKind kind, final NodeKind parentKind, final long parent) {
      keys.add(key);
      kinds.add(kind);
      parentKinds.add(parentKind);
      parents.put(key, parent);
    }

    /** The first record at or behind a position, around the end, that fits; -1 if none does. */
    int firstFitting(final int position, final IntPredicate fits) {
      for (int i = 0; i < keys.size(); i++) {
        final int index = (position + i) % keys.size();
        if (fits.test(index)) {
          return index;
        }
      }
      return -1;
    }

    long key(final int index) {
      return keys.getLong(index);
    }

    NodeKind kind(final int index) {
      return kinds.get(index);
    }

    boolean isInSubtree(final long key, final long ancestor) {
      for (long current = key; current >= 0; current = parents.get(current)) {
        if (current == ancestor) {
          return true;
        }
      }
      return false;
    }
  }

  // ------------------------------------------------------------------ XML

  @Property(tries = 100)
  void xmlStepsKeepThePathSummaryEqualToAFreshBuild(@ForAll("xmlDocuments") final String document,
      @ForAll("steps") final List<Step> steps, @ForAll final boolean checkEachStep) {
    final Path directory = temporaryDirectory();
    try {
      Databases.createXmlDatabase(new DatabaseConfiguration(directory));
      try (final Database<XmlResourceSession> database = Databases.openXmlDatabase(directory)) {
        database.createResource(configuration());
        XmlResourceSession session = database.beginResourceSession(RESOURCE);
        XmlNodeTrx writer = session.beginNodeTrx();
        try {
          writer.insertSubtreeAsFirstChild(XmlShredder.createStringReader(document), XmlNodeTrx.Commit.No);
          if (checkEachStep) {
            assertXml(database, writer, "after the import of " + document);
          }
          for (int i = 0; i < steps.size(); i++) {
            final Step step = steps.get(i);
            final String context = "after step " + i + " " + step + " of " + steps + " on " + document;
            final boolean applied;
            if (step.op() == Op.REOPEN) {
              writer.commit();
              writer.close();
              session.close();
              session = database.beginResourceSession(RESOURCE);
              try (final PathSummaryReader summary = session.openPathSummary();
                  final var reader = session.beginNodeReadOnlyTrx()) {
                PathSummaryOracle.assertConsistent(reader, summary, true, context + " (read from disk)");
              }
              writer = session.beginNodeTrx();
              applied = true;
            } else if (step.op() == Op.FLUSH) {
              writer.getStorageEngineWriter().asyncFlushStorageEpoch();
              applied = true;
            } else if (step.op() == Op.COMMIT) {
              writer.commit();
              applied = true;
            } else {
              applied = applyXml(writer, step, ELEMENT_NAMES);
            }
            Statistics.label("XML steps")
                      .collect(step.op(), applied
                          ? "applied"
                          : "left out");
            if (applied && (checkEachStep || i == steps.size() - 1)) {
              assertXml(database, writer, context);
            }
          }
          writer.commit();
        } catch (final RuntimeException | Error failure) {
          release(writer, session, failure);
          throw failure;
        }
        writer.close();
        session.close();
      }
    } finally {
      discard(directory);
    }
  }

  private static void assertXml(final Database<XmlResourceSession> database, final XmlNodeTrx writer,
      final String context) {
    PathSummaryOracle.assertConsistent(writer, writer.getPathSummary(), true, context);
    PathSummaryOracle.assertXmlMatchesFresh(database, writer, context);
  }

  /** @param elementNames the names the step picks an element's name from */
  static boolean applyXml(final XmlNodeTrx writer, final Step step, final QNm[] elementNames) {
    final Records records = new Records(writer);
    final Position position = Position.values()[step.position() % Position.values().length];
    return switch (step.op()) {
      case INSERT -> insertXml(writer, records, step, position, elementNames);
      case RENAME -> renameXml(writer, records, step, elementNames);
      case MOVE -> moveXml(writer, records, step, position);
      case REMOVE -> {
        // The root element stays: a document without one takes no structural insert.
        final int target = records.firstFitting(step.target(), index -> index > 0);
        if (target < 0) {
          yield false;
        }
        assertTrue(writer.moveTo(records.key(target)));
        writer.remove();
        yield true;
      }
      default -> throw new AssertionError(step.op());
    };
  }

  static boolean isStructural(final NodeKind kind) {
    return kind != NodeKind.ATTRIBUTE && kind != NodeKind.NAMESPACE;
  }

  private static boolean insertXml(final XmlNodeTrx writer, final Records records, final Step step,
      final Position position, final QNm[] elementNames) {
    final int value = step.value();
    final int kind = value % 6;
    if (kind >= 4) {
      // An attribute or a namespace on an element.
      final int element = records.firstFitting(step.anchor(), index -> records.kind(index) == NodeKind.ELEMENT);
      if (element < 0) {
        return false;
      }
      assertTrue(writer.moveTo(records.key(element)));
      if (kind == 4) {
        writer.insertAttribute(attributeName(value), "v" + value);
        return true;
      }
      final QNm namespace = namespaceName(value);
      if (hasNamespacePrefix(writer, namespace.getPrefix())) {
        return false;
      }
      writer.insertNamespace(namespace);
      return true;
    }
    // A text is left out where it would merge into a neighbouring text.
    final int anchor = records.firstFitting(step.anchor(), index -> position == Position.FIRST_CHILD
        ? records.kind(index) == NodeKind.ELEMENT && !(kind == 1 && firstChildIsText(writer, records.key(index)))
        : index > 0 && isStructural(records.kind(index))
            && !(kind == 1 && meetsText(writer, records.key(index), position)));
    if (anchor < 0) {
      return false;
    }
    assertTrue(writer.moveTo(records.key(anchor)));
    switch (position) {
      case FIRST_CHILD -> {
        switch (kind) {
          case 0 -> writer.insertElementAsFirstChild(elementNames[value % elementNames.length]);
          case 1 -> writer.insertTextAsFirstChild("t" + value);
          case 2 -> writer.insertCommentAsFirstChild("c" + value);
          default -> writer.insertPIAsFirstChild(piTarget(value), "v" + value);
        }
      }
      case RIGHT_SIBLING -> {
        switch (kind) {
          case 0 -> writer.insertElementAsRightSibling(elementNames[value % elementNames.length]);
          case 1 -> writer.insertTextAsRightSibling("t" + value);
          case 2 -> writer.insertCommentAsRightSibling("c" + value);
          default -> writer.insertPIAsRightSibling(piTarget(value), "v" + value);
        }
      }
      case LEFT_SIBLING -> {
        switch (kind) {
          case 0 -> writer.insertElementAsLeftSibling(elementNames[value % elementNames.length]);
          case 1 -> writer.insertTextAsLeftSibling("t" + value);
          case 2 -> writer.insertCommentAsLeftSibling("c" + value);
          default -> writer.insertPIAsLeftSibling(piTarget(value), "v" + value);
        }
      }
    }
    return true;
  }

  private static boolean renameXml(final XmlNodeTrx writer, final Records records, final Step step,
      final QNm[] elementNames) {
    final int target = records.firstFitting(step.target(), index -> switch (records.kind(index)) {
      case ELEMENT, ATTRIBUTE, NAMESPACE, PROCESSING_INSTRUCTION -> true;
      default -> false;
    });
    if (target < 0) {
      return false;
    }
    final long key = records.key(target);
    final int value = step.value();
    final QNm name = switch (records.kind(target)) {
      case ELEMENT -> elementNames[value % elementNames.length];
      case ATTRIBUTE -> attributeName(value);
      case NAMESPACE -> namespaceName(value);
      default -> new QNm(piTarget(value));
    };
    assertTrue(writer.moveTo(key));
    if (writer.getName().equals(name)) {
      return false;
    }
    if (records.kind(target) == NodeKind.ATTRIBUTE || records.kind(target) == NodeKind.NAMESPACE) {
      // An element holds each attribute name and each namespace prefix once.
      assertTrue(writer.moveTo(records.parents.get(key)));
      final boolean taken = records.kind(target) == NodeKind.ATTRIBUTE
          ? hasAttribute(writer, name)
          : hasNamespacePrefix(writer, name.getPrefix());
      if (taken) {
        return false;
      }
      assertTrue(writer.moveTo(key));
    }
    writer.setName(name);
    return true;
  }

  private static boolean moveXml(final XmlNodeTrx writer, final Records records, final Step step,
      final Position position) {
    final int moved = records.firstFitting(step.target(), index -> index > 0 && isStructural(records.kind(index)));
    if (moved < 0) {
      return false;
    }
    final long movedKey = records.key(moved);
    final int anchor = records.firstFitting(step.anchor(), index -> (position == Position.FIRST_CHILD
        ? records.kind(index) == NodeKind.ELEMENT
        : index > 0 && isStructural(records.kind(index))) && !records.isInSubtree(records.key(index), movedKey));
    if (anchor < 0) {
      return false;
    }
    assertTrue(writer.moveTo(records.key(anchor)));
    switch (position) {
      case FIRST_CHILD -> writer.moveSubtreeToFirstChild(movedKey);
      case RIGHT_SIBLING -> writer.moveSubtreeToRightSibling(movedKey);
      case LEFT_SIBLING -> writer.moveSubtreeToLeftSibling(movedKey);
    }
    return true;
  }

  static boolean firstChildIsText(final XmlNodeTrx writer, final long element) {
    assertTrue(writer.moveTo(element));
    return writer.moveToFirstChild() && writer.getKind() == NodeKind.TEXT;
  }

  static boolean meetsText(final XmlNodeTrx writer, final long anchor, final Position position) {
    assertTrue(writer.moveTo(anchor));
    if (writer.getKind() == NodeKind.TEXT) {
      return true;
    }
    final boolean moved = position == Position.RIGHT_SIBLING
        ? writer.moveToRightSibling()
        : writer.moveToLeftSibling();
    return moved && writer.getKind() == NodeKind.TEXT;
  }

  static boolean hasAttribute(final XmlNodeTrx writer, final QNm name) {
    final long element = writer.getNodeKey();
    for (int i = 0, n = writer.getAttributeCount(); i < n; i++) {
      assertTrue(writer.moveToAttribute(i));
      final boolean same = writer.getName().equals(name);
      assertTrue(writer.moveTo(element));
      if (same) {
        return true;
      }
    }
    return false;
  }

  static boolean hasNamespacePrefix(final XmlNodeTrx writer, final String prefix) {
    final long element = writer.getNodeKey();
    for (int i = 0, n = writer.getNamespaceCount(); i < n; i++) {
      assertTrue(writer.moveToNamespace(i));
      final boolean same = prefix.equals(writer.getName().getPrefix());
      assertTrue(writer.moveTo(element));
      if (same) {
        return true;
      }
    }
    return false;
  }

  private static QNm attributeName(final int value) {
    return ATTRIBUTE_NAMES[value % ATTRIBUTE_NAMES.length];
  }

  private static QNm namespaceName(final int value) {
    final String prefix = "n" + value % 3;
    return new QNm("urn:" + prefix, prefix, "");
  }

  private static String piTarget(final int value) {
    return value % 2 == 0
        ? "p"
        : "q";
  }

  // ------------------------------------------------------------------ JSON

  @Property(tries = 100)
  void jsonStepsKeepThePathSummaryEqualToAFreshBuild(@ForAll("jsonDocuments") final String document,
      @ForAll("steps") final List<Step> steps, @ForAll final boolean checkEachStep) {
    final Path directory = temporaryDirectory();
    try {
      Databases.createJsonDatabase(new DatabaseConfiguration(directory));
      try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(directory)) {
        database.createResource(configuration());
        JsonResourceSession session = database.beginResourceSession(RESOURCE);
        JsonNodeTrx writer = session.beginNodeTrx();
        try {
          writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(document), JsonNodeTrx.Commit.NO);
          if (checkEachStep) {
            assertJson(database, writer, "after the import of " + document);
          }
          for (int i = 0; i < steps.size(); i++) {
            final Step step = steps.get(i);
            final String context = "after step " + i + " " + step + " of " + steps + " on " + document;
            final boolean applied;
            if (step.op() == Op.REOPEN) {
              writer.commit();
              writer.close();
              session.close();
              session = database.beginResourceSession(RESOURCE);
              try (final PathSummaryReader summary = session.openPathSummary();
                  final var reader = session.beginNodeReadOnlyTrx()) {
                PathSummaryOracle.assertConsistent(reader, summary, true, context + " (read from disk)");
              }
              writer = session.beginNodeTrx();
              applied = true;
            } else if (step.op() == Op.FLUSH) {
              writer.getStorageEngineWriter().asyncFlushStorageEpoch();
              applied = true;
            } else if (step.op() == Op.COMMIT) {
              writer.commit();
              applied = true;
            } else {
              applied = applyJson(writer, step);
            }
            Statistics.label("JSON steps")
                      .collect(step.op(), applied
                          ? "applied"
                          : "left out");
            if (applied && (checkEachStep || i == steps.size() - 1)) {
              assertJson(database, writer, context);
            }
          }
          writer.commit();
        } catch (final RuntimeException | Error failure) {
          release(writer, session, failure);
          throw failure;
        }
        writer.close();
        session.close();
      }
    } finally {
      discard(directory);
    }
  }

  private static void assertJson(final Database<JsonResourceSession> database, final JsonNodeTrx writer,
      final String context) {
    PathSummaryOracle.assertConsistent(writer, writer.getPathSummary(), true, context);
    PathSummaryOracle.assertJsonMatchesFresh(database, writer, context);
  }

  static boolean isMember(final NodeKind kind) {
    return kind.isFusedAnyNamed();
  }

  private static boolean isObject(final NodeKind kind) {
    return kind == NodeKind.OBJECT || kind == NodeKind.OBJECT_NAMED_OBJECT;
  }

  private static boolean isArray(final NodeKind kind) {
    return kind == NodeKind.ARRAY || kind == NodeKind.OBJECT_NAMED_ARRAY;
  }

  static boolean applyJson(final JsonNodeTrx writer, final Step step) {
    final Records records = new Records(writer);
    final Position position = Position.values()[step.position() % Position.values().length];
    return switch (step.op()) {
      case INSERT -> insertJson(writer, records, step, position);
      case RENAME -> {
        final int target = records.firstFitting(step.target(), index -> isMember(records.kind(index)));
        if (target < 0) {
          yield false;
        }
        // The drawn name or the next one its object does not hold yet.
        final long key = records.key(target);
        for (int i = 0; i < MEMBER_NAMES.length; i++) {
          final String name = memberName(step.value() + i);
          if (!hasMember(writer, records.parents.get(key), name)) {
            assertTrue(writer.moveTo(key));
            writer.setObjectKeyName(name);
            yield true;
          }
        }
        yield false;
      }
      case MOVE -> moveJson(writer, records, step, position);
      case REMOVE -> {
        final int target = records.firstFitting(step.target(), index -> index > 0);
        if (target < 0) {
          yield false;
        }
        assertTrue(writer.moveTo(records.key(target)));
        writer.remove();
        yield true;
      }
      default -> throw new AssertionError(step.op());
    };
  }

  /** Where a record may go: a member into an object, any other record into an array. */
  static boolean fitsJson(final Records records, final int anchor, final Position position, final boolean member) {
    final NodeKind anchorKind = records.kind(anchor);
    if (position == Position.FIRST_CHILD) {
      return member
          ? isObject(anchorKind)
          : isArray(anchorKind);
    }
    return anchor > 0 && (member
        ? isMember(anchorKind)
        : isArray(records.parentKinds.get(anchor)));
  }

  /** The object a member put at the anchor would belong to. */
  static long objectOf(final Records records, final int anchor, final Position position) {
    return position == Position.FIRST_CHILD
        ? records.key(anchor)
        : records.parents.get(records.key(anchor));
  }

  private static boolean insertJson(final JsonNodeTrx writer, final Records records, final Step step,
      final Position position) {
    final int value = step.value();
    final String name = memberName(value);
    // The drawn value prefers a member or an array element; the other one is the fallback.
    boolean member = value % 2 == 0;
    int anchor = fittingJsonAnchor(writer, records, step, position, member, name);
    if (anchor < 0) {
      member = !member;
      anchor = fittingJsonAnchor(writer, records, step, position, member, name);
    }
    if (anchor < 0) {
      return false;
    }
    assertTrue(writer.moveTo(records.key(anchor)));
    if (member) {
      final ObjectRecordValue<?> memberValue = memberValue(value / 2);
      switch (position) {
        case FIRST_CHILD -> writer.insertObjectRecordAsFirstChild(name, memberValue);
        case RIGHT_SIBLING -> writer.insertObjectRecordAsRightSibling(name, memberValue);
        case LEFT_SIBLING -> writer.insertObjectRecordAsLeftSibling(name, memberValue);
      }
      return true;
    }
    switch (position) {
      case FIRST_CHILD -> {
        switch (value / 2 % 3) {
          case 0 -> writer.insertNumberValueAsFirstChild(value);
          case 1 -> writer.insertArrayAsFirstChild();
          default -> writer.insertObjectAsFirstChild();
        }
      }
      case RIGHT_SIBLING -> {
        switch (value / 2 % 3) {
          case 0 -> writer.insertNumberValueAsRightSibling(value);
          case 1 -> writer.insertArrayAsRightSibling();
          default -> writer.insertObjectAsRightSibling();
        }
      }
      case LEFT_SIBLING -> {
        switch (value / 2 % 3) {
          case 0 -> writer.insertNumberValueAsLeftSibling(value);
          case 1 -> writer.insertArrayAsLeftSibling();
          default -> writer.insertObjectAsLeftSibling();
        }
      }
    }
    return true;
  }

  private static int fittingJsonAnchor(final JsonNodeTrx writer, final Records records, final Step step,
      final Position position, final boolean member, final String name) {
    return records.firstFitting(step.anchor(), index -> fitsJson(records, index, position, member)
        && !(member && hasMember(writer, objectOf(records, index, position), name)));
  }

  private static boolean moveJson(final JsonNodeTrx writer, final Records records, final Step step,
      final Position position) {
    final int moved = records.firstFitting(step.target(), index -> index > 0);
    if (moved < 0) {
      return false;
    }
    final long movedKey = records.key(moved);
    final boolean member = isMember(records.kind(moved));
    final String name;
    if (member) {
      assertTrue(writer.moveTo(movedKey));
      name = writer.getName().getLocalName();
    } else {
      name = null;
    }
    final int anchor = records.firstFitting(step.anchor(),
        index -> fitsJson(records, index, position, member) && !records.isInSubtree(records.key(index), movedKey)
            && !(member && objectOf(records, index, position) != records.parents.get(movedKey)
                && hasMember(writer, objectOf(records, index, position), name)));
    if (anchor < 0) {
      return false;
    }
    assertTrue(writer.moveTo(records.key(anchor)));
    switch (position) {
      case FIRST_CHILD -> writer.moveSubtreeToFirstChild(movedKey);
      case RIGHT_SIBLING -> writer.moveSubtreeToRightSibling(movedKey);
      case LEFT_SIBLING -> writer.moveSubtreeToLeftSibling(movedKey);
    }
    return true;
  }

  /** {@code true} if the object already holds a member of that name. */
  static boolean hasMember(final JsonNodeTrx writer, final long object, final String name) {
    assertTrue(writer.moveTo(object));
    if (writer.moveToFirstChild()) {
      do {
        if (writer.getName() != null && name.equals(writer.getName().getLocalName())) {
          return true;
        }
      } while (writer.moveToRightSibling());
    }
    return false;
  }

  private static String memberName(final int value) {
    return MEMBER_NAMES[value % MEMBER_NAMES.length];
  }

  static ObjectRecordValue<?> memberValue(final int value) {
    return switch (value % 4) {
      case 0 -> new StringValue("s" + value);
      case 1 -> value % 8 == 1
          ? new NumberValue(value)
          : new BooleanValue(true);
      case 2 -> value % 8 == 2
          ? new ArrayValue()
          : new NullValue();
      default -> new ObjectValue();
    };
  }

  // ------------------------------------------------------------------ resources

  /** Rolls back and closes after a failed check, keeping the failure as what the run reports. */
  static void release(final AutoCloseable writer, final AutoCloseable session, final Throwable failure) {
    try {
      if (writer instanceof XmlNodeTrx xml) {
        xml.rollback();
      } else if (writer instanceof JsonNodeTrx json) {
        json.rollback();
      }
    } catch (final RuntimeException suppressed) {
      failure.addSuppressed(suppressed);
    }
    for (final AutoCloseable resource : new AutoCloseable[] {writer, session}) {
      try {
        resource.close();
      } catch (final Exception suppressed) {
        failure.addSuppressed(suppressed);
      }
    }
  }

  private static ResourceConfiguration configuration() {
    return ResourceConfiguration.newBuilder(RESOURCE).buildPathSummary(true).build();
  }

  static void discard(final Path directory) {
    Databases.removeDatabase(directory);
    try {
      Files.deleteIfExists(directory.getParent());
    } catch (final IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  static Path temporaryDirectory() {
    try {
      return Files.createTempDirectory("path-summary-property").resolve("database");
    } catch (final IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  // ------------------------------------------------------------------ generators

  @Provide
  Arbitrary<List<Step>> steps() {
    final Arbitrary<Integer> position = Arbitraries.integers().between(0, 39);
    final Arbitrary<Op> op = Arbitraries.frequency(Tuple.of(4, Op.INSERT), Tuple.of(4, Op.RENAME), Tuple.of(3, Op.MOVE),
        Tuple.of(3, Op.REMOVE), Tuple.of(3, Op.FLUSH), Tuple.of(1, Op.COMMIT), Tuple.of(1, Op.REOPEN));
    return Combinators.combine(op, position, position, Arbitraries.integers().between(0, 2),
        Arbitraries.integers().between(0, 23)).as(Step::new).list().ofMaxSize(MAX_STEPS);
  }

  @Provide
  Arbitrary<String> xmlDocuments() {
    return xmlElement(2).map(root -> "<r>" + root + "</r>");
  }

  private Arbitrary<String> xmlElement(final int depth) {
    final Arbitrary<String> leaf = Arbitraries.of("t", "<!--c-->", "<?p v?>", "<a/>", "<b x=\"1\"/>");
    final Arbitrary<String> child = depth <= 0
        ? leaf
        : Arbitraries.frequencyOf(Tuple.of(2, leaf), Tuple.of(3, Arbitraries.lazy(() -> xmlElement(depth - 1))));
    return Combinators.combine(Arbitraries.of("a", "b"),
        Arbitraries.of("", " x=\"1\"", " x=\"1\" y=\"2\"", " xmlns:n0=\"urn:n0\" x=\"1\""), child.list().ofMaxSize(3))
                      .as((name, attributes, children) -> "<" + name + attributes + ">" + String.join("", children)
                          + "</" + name + ">");
  }

  @Provide
  Arbitrary<String> jsonDocuments() {
    return Arbitraries.oneOf(jsonArray(2), jsonObject(2));
  }

  private Arbitrary<String> jsonValue(final int depth) {
    final Arbitrary<String> leaf = Arbitraries.of("1", "\"s\"", "true", "null", "{}", "[]");
    if (depth <= 0) {
      return leaf;
    }
    return Arbitraries.frequencyOf(Tuple.of(2, leaf), Tuple.of(1, Arbitraries.lazy(() -> jsonArray(depth - 1))),
        Tuple.of(2, Arbitraries.lazy(() -> jsonObject(depth - 1))));
  }

  private Arbitrary<String> jsonArray(final int depth) {
    return jsonValue(depth).list().ofMaxSize(3).map(values -> "[" + String.join(",", values) + "]");
  }

  private Arbitrary<String> jsonObject(final int depth) {
    return jsonValue(depth).list().ofMaxSize(3).map(values -> {
      final StringBuilder object = new StringBuilder("{");
      for (int i = 0; i < values.size(); i++) {
        object.append(i == 0
            ? ""
            : ",").append("\"k").append(i).append("\":").append(values.get(i));
      }
      return object.append('}').toString();
    });
  }
}
