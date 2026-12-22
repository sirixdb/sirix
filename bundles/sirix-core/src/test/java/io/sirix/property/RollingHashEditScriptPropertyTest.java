package io.sirix.property;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.HashType;
import io.sirix.access.trx.node.json.objectvalue.ArrayValue;
import io.sirix.access.trx.node.json.objectvalue.BooleanValue;
import io.sirix.access.trx.node.json.objectvalue.NullValue;
import io.sirix.access.trx.node.json.objectvalue.NumberValue;
import io.sirix.access.trx.node.json.objectvalue.ObjectRecordValue;
import io.sirix.access.trx.node.json.objectvalue.ObjectValue;
import io.sirix.access.trx.node.json.objectvalue.StringValue;
import io.sirix.api.NodeCursor;
import io.sirix.api.NodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.axis.DescendantAxis;
import io.sirix.index.IndexType;
import io.sirix.io.StorageType;
import io.sirix.node.NodeKind;
import io.sirix.node.interfaces.DataRecord;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.service.xml.shredder.XmlShredder;
import io.brackit.query.atomic.QNm;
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
import java.util.function.LongFunction;

import static io.sirix.access.trx.node.RollingHashOracle.assertStoredHashesEqualFullRehash;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The rolling hash under random edit scripts (TXN-909, TXN-910), for JSON and XML.
 *
 * <p>
 * A script is a random document and a list of edits: inserts, removals, moves, renames and value
 * changes, with commits between them. Every edit names its records by a position in document order
 * and takes the first record from there on that fits it; an edit that no record fits is left out.
 * Any list of edits is therefore a legal script, which lets the generator shrink a failing one to a
 * short script that still fails.
 *
 * <p>
 * Two properties are stated per data model.
 *
 * <ul>
 * <li><b>Maintained equals recomputed.</b> Rehash the whole document from its fields after import,
 * every edit and every commit. Only the comparison reads stored hashes.</li>
 * <li><b>The edit path does not matter.</b> The same script is run twice: once as it is with one
 * commit at the end, once with its commits and with detours between the edits, each of which moves
 * a record away and back, renames one and back, or changes a value and back. Both runs end with the
 * same records, and every stored hash must be the same.</li>
 * </ul>
 *
 * <p>
 * Each run draws fresh scripts; a failure prints the shrunk document, edits and detours and the
 * seed to reproduce it ({@code @Property(seed = "...")}). {@code -Dsirix.hashProperty.maxEdits}
 * lengthens the scripts for a longer exploration.
 */
class RollingHashEditScriptPropertyTest {

  private static final String RESOURCE = "resource";

  private static final int MAX_EDITS = Integer.getInteger("sirix.hashProperty.maxEdits", 10);

  private static final int NO_KEY = -1;

  private enum Op {
    INSERT, REMOVE, MOVE, RENAME, SET_VALUE
  }

  private enum Position {
    FIRST_CHILD, RIGHT_SIBLING, LEFT_SIBLING
  }

  private enum DetourKind {
    MOVE_AND_BACK, RENAME_AND_BACK, VALUE_AND_BACK
  }

  /**
   * One edit. {@code target} and {@code anchor} are positions in document order from which the first
   * fitting record is taken, {@code position} selects where an inserted or moved record goes,
   * {@code value} selects the kind, the name or the value.
   */
  record Edit(Op op, int target, int anchor, int position, int value, boolean commit) {
  }

  /** A detour before an edit: a change and its reverse, which leaves the document as it was. */
  record Detour(DetourKind kind, int target, int anchor, boolean commitInside) {
  }

  /** The records of a document in document order. */
  private static final class Nodes {
    private final LongArrayList keys = new LongArrayList();
    private final List<NodeKind> kinds = new ArrayList<>();
    private final List<NodeKind> parentKinds = new ArrayList<>();
    private final Long2LongOpenHashMap parents = new Long2LongOpenHashMap();
    private final Long2LongOpenHashMap lefts = new Long2LongOpenHashMap();
    private final Long2LongOpenHashMap rights = new Long2LongOpenHashMap();
    private final Long2LongOpenHashMap firstChildren = new Long2LongOpenHashMap();

    Nodes(final NodeCursor cursor) {
      parents.defaultReturnValue(NO_KEY);
      cursor.moveToDocumentRoot();
      for (final var axis = new DescendantAxis(cursor); axis.hasNext();) {
        final long key = axis.nextLong();
        keys.add(key);
        kinds.add(cursor.getKind());
        parentKinds.add(cursor.getParentKind());
        parents.put(key, cursor.getParentKey());
        lefts.put(key, cursor.getLeftSiblingKey());
        rights.put(key, cursor.getRightSiblingKey());
        firstChildren.put(key, cursor.getFirstChildKey());
      }
    }

    int size() {
      return keys.size();
    }

    /**
     * The first record at or behind a position, in document order and around its end, that fits; -1 if
     * none does.
     */
    int firstFitting(final int position, final IntPredicate fits) {
      for (int i = 0; i < keys.size(); i++) {
        final int index = (position + i) % keys.size();
        if (fits.test(index)) {
          return index;
        }
      }
      return -1;
    }

    NodeKind kindOf(final long key) {
      final int index = keys.indexOf(key);
      return index < 0
          ? null
          : kinds.get(index);
    }

    /** {@code true} if {@code key} is {@code ancestor} or lies below it. */
    boolean isInSubtree(final long key, final long ancestor) {
      for (long current = key; current >= 0; current = parents.get(current)) {
        if (current == ancestor) {
          return true;
        }
      }
      return false;
    }
  }

  /** What two runs that end with the same document must agree on, record by record. */
  private static <R extends NodeReadOnlyTrx & NodeCursor> List<String> fingerprint(final R reader) {
    final List<String> records = new ArrayList<>();
    reader.moveToDocumentRoot();
    records.add("document root hash " + reader.getHash());
    for (final var axis = new DescendantAxis(reader); axis.hasNext();) {
      final long key = axis.nextLong();
      records.add(reader.getKind() + " " + key + " parent " + reader.getParentKey() + " left "
          + reader.getLeftSiblingKey() + " right " + reader.getRightSiblingKey() + " first child "
          + reader.getFirstChildKey() + " name " + reader.getName() + " hash " + reader.getHash());
    }
    return records;
  }

  // ------------------------------------------------------------------ JSON

  @Property(tries = 40)
  void jsonEditsKeepEveryStoredHashEqualToAFullRehash(@ForAll("jsonDocuments") final String document,
      @ForAll("edits") final List<Edit> edits) {
    final Path directory = temporaryDirectory();
    try {
      Databases.createJsonDatabase(new DatabaseConfiguration(directory));
      try (final var database = Databases.openJsonDatabase(directory)) {
        database.createResource(configuration());
        try (final var session = database.beginResourceSession(RESOURCE)) {
          try (final JsonNodeTrx writer = session.beginNodeTrx()) {
            final LongFunction<DataRecord> records =
                key -> writer.getStorageEngineWriter().getRecord(key, IndexType.DOCUMENT, -1);
            writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(document), JsonNodeTrx.Commit.NO);
            assertStoredHashesEqualFullRehash(records, "after the import");
            for (int i = 0; i < edits.size(); i++) {
              final Edit edit = edits.get(i);
              final boolean applied = applyJson(writer, edit);
              Statistics.label("JSON edits")
                        .collect(edit.op(), applied
                            ? "applied"
                            : "left out");
              if (applied) {
                assertStoredHashesEqualFullRehash(records, "after edit " + i + " " + edit);
              }
              if (edit.commit()) {
                writer.commit();
                assertStoredHashesEqualFullRehash(records, "after the commit behind edit " + i);
              }
            }
            writer.commit();
          }
          try (final var reader = session.beginNodeReadOnlyTrx()) {
            assertStoredHashesEqualFullRehash(
                key -> reader.getStorageEngineReader().getRecord(key, IndexType.DOCUMENT, -1),
                "in the committed revision");
          }
        }
      }
    } finally {
      discard(directory);
    }
  }

  @Property(tries = 20)
  void jsonHashesDoNotDependOnTheEditPath(@ForAll("jsonDocuments") final String document,
      @ForAll("edits") final List<Edit> edits, @ForAll("detours") final List<Detour> detours) {
    assertEquals(runJson(document, edits, null), runJson(document, edits, detours),
        "the same document reached with other commits and with detours must store the same hashes");
  }

  /**
   * Runs a script and returns the fingerprint of its committed end; {@code null} detours: one commit.
   */
  private static List<String> runJson(final String document, final List<Edit> edits, final List<Detour> detours) {
    final Path directory = temporaryDirectory();
    try {
      Databases.createJsonDatabase(new DatabaseConfiguration(directory));
      try (final var database = Databases.openJsonDatabase(directory)) {
        database.createResource(configuration());
        try (final var session = database.beginResourceSession(RESOURCE)) {
          try (final JsonNodeTrx writer = session.beginNodeTrx()) {
            writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(document), JsonNodeTrx.Commit.NO);
            for (int i = 0; i < edits.size(); i++) {
              if (detours != null && i < detours.size()) {
                jsonDetour(writer, detours.get(i));
              }
              applyJson(writer, edits.get(i));
              if (detours != null && edits.get(i).commit()) {
                writer.commit();
              }
            }
            writer.commit();
          }
          try (final var reader = session.beginNodeReadOnlyTrx()) {
            return fingerprint(reader);
          }
        }
      }
    } finally {
      discard(directory);
    }
  }

  private static boolean isArray(final NodeKind kind) {
    return kind == NodeKind.ARRAY || kind == NodeKind.OBJECT_NAMED_ARRAY;
  }

  private static boolean isObject(final NodeKind kind) {
    return kind == NodeKind.OBJECT || kind == NodeKind.OBJECT_NAMED_OBJECT;
  }

  private static boolean isMember(final NodeKind kind) {
    return switch (kind) {
      case OBJECT_NAMED_OBJECT, OBJECT_NAMED_ARRAY, OBJECT_NAMED_STRING, OBJECT_NAMED_NUMBER, OBJECT_NAMED_BOOLEAN,
          OBJECT_NAMED_NULL ->
        true;
      default -> false;
    };
  }

  private static boolean hasJsonValue(final NodeKind kind) {
    return switch (kind) {
      case STRING_VALUE, OBJECT_NAMED_STRING, NUMBER_VALUE, OBJECT_NAMED_NUMBER, BOOLEAN_VALUE, OBJECT_NAMED_BOOLEAN ->
        true;
      default -> false;
    };
  }

  /** Applies one edit to the first records that fit it. */
  private static boolean applyJson(final JsonNodeTrx writer, final Edit edit) {
    final Nodes nodes = new Nodes(writer);
    final Position position = Position.values()[edit.position() % Position.values().length];
    switch (edit.op()) {
      case INSERT:
        return insertJson(writer, nodes, edit, position);
      case REMOVE: {
        final int target = nodes.firstFitting(edit.target(), index -> index > 0);
        if (target < 0) {
          return false;
        }
        assertTrue(writer.moveTo(nodes.keys.getLong(target)));
        writer.remove();
        return true;
      }
      case MOVE: {
        final int moved = nodes.firstFitting(edit.target(), index -> index > 0);
        return moved >= 0 && moveJson(writer, nodes, moved, edit.anchor(), position);
      }
      case RENAME: {
        final int target = nodes.firstFitting(edit.target(), index -> isMember(nodes.kinds.get(index)));
        if (target < 0) {
          return false;
        }
        assertTrue(writer.moveTo(nodes.keys.getLong(target)));
        writer.setObjectKeyName("n" + edit.value() % 5);
        return true;
      }
      case SET_VALUE: {
        final int target = nodes.firstFitting(edit.target(), index -> hasJsonValue(nodes.kinds.get(index)));
        if (target < 0) {
          return false;
        }
        assertTrue(writer.moveTo(nodes.keys.getLong(target)));
        switch (nodes.kinds.get(target)) {
          case STRING_VALUE, OBJECT_NAMED_STRING -> writer.setStringValue("v" + edit.value());
          case NUMBER_VALUE, OBJECT_NAMED_NUMBER -> writer.setNumberValue(edit.value());
          default -> writer.setBooleanValue(edit.value() % 2 == 0);
        }
        return true;
      }
      default:
        throw new AssertionError(edit.op());
    }
  }

  /** Where a record may go: an array takes any record that is no member, an object takes members. */
  private static boolean fitsJson(final Nodes nodes, final int anchor, final Position position, final boolean member) {
    final NodeKind anchorKind = nodes.kinds.get(anchor);
    if (position == Position.FIRST_CHILD) {
      return member
          ? isObject(anchorKind)
          : isArray(anchorKind);
    }
    return anchor > 0 && (member
        ? isMember(anchorKind)
        : isArray(nodes.parentKinds.get(anchor)));
  }

  private static boolean insertJson(final JsonNodeTrx writer, final Nodes nodes, final Edit edit,
      final Position position) {
    // The drawn value decides between an array element and a member; the other one is the fallback.
    final boolean preferMember = edit.value() % 2 == 0;
    int anchor = nodes.firstFitting(edit.anchor(), index -> fitsJson(nodes, index, position, preferMember));
    boolean member = preferMember;
    if (anchor < 0) {
      member = !preferMember;
      anchor = nodes.firstFitting(edit.anchor(), index -> fitsJson(nodes, index, position, !preferMember));
    }
    if (anchor < 0) {
      return false;
    }
    assertTrue(writer.moveTo(nodes.keys.getLong(anchor)));
    if (member) {
      final String name = "m" + edit.value();
      final ObjectRecordValue<?> value = jsonMemberValue(edit.value());
      switch (position) {
        case FIRST_CHILD -> writer.insertObjectRecordAsFirstChild(name, value);
        case RIGHT_SIBLING -> writer.insertObjectRecordAsRightSibling(name, value);
        case LEFT_SIBLING -> writer.insertObjectRecordAsLeftSibling(name, value);
      }
    } else {
      insertJsonArrayElement(writer, position, edit.value());
    }
    return true;
  }

  private static ObjectRecordValue<?> jsonMemberValue(final int value) {
    return switch (value % 6) {
      case 0 -> new StringValue("s" + value);
      case 1 -> new NumberValue(value);
      case 2 -> new BooleanValue(value % 4 == 2);
      case 3 -> new NullValue();
      case 4 -> new ArrayValue();
      default -> new ObjectValue();
    };
  }

  private static void insertJsonArrayElement(final JsonNodeTrx writer, final Position position, final int value) {
    switch (position) {
      case FIRST_CHILD -> {
        switch (value % 6) {
          case 0 -> writer.insertStringValueAsFirstChild("s" + value);
          case 1 -> writer.insertNumberValueAsFirstChild(value);
          case 2 -> writer.insertBooleanValueAsFirstChild(value % 4 == 2);
          case 3 -> writer.insertNullValueAsFirstChild();
          case 4 -> writer.insertArrayAsFirstChild();
          default -> writer.insertObjectAsFirstChild();
        }
      }
      case RIGHT_SIBLING -> {
        switch (value % 6) {
          case 0 -> writer.insertStringValueAsRightSibling("s" + value);
          case 1 -> writer.insertNumberValueAsRightSibling(value);
          case 2 -> writer.insertBooleanValueAsRightSibling(value % 4 == 2);
          case 3 -> writer.insertNullValueAsRightSibling();
          case 4 -> writer.insertArrayAsRightSibling();
          default -> writer.insertObjectAsRightSibling();
        }
      }
      case LEFT_SIBLING -> {
        switch (value % 6) {
          case 0 -> writer.insertStringValueAsLeftSibling("s" + value);
          case 1 -> writer.insertNumberValueAsLeftSibling(value);
          case 2 -> writer.insertBooleanValueAsLeftSibling(value % 4 == 2);
          case 3 -> writer.insertNullValueAsLeftSibling();
          case 4 -> writer.insertArrayAsLeftSibling();
          default -> writer.insertObjectAsLeftSibling();
        }
      }
    }
  }

  /** A member goes into an object, any other record into an array, none below itself. */
  private static boolean moveJson(final JsonNodeTrx writer, final Nodes nodes, final int moved, final int anchorFrom,
      final Position position) {
    final long movedKey = nodes.keys.getLong(moved);
    final boolean member = isMember(nodes.kinds.get(moved));
    final int anchor = nodes.firstFitting(anchorFrom,
        index -> fitsJson(nodes, index, position, member) && !nodes.isInSubtree(nodes.keys.getLong(index), movedKey));
    if (anchor < 0) {
      return false;
    }
    assertTrue(writer.moveTo(nodes.keys.getLong(anchor)));
    switch (position) {
      case FIRST_CHILD -> writer.moveSubtreeToFirstChild(movedKey);
      case RIGHT_SIBLING -> writer.moveSubtreeToRightSibling(movedKey);
      case LEFT_SIBLING -> writer.moveSubtreeToLeftSibling(movedKey);
    }
    return true;
  }

  /** A change and its reverse; the document is the same afterwards, record keys included. */
  private static void jsonDetour(final JsonNodeTrx writer, final Detour detour) {
    final Nodes nodes = new Nodes(writer);
    switch (detour.kind()) {
      case MOVE_AND_BACK -> {
        final int target = nodes.firstFitting(detour.target(), index -> index > 0);
        if (target < 0) {
          return;
        }
        final long key = nodes.keys.getLong(target);
        final boolean member = isMember(nodes.kinds.get(target));
        final int anchor =
            nodes.firstFitting(detour.anchor(), index -> fitsJson(nodes, index, Position.FIRST_CHILD, member)
                && !nodes.isInSubtree(nodes.keys.getLong(index), key));
        if (anchor < 0) {
          return;
        }
        final long formerLeft = nodes.lefts.get(key);
        final long formerParent = nodes.parents.get(key);
        assertTrue(writer.moveTo(nodes.keys.getLong(anchor)));
        writer.moveSubtreeToFirstChild(key);
        commitInside(writer, detour);
        if (formerLeft >= 0) {
          assertTrue(writer.moveTo(formerLeft));
          writer.moveSubtreeToRightSibling(key);
        } else {
          assertTrue(writer.moveTo(formerParent));
          writer.moveSubtreeToFirstChild(key);
        }
      }
      case RENAME_AND_BACK -> {
        final int target = nodes.firstFitting(detour.target(), index -> isMember(nodes.kinds.get(index)));
        if (target < 0) {
          return;
        }
        final long key = nodes.keys.getLong(target);
        assertTrue(writer.moveTo(key));
        final String name = writer.getName().getLocalName();
        writer.setObjectKeyName("detour");
        commitInside(writer, detour);
        assertTrue(writer.moveTo(key));
        writer.setObjectKeyName(name);
      }
      case VALUE_AND_BACK -> {
        // A number is left out: its stored form need not survive a write of the value read back.
        final int target = nodes.firstFitting(detour.target(), index -> switch (nodes.kinds.get(index)) {
          case STRING_VALUE, OBJECT_NAMED_STRING, BOOLEAN_VALUE, OBJECT_NAMED_BOOLEAN -> true;
          default -> false;
        });
        if (target < 0) {
          return;
        }
        final long key = nodes.keys.getLong(target);
        assertTrue(writer.moveTo(key));
        if (nodes.kinds.get(target) == NodeKind.STRING_VALUE
            || nodes.kinds.get(target) == NodeKind.OBJECT_NAMED_STRING) {
          final String value = writer.getValue();
          writer.setStringValue("detour");
          commitInside(writer, detour);
          assertTrue(writer.moveTo(key));
          writer.setStringValue(value);
        } else {
          final boolean value = writer.getBooleanValue();
          writer.setBooleanValue(!value);
          commitInside(writer, detour);
          assertTrue(writer.moveTo(key));
          writer.setBooleanValue(value);
        }
      }
    }
  }

  private static void commitInside(final JsonNodeTrx writer, final Detour detour) {
    if (detour.commitInside()) {
      writer.commit();
    }
  }

  // ------------------------------------------------------------------ XML

  @Property(tries = 40)
  void xmlEditsKeepEveryStoredHashEqualToAFullRehash(@ForAll("xmlDocuments") final String document,
      @ForAll("edits") final List<Edit> edits) {
    final Path directory = temporaryDirectory();
    try {
      Databases.createXmlDatabase(new DatabaseConfiguration(directory));
      try (final var database = Databases.openXmlDatabase(directory)) {
        database.createResource(configuration());
        try (final var session = database.beginResourceSession(RESOURCE)) {
          try (final XmlNodeTrx writer = session.beginNodeTrx()) {
            final LongFunction<DataRecord> records =
                key -> writer.getStorageEngineWriter().getRecord(key, IndexType.DOCUMENT, -1);
            writer.insertSubtreeAsFirstChild(XmlShredder.createStringReader(document), XmlNodeTrx.Commit.No);
            assertStoredHashesEqualFullRehash(records, "after the import");
            for (int i = 0; i < edits.size(); i++) {
              final Edit edit = edits.get(i);
              final boolean applied = applyXml(writer, edit);
              Statistics.label("XML edits")
                        .collect(edit.op(), applied
                            ? "applied"
                            : "left out");
              if (applied) {
                assertStoredHashesEqualFullRehash(records, "after edit " + i + " " + edit);
              }
              if (edit.commit()) {
                writer.commit();
                assertStoredHashesEqualFullRehash(records, "after the commit behind edit " + i);
              }
            }
            writer.commit();
          }
          try (final var reader = session.beginNodeReadOnlyTrx()) {
            assertStoredHashesEqualFullRehash(
                key -> reader.getStorageEngineReader().getRecord(key, IndexType.DOCUMENT, -1),
                "in the committed revision");
          }
        }
      }
    } finally {
      discard(directory);
    }
  }

  @Property(tries = 12)
  void xmlHashesDoNotDependOnTheEditPath(@ForAll("xmlDocuments") final String document,
      @ForAll("edits") final List<Edit> edits, @ForAll("detours") final List<Detour> detours) {
    assertEquals(runXml(document, edits, null), runXml(document, edits, detours),
        "the same document reached with other commits and with detours must store the same hashes");
  }

  private static List<String> runXml(final String document, final List<Edit> edits, final List<Detour> detours) {
    final Path directory = temporaryDirectory();
    try {
      Databases.createXmlDatabase(new DatabaseConfiguration(directory));
      try (final var database = Databases.openXmlDatabase(directory)) {
        database.createResource(configuration());
        try (final var session = database.beginResourceSession(RESOURCE)) {
          try (final XmlNodeTrx writer = session.beginNodeTrx()) {
            writer.insertSubtreeAsFirstChild(XmlShredder.createStringReader(document), XmlNodeTrx.Commit.No);
            for (int i = 0; i < edits.size(); i++) {
              if (detours != null && i < detours.size()) {
                xmlDetour(writer, detours.get(i));
              }
              applyXml(writer, edits.get(i));
              if (detours != null && edits.get(i).commit()) {
                writer.commit();
              }
            }
            writer.commit();
          }
          try (final var reader = session.beginNodeReadOnlyTrx()) {
            return fingerprint(reader);
          }
        }
      }
    } finally {
      discard(directory);
    }
  }

  private static boolean isText(final Nodes nodes, final long key) {
    return key >= 0 && nodes.kindOf(key) == NodeKind.TEXT;
  }

  private static boolean hasXmlName(final NodeKind kind) {
    return kind == NodeKind.ELEMENT || kind == NodeKind.PROCESSING_INSTRUCTION;
  }

  private static boolean hasXmlValue(final NodeKind kind) {
    return kind == NodeKind.TEXT || kind == NodeKind.COMMENT || kind == NodeKind.PROCESSING_INSTRUCTION;
  }

  /** Applies one edit to the first records that fit it. */
  private static boolean applyXml(final XmlNodeTrx writer, final Edit edit) {
    final Nodes nodes = new Nodes(writer);
    final Position position = Position.values()[edit.position() % Position.values().length];
    switch (edit.op()) {
      case INSERT:
        return insertXml(writer, nodes, edit, position);
      case REMOVE: {
        final int target = nodes.firstFitting(edit.target(), index -> index > 0);
        if (target < 0) {
          return false;
        }
        assertTrue(writer.moveTo(nodes.keys.getLong(target)));
        writer.remove();
        return true;
      }
      case MOVE: {
        final int moved = nodes.firstFitting(edit.target(), index -> index > 0);
        return moved >= 0 && moveXml(writer, nodes, moved, edit.anchor(), position);
      }
      case RENAME: {
        final int target = nodes.firstFitting(edit.target(), index -> hasXmlName(nodes.kinds.get(index)));
        if (target < 0) {
          return false;
        }
        assertTrue(writer.moveTo(nodes.keys.getLong(target)));
        writer.setName(new QNm("n" + edit.value() % 5));
        return true;
      }
      case SET_VALUE: {
        final int target = nodes.firstFitting(edit.target(), index -> hasXmlValue(nodes.kinds.get(index)));
        if (target < 0) {
          return false;
        }
        assertTrue(writer.moveTo(nodes.keys.getLong(target)));
        writer.setValue("v" + edit.value());
        return true;
      }
      default:
        throw new AssertionError(edit.op());
    }
  }

  /** Where a record may go: below an element, or beside any record but the root element. */
  private static boolean fitsXml(final Nodes nodes, final int anchor, final Position position) {
    return position == Position.FIRST_CHILD
        ? nodes.kinds.get(anchor) == NodeKind.ELEMENT
        : anchor > 0;
  }

  /** {@code true} if a text put there would stand beside a text, which merges the two. */
  private static boolean meetsText(final Nodes nodes, final int anchor, final Position position) {
    final long anchorKey = nodes.keys.getLong(anchor);
    return switch (position) {
      case FIRST_CHILD -> isText(nodes, nodes.firstChildren.get(anchorKey));
      case RIGHT_SIBLING -> isText(nodes, anchorKey) || isText(nodes, nodes.rights.get(anchorKey));
      case LEFT_SIBLING -> isText(nodes, anchorKey) || isText(nodes, nodes.lefts.get(anchorKey));
    };
  }

  private static boolean insertXml(final XmlNodeTrx writer, final Nodes nodes, final Edit edit,
      final Position position) {
    final boolean text = edit.value() % 4 == 1;
    // A text beside a text would be merged into it instead of inserted.
    final int anchor = nodes.firstFitting(edit.anchor(),
        index -> fitsXml(nodes, index, position) && !(text && meetsText(nodes, index, position)));
    if (anchor < 0) {
      return false;
    }
    assertTrue(writer.moveTo(nodes.keys.getLong(anchor)));
    final String value = "i" + edit.value();
    switch (position) {
      case FIRST_CHILD -> {
        switch (edit.value() % 4) {
          case 0 -> writer.insertElementAsFirstChild(new QNm("e" + edit.value() % 3));
          case 1 -> writer.insertTextAsFirstChild(value);
          case 2 -> writer.insertCommentAsFirstChild(value);
          default -> writer.insertPIAsFirstChild("p", value);
        }
      }
      case RIGHT_SIBLING -> {
        switch (edit.value() % 4) {
          case 0 -> writer.insertElementAsRightSibling(new QNm("e" + edit.value() % 3));
          case 1 -> writer.insertTextAsRightSibling(value);
          case 2 -> writer.insertCommentAsRightSibling(value);
          default -> writer.insertPIAsRightSibling("p", value);
        }
      }
      case LEFT_SIBLING -> {
        switch (edit.value() % 4) {
          case 0 -> writer.insertElementAsLeftSibling(new QNm("e" + edit.value() % 3));
          case 1 -> writer.insertTextAsLeftSibling(value);
          case 2 -> writer.insertCommentAsLeftSibling(value);
          default -> writer.insertPIAsLeftSibling("p", value);
        }
      }
    }
    return true;
  }

  /**
   * Any record but the root element moves; a move may leave or make two texts adjacent, which merges
   * them.
   */
  private static boolean moveXml(final XmlNodeTrx writer, final Nodes nodes, final int moved, final int anchorFrom,
      final Position position) {
    final long movedKey = nodes.keys.getLong(moved);
    final int anchor = nodes.firstFitting(anchorFrom,
        index -> fitsXml(nodes, index, position) && !nodes.isInSubtree(nodes.keys.getLong(index), movedKey));
    if (anchor < 0) {
      return false;
    }
    assertTrue(writer.moveTo(nodes.keys.getLong(anchor)));
    switch (position) {
      case FIRST_CHILD -> writer.moveSubtreeToFirstChild(movedKey);
      case RIGHT_SIBLING -> writer.moveSubtreeToRightSibling(movedKey);
      case LEFT_SIBLING -> writer.moveSubtreeToLeftSibling(movedKey);
    }
    return true;
  }

  /** A change and its reverse; the document is the same afterwards, record keys included. */
  private static void xmlDetour(final XmlNodeTrx writer, final Detour detour) {
    final Nodes nodes = new Nodes(writer);
    switch (detour.kind()) {
      case MOVE_AND_BACK -> {
        // A move that merges two texts removes a record and cannot be undone: the moved record is
        // no text and does not stand between two texts.
        final int target = nodes.firstFitting(detour.target(), index -> {
          final long candidate = nodes.keys.getLong(index);
          return index > 0 && nodes.kinds.get(index) != NodeKind.TEXT
              && !(isText(nodes, nodes.lefts.get(candidate)) && isText(nodes, nodes.rights.get(candidate)));
        });
        if (target < 0) {
          return;
        }
        final long key = nodes.keys.getLong(target);
        final int anchor = nodes.firstFitting(detour.anchor(),
            index -> nodes.kinds.get(index) == NodeKind.ELEMENT && !nodes.isInSubtree(nodes.keys.getLong(index), key));
        if (anchor < 0) {
          return;
        }
        final long formerLeft = nodes.lefts.get(key);
        final long formerParent = nodes.parents.get(key);
        assertTrue(writer.moveTo(nodes.keys.getLong(anchor)));
        writer.moveSubtreeToFirstChild(key);
        commitInside(writer, detour);
        if (formerLeft >= 0) {
          assertTrue(writer.moveTo(formerLeft));
          writer.moveSubtreeToRightSibling(key);
        } else {
          assertTrue(writer.moveTo(formerParent));
          writer.moveSubtreeToFirstChild(key);
        }
      }
      case RENAME_AND_BACK -> {
        final int target = nodes.firstFitting(detour.target(), index -> hasXmlName(nodes.kinds.get(index)));
        if (target < 0) {
          return;
        }
        final long key = nodes.keys.getLong(target);
        assertTrue(writer.moveTo(key));
        final QNm name = writer.getName();
        writer.setName(new QNm("detour"));
        commitInside(writer, detour);
        assertTrue(writer.moveTo(key));
        writer.setName(name);
      }
      case VALUE_AND_BACK -> {
        final int target = nodes.firstFitting(detour.target(), index -> hasXmlValue(nodes.kinds.get(index)));
        if (target < 0) {
          return;
        }
        final long key = nodes.keys.getLong(target);
        assertTrue(writer.moveTo(key));
        final String value = writer.getValue();
        writer.setValue("detour");
        commitInside(writer, detour);
        assertTrue(writer.moveTo(key));
        writer.setValue(value);
      }
    }
  }

  private static void commitInside(final XmlNodeTrx writer, final Detour detour) {
    if (detour.commitInside()) {
      writer.commit();
    }
  }

  // ------------------------------------------------------------------ resources

  private static ResourceConfiguration configuration() {
    return ResourceConfiguration.newBuilder(RESOURCE)
                                .storageType(StorageType.FILE_CHANNEL)
                                .hashType(HashType.ROLLING)
                                // Hashes do not depend on the path summary, and its own bookkeeping is not
                                // what these properties are about.
                                .buildPathSummary(false)
                                .build();
  }

  private static void discard(final Path directory) {
    Databases.removeDatabase(directory);
    try {
      Files.deleteIfExists(directory.getParent());
    } catch (final IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  private static Path temporaryDirectory() {
    try {
      return Files.createTempDirectory("rolling-hash-property").resolve("database");
    } catch (final IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  // ------------------------------------------------------------------ generators

  @Provide
  Arbitrary<List<Edit>> edits() {
    final Arbitrary<Integer> position = Arbitraries.integers().between(0, 39);
    return Combinators.combine(Arbitraries.of(Op.values()), position, position, Arbitraries.integers().between(0, 2),
        Arbitraries.integers().between(0, 11), Arbitraries.integers().between(0, 3).map(draw -> draw == 3))
                      .as(Edit::new)
                      .list()
                      .ofMaxSize(MAX_EDITS);
  }

  @Provide
  Arbitrary<List<Detour>> detours() {
    final Arbitrary<Integer> position = Arbitraries.integers().between(0, 39);
    return Combinators.combine(Arbitraries.of(DetourKind.values()), position, position,
        Arbitraries.integers().between(0, 3).map(draw -> draw == 3)).as(Detour::new).list().ofMaxSize(MAX_EDITS);
  }

  @Provide
  Arbitrary<String> jsonDocuments() {
    return Arbitraries.oneOf(jsonArray(2), jsonObject(2));
  }

  private Arbitrary<String> jsonValue(final int depth) {
    final Arbitrary<String> leaf = Arbitraries.of("1", "2.5", "\"s\"", "\"t\"", "true", "false", "null");
    if (depth <= 0) {
      return leaf;
    }
    return Arbitraries.frequencyOf(Tuple.of(3, leaf), Tuple.of(1, Arbitraries.lazy(() -> jsonArray(depth - 1))),
        Tuple.of(1, Arbitraries.lazy(() -> jsonObject(depth - 1))));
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

  @Provide
  Arbitrary<String> xmlDocuments() {
    return xmlElement(2);
  }

  private Arbitrary<String> xmlElement(final int depth) {
    final Arbitrary<String> leaf = Arbitraries.of("x", "y", "<!--c-->", "<?p v?>", "<e/>");
    final Arbitrary<String> child = depth <= 0
        ? leaf
        : Arbitraries.frequencyOf(Tuple.of(3, leaf), Tuple.of(2, Arbitraries.lazy(() -> xmlElement(depth - 1))));
    return Combinators.combine(Arbitraries.of("a", "b", "c"), Arbitraries.of("", " id=\"1\"", " k=\"v\""),
        child.list().ofMaxSize(3))
                      .as((name, attribute, children) -> "<" + name + attribute + ">" + String.join("", children) + "</"
                          + name + ">");
  }
}
