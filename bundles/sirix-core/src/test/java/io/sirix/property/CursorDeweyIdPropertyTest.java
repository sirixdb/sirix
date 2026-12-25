/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.property;

import io.brackit.query.atomic.QNm;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.DeweyIdDocuments;
import io.sirix.access.trx.node.HashType;
import io.sirix.access.trx.node.json.objectvalue.StringValue;
import io.sirix.api.Database;
import io.sirix.api.NodeCursor;
import io.sirix.api.NodeReadOnlyTrx;
import io.sirix.api.NodeTrx;
import io.sirix.api.ResourceSession;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.cache.FrameSlotAllocator;
import io.sirix.io.StorageType;
import io.sirix.node.NodeKind;
import io.sirix.node.SirixDeweyID;
import io.sirix.node.immutable.json.ImmutableBooleanNode;
import io.sirix.node.immutable.json.ImmutableNumberNode;
import io.sirix.node.interfaces.StructNode;
import io.sirix.node.interfaces.ValueNode;
import io.sirix.node.interfaces.immutable.ImmutableNameNode;
import io.sirix.node.interfaces.immutable.ImmutableNode;
import io.sirix.node.interfaces.immutable.ImmutableStructNode;
import io.sirix.node.interfaces.immutable.ImmutableValueNode;
import io.sirix.node.json.ObjectNamedBooleanNode;
import io.sirix.node.json.ObjectNamedNumberNode;
import io.sirix.settings.StringCompressionType;
import io.sirix.settings.VersioningType;
import io.sirix.utils.FSSTCompressor;
import io.sirix.spec.Verifies;
import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.Combinators;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static io.sirix.access.trx.node.DeweyIdDocuments.RESOURCE;
import static io.sirix.access.trx.node.DeweyIdDocuments.assertEveryCursorPositionHasItsStoredDeweyId;
import static io.sirix.access.trx.node.DeweyIdDocuments.beginWriter;
import static io.sirix.access.trx.node.DeweyIdDocuments.cursor;
import static io.sirix.access.trx.node.DeweyIdDocuments.storedDeweyId;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * JAPI-114 clauses 1 and 2 for both models: whatever sequence of edits, moves, commits, rollbacks,
 * reverts and truncations a writer performs, the DeweyID of its cursor is the stored one after each
 * step, every node taken from the cursor on the way stays as it was, and every revision keeps its
 * DeweyIDs. The model is what the getters of the cursor returned when a node was taken, and the
 * DeweyIDs of each revision when it was committed. Page frames are wiped when they are released, so
 * a DeweyID read from a page the transaction no longer holds is not right by chance.
 */
@Verifies("JAPI-114")
class CursorDeweyIdPropertyTest {

  private enum Edit {
    VALUE, NAME, CONTAINER, SCALAR, SECOND_SCALAR, NAMED, NAMESPACE, MOVE_SUBTREE, REMOVE, COMMIT, ROLLBACK, REVERT, TRUNCATE
  }

  /** An edit at the node a random number selects, with a second one for its size or its target. */
  private record Step(Edit edit, int node, int argument) {
  }

  private record Store(VersioningType versioning, int restoreWindow, HashType hashType,
      StringCompressionType compression) {
  }

  /** What the cursor said about a node when the node was taken. */
  private record State(long nodeKey, NodeKind kind, SirixDeweyID deweyId, long parent, long leftSibling,
      long rightSibling, long firstChild, int nameKey, Object value) {
  }

  private record Taken(ImmutableNode node, State state) {
  }

  @Property(tries = 60)
  void xmlCursorsAndNodesHaveTheirDeweyIdsAfterEveryEdit(@ForAll("stores") final Store store,
      @ForAll("steps") final List<Step> steps) {
    check(DeweyIdDocuments.XML, store, steps);
  }

  @Property(tries = 60)
  void jsonCursorsAndNodesHaveTheirDeweyIdsAfterEveryEdit(@ForAll("stores") final Store store,
      @ForAll("steps") final List<Step> steps) {
    check(DeweyIdDocuments.JSON, store, steps);
  }

  private static void check(final DeweyIdDocuments document, final Store store, final List<Step> steps) {
    final Path directory = temporaryDirectory();
    final List<Taken> taken = new ArrayList<>();
    final Map<Integer, Map<Long, SirixDeweyID>> revisions = new HashMap<>();
    FrameSlotAllocator.setPoisonOnReleaseForTesting(true);
    try {
      try (final Database<?> database = document.open(directory)) {
        database.createResource(ResourceConfiguration.newBuilder(RESOURCE)
                                                     .storageType(StorageType.FILE_CHANNEL)
                                                     .versioningApproach(store.versioning())
                                                     .maxNumberOfRevisionsToRestore(store.restoreWindow())
                                                     .hashType(store.hashType())
                                                     .stringCompressionType(store.compression())
                                                     .useDeweyIDs(true)
                                                     .build());
        try (final ResourceSession<?, ?> session = database.beginResourceSession(RESOURCE)) {
          edit(document, session, steps, taken, revisions);
          assertKept(taken);
          assertRevisions(session, revisions);
        }
      }
      try (final Database<?> database = reopen(document, directory);
          final ResourceSession<?, ?> session = database.beginResourceSession(RESOURCE)) {
        assertRevisions(session, revisions);
      }
      assertKept(taken);
    } finally {
      FrameSlotAllocator.setPoisonOnReleaseForTesting(false);
      discard(directory);
    }
  }

  private static void edit(final DeweyIdDocuments document, final ResourceSession<?, ?> session, final List<Step> steps,
      final List<Taken> taken, final Map<Integer, Map<Long, SirixDeweyID>> revisions) {
    NodeTrx writer = beginWriter(session);
    try {
      document.insert(writer, 3);
      if (writer instanceof JsonNodeTrx json) {
        insertSimilarStrings(json);
      }
      commit(session, writer, revisions);
      for (final Step step : steps) {
        moveToAny(writer, step.node());
        taken.add(take(writer));
        switch (step.edit()) {
          case COMMIT -> commit(session, writer, revisions);
          case ROLLBACK -> writer.rollback();
          case REVERT -> {
            writer.rollback();
            writer.revertTo(1 + step.argument() % session.getMostRecentRevisionNumber());
          }
          case TRUNCATE -> {
            final int revision = 1 + step.argument() % session.getMostRecentRevisionNumber();
            writer.rollback();
            writer.truncateTo(revision);
            revisions.keySet().removeIf(removed -> removed > revision);
            assertKept(taken);
            writer.close();
            writer = beginWriter(session);
          }
          default -> {
            if (writer instanceof XmlNodeTrx xml) {
              applyXml(xml, step);
            } else {
              applyJson((JsonNodeTrx) writer, step);
            }
          }
        }
        assertEquals(storedDeweyId(writer, cursor(writer).getNodeKey()), writer.getDeweyID(), "after " + step);
        taken.add(take(writer));
      }
      assertEveryCursorPositionHasItsStoredDeweyId(writer);
      assertKept(taken);
      commit(session, writer, revisions);
      assertKept(taken);
      writer.close();
    } catch (final RuntimeException | Error failure) {
      try {
        writer.rollback();
        writer.close();
      } catch (final RuntimeException suppressed) {
        failure.addSuppressed(suppressed);
      }
      throw failure;
    }
  }

  private static void commit(final ResourceSession<?, ?> session, final NodeTrx writer,
      final Map<Integer, Map<Long, SirixDeweyID>> revisions) {
    final Map<Long, SirixDeweyID> stored = storedDeweyIds(writer);
    writer.commit();
    revisions.put(session.getMostRecentRevisionNumber(), stored);
    assertEquals(stored, storedDeweyIds(writer), "a commit must not change a DeweyID");
  }

  private static Map<Long, SirixDeweyID> storedDeweyIds(final NodeReadOnlyTrx transaction) {
    final Map<Long, SirixDeweyID> stored = new HashMap<>();
    final NodeCursor cursor = cursor(transaction);
    final long position = cursor.getNodeKey();
    for (long key = 0; key <= transaction.getMaxNodeKey(); key++) {
      if (cursor.moveTo(key)) {
        stored.put(key, storedDeweyId(transaction, key));
      }
    }
    assertTrue(cursor.moveTo(position));
    return stored;
  }

  private static void assertRevisions(final ResourceSession<?, ?> session,
      final Map<Integer, Map<Long, SirixDeweyID>> revisions) {
    revisions.forEach((revision, expected) -> {
      try (final NodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx(revision)) {
        assertEveryCursorPositionHasItsStoredDeweyId(reader);
        assertEquals(expected, storedDeweyIds(reader), "revision " + revision);
      }
    });
  }

  private static Taken take(final NodeReadOnlyTrx transaction) {
    final NodeCursor cursor = cursor(transaction);
    final long key = cursor.getNodeKey();
    final NodeKind kind = cursor.getKind();
    final State state;
    if (transaction instanceof XmlNodeReadOnlyTrx xml) {
      final boolean structural = xml.isStructuralNode();
      final boolean value = isXmlValue(kind);
      final boolean name = kind == NodeKind.ELEMENT || kind == NodeKind.ATTRIBUTE || kind == NodeKind.NAMESPACE
          || kind == NodeKind.PROCESSING_INSTRUCTION;
      state = new State(key, kind, storedDeweyId(xml, key), xml.getParentKey(), structural
          ? xml.getLeftSiblingKey()
          : 0,
          structural
              ? xml.getRightSiblingKey()
              : 0,
          structural
              ? xml.getFirstChildKey()
              : 0,
          name
              ? xml.getLocalNameKey()
              : 0,
          value
              ? xml.getValue()
              : null);
    } else {
      final JsonNodeReadOnlyTrx json = (JsonNodeReadOnlyTrx) transaction;
      final Object value = switch (kind) {
        case STRING_VALUE, OBJECT_NAMED_STRING -> json.getValue();
        case NUMBER_VALUE, OBJECT_NAMED_NUMBER -> json.getNumberValue();
        case BOOLEAN_VALUE, OBJECT_NAMED_BOOLEAN -> json.getBooleanValue();
        default -> null;
      };
      state = new State(key, kind, storedDeweyId(json, key), json.getParentKey(), json.getLeftSiblingKey(),
          json.getRightSiblingKey(), json.getFirstChildKey(), kind.playsObjectKeyRole()
              ? json.getNameKey()
              : 0,
          value);
    }
    return new Taken(cursor.getNode(), state);
  }

  /** The same facts, read from the node alone. */
  private static State stateOf(final ImmutableNode node) {
    final Object value = switch (node) {
      case ImmutableNumberNode number -> number.getValue();
      case ObjectNamedNumberNode number -> number.getValue();
      case ImmutableBooleanNode bool -> bool.getValue();
      case ObjectNamedBooleanNode bool -> bool.getValue();
      case ImmutableValueNode text -> text.getValue();
      case ValueNode text -> text.getValue();
      default -> null;
    };
    final int nameKey = node instanceof ImmutableNameNode name
        ? name.getLocalNameKey()
        : 0;
    return switch (node) {
      case ImmutableStructNode struct ->
        new State(node.getNodeKey(), node.getKind(), node.getDeweyID(), node.getParentKey(), struct.getLeftSiblingKey(),
            struct.getRightSiblingKey(), struct.getFirstChildKey(), nameKey, value);
      case StructNode struct -> new State(node.getNodeKey(), node.getKind(), node.getDeweyID(), node.getParentKey(),
          struct.getLeftSiblingKey(), struct.getRightSiblingKey(), struct.getFirstChildKey(), nameKey, value);
      default ->
        new State(node.getNodeKey(), node.getKind(), node.getDeweyID(), node.getParentKey(), 0, 0, 0, nameKey, value);
    };
  }

  private static void assertKept(final List<Taken> taken) {
    for (int i = 0; i < taken.size(); i++) {
      assertEquals(taken.get(i).state(), stateOf(taken.get(i).node()), "the node taken as number " + i);
    }
  }

  private static boolean isXmlValue(final NodeKind kind) {
    return kind == NodeKind.TEXT || kind == NodeKind.COMMENT || kind == NodeKind.ATTRIBUTE
        || kind == NodeKind.PROCESSING_INSTRUCTION;
  }

  private static void applyXml(final XmlNodeTrx writer, final Step step) {
    final NodeKind kind = writer.getKind();
    final String value = text(step);
    if (step.edit() == Edit.VALUE) {
      if (isXmlValue(kind)) {
        writer.setValue(value);
      }
      return;
    }
    if (step.edit() == Edit.REMOVE) {
      if (kind == NodeKind.COMMENT || kind == NodeKind.PROCESSING_INSTRUCTION) {
        writer.remove();
      }
      return;
    }
    if (kind != NodeKind.ELEMENT) {
      return;
    }
    switch (step.edit()) {
      case NAME -> writer.setName(new QNm("name" + step.argument()));
      case CONTAINER -> writer.insertElementAsFirstChild(new QNm("new"));
      case SCALAR -> writer.insertTextAsFirstChild(value);
      case SECOND_SCALAR -> writer.insertCommentAsFirstChild(value);
      case NAMED -> writer.insertAttribute(new QNm("a" + writer.getMaxNodeKey()), value);
      case NAMESPACE -> writer.insertNamespace(new QNm("urn:" + step.argument(), "n" + writer.getMaxNodeKey(), ""));
      case MOVE_SUBTREE -> {
        final long moved = writer.getNodeKey();
        if (selectNewParent(writer, step.argument(), NodeKind.ELEMENT)) {
          writer.moveSubtreeToFirstChild(moved);
        }
      }
      default -> throw new AssertionError(step);
    }
  }

  private static void applyJson(final JsonNodeTrx writer, final Step step) {
    final NodeKind kind = writer.getKind();
    final String value = text(step);
    switch (step.edit()) {
      case VALUE -> {
        switch (kind) {
          case STRING_VALUE, OBJECT_NAMED_STRING -> writer.setStringValue(value);
          case NUMBER_VALUE, OBJECT_NAMED_NUMBER -> writer.setNumberValue(step.argument() * 1_000_003L);
          case BOOLEAN_VALUE, OBJECT_NAMED_BOOLEAN -> writer.setBooleanValue(step.argument() % 2 == 0);
          default -> {
          }
        }
      }
      case NAME -> {
        if (kind.playsObjectKeyRole()) {
          writer.setObjectKeyName("name" + writer.getNodeKey() + "-" + step.argument());
        }
      }
      case CONTAINER -> {
        if (writer.isArray()) {
          writer.insertObjectAsFirstChild();
        }
      }
      case SCALAR -> {
        if (writer.isArray()) {
          writer.insertStringValueAsFirstChild(value);
        }
      }
      case SECOND_SCALAR -> {
        if (writer.isArray()) {
          writer.insertNumberValueAsFirstChild(step.argument());
        }
      }
      case NAMED, NAMESPACE -> {
        if (writer.isObject()) {
          writer.insertObjectRecordAsFirstChild("a" + writer.getMaxNodeKey(), new StringValue(value));
        }
      }
      case MOVE_SUBTREE -> {
        final long moved = writer.getNodeKey();
        if (kind != NodeKind.JSON_DOCUMENT && !kind.playsObjectKeyRole()
            && selectNewParent(writer, step.argument(), NodeKind.ARRAY)) {
          writer.moveSubtreeToFirstChild(moved);
        }
      }
      case REMOVE -> {
        if (kind == NodeKind.STRING_VALUE || kind == NodeKind.OBJECT_NAMED_NULL
            || kind == NodeKind.OBJECT_NAMED_OBJECT) {
          writer.remove();
        }
      }
      default -> throw new AssertionError(step);
    }
  }

  /** Moves to a node of the kind that can take the subtree at the cursor, or stays at the subtree. */
  private static boolean selectNewParent(final NodeTrx writer, final int target, final NodeKind kind) {
    final NodeCursor cursor = cursor(writer);
    final long moved = cursor.getNodeKey();
    final SirixDeweyID root = storedDeweyId(writer, moved);
    final boolean topLevel = cursor.getParentKey() == 0;
    // Spread the few sizes over the whole document.
    moveToAny(writer, target * 7919);
    if (!topLevel && cursor.getKind() == kind && firstChildKey(writer) != moved
        && !root.isAncestorOrSelfOf(storedDeweyId(writer, cursor.getNodeKey()))) {
      return true;
    }
    assertTrue(cursor.moveTo(moved));
    return false;
  }

  private static long firstChildKey(final NodeTrx writer) {
    return writer instanceof XmlNodeTrx xml
        ? xml.getFirstChildKey()
        : ((JsonNodeTrx) writer).getFirstChildKey();
  }

  /** Moves to the node a number selects, or to the next one that still exists. */
  private static void moveToAny(final NodeTrx writer, final int number) {
    final long keys = writer.getMaxNodeKey() + 1;
    long key = number % keys;
    while (!cursor(writer).moveTo(key)) {
      key = (key + 1) % keys;
    }
  }

  /** As many as a page needs before a commit compresses its strings, in the outermost array. */
  private static void insertSimilarStrings(final JsonNodeTrx writer) {
    for (int i = 0; i < 2 * FSSTCompressor.MIN_SAMPLES_FOR_TABLE; i++) {
      assertTrue(writer.moveToDocumentRoot() && writer.moveToFirstChild());
      writer.insertStringValueAsFirstChild("similar text number " + i + " of a page that is compressed");
    }
  }

  /** Similar to the texts the document starts with. */
  private static String text(final Step step) {
    return ("similar text number " + step.node() + ' ').repeat(step.argument() / 20 + 1).substring(0, step.argument());
  }

  @Provide
  Arbitrary<Store> stores() {
    return Combinators.combine(Arbitraries.of(VersioningType.class), Arbitraries.of(1, 3, 8),
        Arbitraries.of(HashType.class), Arbitraries.of(StringCompressionType.class)).as(Store::new);
  }

  @Provide
  Arbitrary<List<Step>> steps() {
    return Combinators.combine(Arbitraries.of(Edit.class), Arbitraries.integers().between(0, 10_000),
        Arbitraries.of(1, 2, 7, 40, 130, 900)).as(Step::new).list().ofMinSize(1).ofMaxSize(30);
  }

  private static Database<?> reopen(final DeweyIdDocuments document, final Path directory) {
    return document == DeweyIdDocuments.XML
        ? Databases.openXmlDatabase(directory)
        : Databases.openJsonDatabase(directory);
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
      return Files.createTempDirectory("cursor-dewey-id").resolve("database");
    } catch (final IOException e) {
      throw new UncheckedIOException(e);
    }
  }
}
