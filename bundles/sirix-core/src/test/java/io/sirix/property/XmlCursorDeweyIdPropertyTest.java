/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.property;

import io.brackit.query.atomic.QNm;
import io.sirix.access.Databases;
import io.sirix.access.trx.node.DeweyIdDocuments;
import io.sirix.api.Database;
import io.sirix.api.ResourceSession;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.node.NodeKind;
import io.sirix.node.SirixDeweyID;
import io.sirix.node.interfaces.immutable.ImmutableNode;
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
import java.util.List;

import static io.sirix.access.trx.node.DeweyIdDocuments.assertEveryCursorPositionHasItsStoredDeweyId;
import static io.sirix.access.trx.node.DeweyIdDocuments.storedDeweyId;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * JAPI-114 clauses 1 and 2: whatever sequence of edits, moves and commits a writer performs, the
 * DeweyID of its cursor is the stored one after each step, and every node taken from the cursor on
 * the way keeps the DeweyID it had.
 */
@Verifies("JAPI-114")
class XmlCursorDeweyIdPropertyTest {

  private enum Edit {
    VALUE, NAME, ELEMENT, TEXT, COMMENT, ATTRIBUTE, MOVE_SUBTREE, REMOVE, COMMIT
  }

  /** An edit at the node a random number selects, with a second one for its size or its target. */
  private record Step(Edit edit, int node, int argument) {
  }

  private record Taken(ImmutableNode node, SirixDeweyID deweyId) {
  }

  @Property(tries = 60)
  void theCursorHasTheStoredDeweyIdAfterEveryEdit(@ForAll("steps") final List<Step> steps) {
    final Path directory = temporaryDirectory();
    final List<Taken> taken = new ArrayList<>();
    try {
      try (final Database<?> database = DeweyIdDocuments.XML.open(directory);
          final ResourceSession<?, ?> session = DeweyIdDocuments.createResource(database, true)) {
        final int nodes;
        try (final XmlNodeTrx writer = (XmlNodeTrx) DeweyIdDocuments.beginWriter(session)) {
          DeweyIdDocuments.XML.insert(writer, 3);
          boolean committed = false;
          for (final Step step : steps) {
            // XML renumbers a moved subtree through the storage engine its transaction began with,
            // which a commit replaces. The move after a commit fails for that reason, not for this one.
            if (committed && step.edit() == Edit.MOVE_SUBTREE) {
              continue;
            }
            committed |= step.edit() == Edit.COMMIT;
            moveToAny(writer, step.node());
            taken.add(new Taken(writer.getNode(), storedDeweyId(writer, writer.getNodeKey())));
            apply(writer, step);
            assertEquals(storedDeweyId(writer, writer.getNodeKey()), writer.getDeweyID(), "after " + step);
          }
          nodes = assertEveryCursorPositionHasItsStoredDeweyId(writer);
          assertKept(taken);
          writer.commit();
        }
        try (final XmlNodeReadOnlyTrx reader = (XmlNodeReadOnlyTrx) session.beginNodeReadOnlyTrx()) {
          assertEquals(nodes, assertEveryCursorPositionHasItsStoredDeweyId(reader));
        }
      }
      assertKept(taken);
    } finally {
      discard(directory);
    }
  }

  private static void assertKept(final List<Taken> taken) {
    for (final Taken node : taken) {
      assertEquals(node.deweyId(), node.node().getDeweyID(), "node " + node.node().getNodeKey());
    }
  }

  private static void apply(final XmlNodeTrx writer, final Step step) {
    final NodeKind kind = writer.getKind();
    final String value = "v".repeat(step.argument());
    switch (step.edit()) {
      case VALUE -> {
        if (kind == NodeKind.TEXT || kind == NodeKind.COMMENT || kind == NodeKind.ATTRIBUTE
            || kind == NodeKind.PROCESSING_INSTRUCTION) {
          writer.setValue(value);
        }
      }
      case NAME -> {
        if (kind == NodeKind.ELEMENT) {
          writer.setName(new QNm("name" + step.argument()));
        }
      }
      case ELEMENT -> {
        if (kind == NodeKind.ELEMENT) {
          writer.insertElementAsFirstChild(new QNm("new"));
        }
      }
      case TEXT -> {
        if (kind == NodeKind.ELEMENT) {
          writer.insertTextAsFirstChild(value);
        }
      }
      case COMMENT -> {
        if (kind == NodeKind.ELEMENT) {
          writer.insertCommentAsFirstChild(value);
        }
      }
      case ATTRIBUTE -> {
        if (kind == NodeKind.ELEMENT) {
          writer.insertAttribute(new QNm("a" + writer.getMaxNodeKey()), value);
        }
      }
      case MOVE_SUBTREE -> moveSubtree(writer, step.argument());
      case REMOVE -> {
        if (kind == NodeKind.COMMENT || kind == NodeKind.PROCESSING_INSTRUCTION) {
          writer.remove();
        }
      }
      case COMMIT -> writer.commit();
    }
  }

  /** Moves the subtree at the cursor below another element that is not part of it. */
  private static void moveSubtree(final XmlNodeTrx writer, final int target) {
    final long moved = writer.getNodeKey();
    if (writer.getKind() != NodeKind.ELEMENT || !writer.hasParent() || !writer.moveToParent()
        || writer.getKind() == NodeKind.XML_DOCUMENT) {
      assertTrue(writer.moveTo(moved));
      return;
    }
    final SirixDeweyID root = storedDeweyId(writer, moved);
    // Spread the few sizes over the whole document.
    moveToAny(writer, target * 7919);
    if (writer.getKind() != NodeKind.ELEMENT || writer.getFirstChildKey() == moved
        || root.isAncestorOrSelfOf(storedDeweyId(writer, writer.getNodeKey()))) {
      assertTrue(writer.moveTo(moved));
      return;
    }
    writer.moveSubtreeToFirstChild(moved);
  }

  /** Moves to the node a number selects, or to the next one that still exists. */
  private static void moveToAny(final XmlNodeTrx writer, final int number) {
    final long keys = writer.getMaxNodeKey() + 1;
    long key = number % keys;
    while (!writer.moveTo(key)) {
      key = (key + 1) % keys;
    }
  }

  @Provide
  Arbitrary<List<Step>> steps() {
    return Combinators.combine(Arbitraries.of(Edit.class), Arbitraries.integers().between(0, 10_000),
        Arbitraries.of(1, 2, 7, 40, 130, 900)).as(Step::new).list().ofMinSize(1).ofMaxSize(30);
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
      return Files.createTempDirectory("xml-cursor-dewey-id").resolve("database");
    } catch (final IOException e) {
      throw new UncheckedIOException(e);
    }
  }
}
