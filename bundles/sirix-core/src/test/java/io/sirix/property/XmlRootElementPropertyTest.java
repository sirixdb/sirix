package io.sirix.property;

import io.brackit.query.atomic.QNm;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.HashType;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.index.IndexType;
import io.sirix.node.NodeKind;
import io.sirix.node.interfaces.DataRecord;
import io.sirix.service.xml.shredder.XmlShredder;
import io.sirix.spec.Verifies;
import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;
import net.jqwik.api.constraints.Size;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.function.LongFunction;

import static io.sirix.access.node.xml.XmlSubtreeDescription.describe;
import static io.sirix.access.trx.node.RollingHashOracle.assertStoredHashesEqualFullRehash;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * JAPI-304 for random scripts over the children of a document node. The reference is a list of the
 * expected children: an operation that brings an element succeeds exactly when the list would hold
 * at most one element afterwards, and a refused one changes nothing. After every step the stored
 * document equals the list, with the node keys of the nodes no step touched, and after the commit
 * every stored hash equals a full rehash.
 */
class XmlRootElementPropertyTest {

  private enum Operation {
    IMPORT_FIRST, IMPORT_LEFT, IMPORT_RIGHT, IMPORT_REPLACE, COPY_FIRST, COPY_LEFT, COPY_RIGHT, COPY_REPLACE, COMMENT, INSTRUCTION, REMOVE
  }

  /** One step: an operation at one of the document's children, taken modulo their number. */
  private record Step(Operation operation, int target) {
  }

  /** What the document node's child must be. */
  private record Child(long key, NodeKind kind) {
  }

  @Property(tries = 60)
  @Verifies("JAPI-304")
  void aDocumentNeverHoldsTwoRootElements(@ForAll("scripts") @Size(min = 1, max = 24) final List<Step> script) {
    final Path directory = temporaryDirectory();
    try {
      Databases.createXmlDatabase(new DatabaseConfiguration(directory));
      try (final var database = Databases.openXmlDatabase(directory)) {
        for (final String resource : new String[] {"target", "source"}) {
          database.createResource(ResourceConfiguration.newBuilder(resource).hashType(HashType.ROLLING).build());
        }
        try (final XmlResourceSession source = database.beginResourceSession("source");
            final XmlResourceSession target = database.beginResourceSession("target")) {
          try (final XmlNodeTrx writer = source.beginNodeTrx()) {
            writer.insertSubtreeAsFirstChild(XmlShredder.createStringReader("<s><t/>x</s>"), XmlNodeTrx.Commit.No);
            writer.commit();
          }
          run(source, target, script);
        }
      }
    } finally {
      discard(directory);
    }
  }

  private static void run(final XmlResourceSession source, final XmlResourceSession target, final List<Step> script) {
    List<Child> model = new ArrayList<>();
    try (final XmlNodeReadOnlyTrx content = source.beginNodeReadOnlyTrx()) {
      for (final Step step : script) {
        // A failed import leaves its transaction to be rolled back, so every step has its own.
        try (final XmlNodeTrx writer = target.beginNodeTrx()) {
          assertTrue(content.moveToDocumentRoot());
          assertTrue(content.moveToFirstChild());
          final List<Child> expected = apply(writer, content, step, model);
          if (expected == null) {
            assertEquals(model, children(writer), "a refused step changes nothing: " + step);
            writer.rollback();
          } else {
            assertEquals(expected, children(writer), step.toString());
            writer.commit();
            model = expected;
          }
        }
        assertCommitted(target, model);
      }
    }
  }

  private static void assertCommitted(final XmlResourceSession session, final List<Child> model) {
    try (final XmlNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx()) {
      assertEquals(model, children(reader));
      for (final Child child : model) {
        if (child.kind() == NodeKind.ELEMENT) {
          assertEquals(3, describe(reader, child.key()).size(), "the element with its two children");
        }
      }
      if (!model.isEmpty()) {
        // The document node of an empty document is not compared: it holds no hash before the first node.
        final LongFunction<DataRecord> records =
            key -> reader.getStorageEngineReader().getRecord(key, IndexType.DOCUMENT, -1);
        assertStoredHashesEqualFullRehash(records, "after the step");
      }
    }
  }

  /**
   * Runs a step.
   *
   * @return the children the document must have, or {@code null} if the step was refused as expected
   */
  private static List<Child> apply(final XmlNodeTrx writer, final XmlNodeReadOnlyTrx content, final Step step,
      final List<Child> model) {
    final boolean empty = model.isEmpty();
    final int place = empty
        ? 0
        : step.target() % model.size();
    assertTrue(writer.moveToDocumentRoot());
    if (!empty) {
      assertTrue(writer.moveTo(model.get(place).key()));
    }
    final List<Child> after = new ArrayList<>(model);
    switch (step.operation()) {
      case COMMENT -> {
        final long key = empty
            ? writer.insertCommentAsFirstChild("c").getNodeKey()
            : writer.insertCommentAsLeftSibling("c").getNodeKey();
        after.add(place, new Child(key, NodeKind.COMMENT));
        return after;
      }
      case INSTRUCTION -> {
        final long key = empty
            ? writer.insertPIAsFirstChild("p", "d").getNodeKey()
            : writer.insertPIAsRightSibling("p", "d").getNodeKey();
        after.add(empty
            ? 0
            : place + 1, new Child(key, NodeKind.PROCESSING_INSTRUCTION));
        return after;
      }
      case REMOVE -> {
        if (!empty) {
          writer.remove();
          after.remove(place);
        }
        return after;
      }
      default -> {
        return applyElement(writer, content, step.operation(), place, model, after);
      }
    }
  }

  private static List<Child> applyElement(final XmlNodeTrx writer, final XmlNodeReadOnlyTrx content,
      final Operation operation, final int place, final List<Child> model, final List<Child> after) {
    final boolean replace = operation == Operation.IMPORT_REPLACE || operation == Operation.COPY_REPLACE;
    if (model.isEmpty() && replace) {
      return after;
    }
    final boolean first = operation == Operation.IMPORT_FIRST || operation == Operation.COPY_FIRST;
    if (first) {
      assertTrue(writer.moveToDocumentRoot());
    }
    if (replace) {
      after.remove(place);
    }
    // Beside the document node of an empty document there is no place for an element.
    final boolean refused =
        after.stream().anyMatch(child -> child.kind() == NodeKind.ELEMENT) || model.isEmpty() && !first;
    final Runnable insertion = () -> insert(writer, content, operation);
    if (refused) {
      assertThrows(IllegalStateException.class, insertion::run, operation::toString);
      return null;
    }
    insertion.run();
    final int newPlace = switch (operation) {
      case IMPORT_FIRST, COPY_FIRST -> 0;
      case IMPORT_RIGHT, COPY_RIGHT -> place + 1;
      default -> place;
    };
    final long key = children(writer).get(newPlace).key();
    after.add(newPlace, new Child(key, NodeKind.ELEMENT));
    return after;
  }

  private static void insert(final XmlNodeTrx writer, final XmlNodeReadOnlyTrx content, final Operation operation) {
    final var reader = XmlShredder.createStringReader("<s><t/>x</s>");
    switch (operation) {
      case IMPORT_FIRST -> writer.insertSubtreeAsFirstChild(reader, XmlNodeTrx.Commit.No);
      case IMPORT_LEFT -> writer.insertSubtreeAsLeftSibling(reader, XmlNodeTrx.Commit.No);
      case IMPORT_RIGHT -> writer.insertSubtreeAsRightSibling(reader, XmlNodeTrx.Commit.No);
      case IMPORT_REPLACE -> writer.replaceNode(reader);
      case COPY_FIRST -> writer.copySubtreeAsFirstChild(content);
      case COPY_LEFT -> writer.copySubtreeAsLeftSibling(content);
      case COPY_RIGHT -> writer.copySubtreeAsRightSibling(content);
      case COPY_REPLACE -> writer.replaceNode(content);
      default -> throw new AssertionError(operation);
    }
  }

  private static List<Child> children(final XmlNodeReadOnlyTrx rtx) {
    final List<Child> children = new ArrayList<>();
    assertTrue(rtx.moveToDocumentRoot());
    for (boolean child = rtx.moveToFirstChild(); child; child = rtx.moveToRightSibling()) {
      if (rtx.isElement()) {
        assertEquals(new QNm("s"), rtx.getName());
      }
      children.add(new Child(rtx.getNodeKey(), rtx.getKind()));
    }
    return children;
  }

  @Provide
  Arbitrary<List<Step>> scripts() {
    return Arbitraries.of(Operation.class)
                      .flatMap(
                          operation -> Arbitraries.integers().between(0, 7).map(target -> new Step(operation, target)))
                      .list();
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
      return Files.createTempDirectory("xml-root-property").resolve("database");
    } catch (final IOException e) {
      throw new UncheckedIOException(e);
    }
  }
}
