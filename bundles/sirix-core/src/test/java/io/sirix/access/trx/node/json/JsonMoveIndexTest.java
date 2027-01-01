package io.sirix.access.trx.node.json;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.axis.DescendantAxis;
import io.sirix.node.NodeKind;
import io.sirix.service.InsertPosition;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.spec.Verifies;
import it.unimi.dsi.fastutil.longs.LongArrayList;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.file.Path;
import java.util.Random;

import static org.junit.jupiter.api.Assertions.assertTrue;

/** JAPI-313: after a move the NAME, PATH and CAS index hold what a scan of the document finds. */
@Verifies("JAPI-313")
final class JsonMoveIndexTest {

  private static final String RESOURCE = "resource";
  private static final long DOCUMENT = 0;

  @TempDir
  Path temporary;

  private Database<JsonResourceSession> database;
  private JsonResourceSession session;

  @BeforeEach
  void createResource() {
    final Path directory = temporary.resolve("database");
    Databases.createJsonDatabase(new DatabaseConfiguration(directory));
    database = Databases.openJsonDatabase(directory);
    database.createResource(ResourceConfiguration.newBuilder(RESOURCE).buildPathSummary(true).build());
    session = database.beginResourceSession(RESOURCE);
  }

  @AfterEach
  void close() {
    session.close();
    database.close();
  }

  @ParameterizedTest
  @ValueSource(strings = {"1", "1.5", "\"text\"", "true", "null", "[1,[2]]", "{\"a\":[1],\"b\":\"x\"}"})
  void theRootMovesIntoAnArrayAndIsRemovedThere(final String document) {
    try (final JsonNodeTrx writer = writerOn(document)) {
      final long moved = firstChildOf(writer, DOCUMENT);
      writer.moveTo(DOCUMENT);
      final long array = writer.insertArrayAsFirstChild().getNodeKey();
      writer.moveSubtreeToFirstChild(moved);
      commitAndCheck(writer);

      writer.moveTo(array);
      writer.remove();
      commitAndCheck(writer);
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"1", "1.5", "\"text\"", "true", "null", "[1,[2]]", "{\"a\":[1],\"b\":\"x\"}"})
  void anElementBecomesTheRoot(final String element) {
    try (final JsonNodeTrx writer = writerOn("[7," + element + "]")) {
      final long array = firstChildOf(writer, DOCUMENT);
      writer.moveTo(firstChildOf(writer, array));
      assertTrue(writer.moveToRightSibling());
      final long moved = writer.getNodeKey();
      writer.moveTo(array);
      writer.moveSubtreeToRightSibling(moved);
      commitAndCheck(writer);

      writer.moveTo(array);
      writer.remove();
      commitAndCheck(writer);
    }
  }

  /** Values and containers without a name move anywhere among arrays and the root. */
  @ParameterizedTest
  @ValueSource(longs = {1, 2, 3, 4, 5, 6, 7, 8})
  void anySequenceOfMovesKeepsTheIndexes(final long seed) {
    final Random random = new Random(seed);
    try (final JsonNodeTrx writer =
        writerOn("[1,\"x\",[1,true,[\"x\",1.5]],{\"a\":[1,\"x\"],\"b\":{\"c\":[null,2]}},[],false]")) {
      for (int i = 0; i < 60; i++) {
        moveSomething(writer, random);
        if (random.nextInt(3) == 0) {
          commitAndCheck(writer);
        }
      }
      commitAndCheck(writer);
    }
  }

  private static void moveSomething(final JsonNodeTrx writer, final Random random) {
    final LongArrayList movable = new LongArrayList();
    final LongArrayList containers = new LongArrayList();
    containers.add(DOCUMENT);
    writer.moveTo(DOCUMENT);
    final var axis = new DescendantAxis(writer);
    while (axis.hasNext()) {
      final long key = axis.nextLong();
      if (!writer.getKind().playsObjectKeyRole()) {
        movable.add(key);
      }
      if (writer.getKind() == NodeKind.ARRAY || writer.getKind() == NodeKind.OBJECT_NAMED_ARRAY) {
        containers.add(key);
      }
    }
    final long moved = movable.getLong(random.nextInt(movable.size()));
    final long container = containers.getLong(random.nextInt(containers.size()));
    if (isInside(writer, container, moved)) {
      return;
    }
    writer.moveTo(container);
    if (random.nextBoolean() || !writer.hasFirstChild()) {
      writer.moveSubtreeToFirstChild(moved);
      return;
    }
    writer.moveToFirstChild();
    while (random.nextBoolean() && writer.moveToRightSibling()) {
      // Any child of the container.
    }
    if (writer.getNodeKey() == moved) {
      return;
    }
    if (random.nextBoolean()) {
      writer.moveSubtreeToRightSibling(moved);
    } else {
      writer.moveSubtreeToLeftSibling(moved);
    }
  }

  private static boolean isInside(final JsonNodeTrx writer, final long node, final long ancestor) {
    writer.moveTo(node);
    while (writer.getNodeKey() != ancestor) {
      if (writer.getNodeKey() == DOCUMENT) {
        return false;
      }
      writer.moveToParent();
    }
    return true;
  }

  private JsonNodeTrx writerOn(final String document) {
    final JsonNodeTrx writer = session.beginNodeTrx();
    JsonIdentityIndexOracle.declareNodeIndexes(writer);
    new JsonShredder.Builder(writer, JsonShredder.createStringReader(document), InsertPosition.AS_FIRST_CHILD).build()
                                                                                                              .call();
    commitAndCheck(writer);
    return writer;
  }

  private static long firstChildOf(final JsonNodeTrx writer, final long parent) {
    assertTrue(writer.moveTo(parent));
    assertTrue(writer.moveToFirstChild());
    return writer.getNodeKey();
  }

  private void commitAndCheck(final JsonNodeTrx writer) {
    writer.commit();
    try (final var scanned = session.beginNodeReadOnlyTrx(); final var indexed = session.beginNodeReadOnlyTrx()) {
      JsonIdentityIndexOracle.assertNodeIndexes(scanned, indexed);
    }
  }
}
