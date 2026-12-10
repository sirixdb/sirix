/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.counts;

import io.brackit.query.atomic.QNm;
import io.sirix.access.trx.node.AfterCommitState;
import io.sirix.access.trx.node.json.objectvalue.ArrayValue;
import io.sirix.access.trx.node.json.objectvalue.NumberValue;
import io.sirix.api.Database;
import io.sirix.api.NodeCursor;
import io.sirix.api.NodeReadOnlyTrx;
import io.sirix.api.NodeTrx;
import io.sirix.api.ResourceSession;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.node.NodeKind;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.service.xml.shredder.XmlShredder;
import it.unimi.dsi.fastutil.longs.Long2LongOpenHashMap;
import it.unimi.dsi.fastutil.longs.LongArrayList;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.SplittableRandom;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * TXN-901 (descendant count definition and exactness) as a seeded property test, for JSON and XML,
 * on resources with counts on and {@code hashKind} NONE and ROLLING.
 *
 * <p>
 * Each case generates a random sequence of every mutation kind of TXN-902's table (inserts of
 * leaves, empty containers and fused members, copies, removals, moves, replacements, value and name
 * updates, XML attributes, namespaces and text merges), mixed with streaming imports (TXN-903),
 * explicit commits, auto-commits (a writer with a small {@code maxNodeCount}), rollbacks and
 * reverts. After every operation the writer's view is compared with the oracle
 * ({@link CountOracle}); after the sequence every committed revision is checked through a read-only
 * transaction after a cold reopen, the document and the path summary. The same sequence, replayed
 * with hashing on and off, must hold identical counts in every revision.
 *
 * <p>
 * The generator depends only on the structure it sees, never on a stored count or hash, so the two
 * hash settings receive the same operations. Seeds are fixed so a failure reproduces; the property
 * holds for any seed.
 *
 * <p>
 * Written from {@code spec/TXN-transactions-durability.md} alone, before the implementation
 * (CONV-103); planned at descendant-count step 2 ({@link CountSteps#COUNTS}).
 */
final class DescendantCountExactnessConformanceTest {

  private static final int OPERATIONS = 60;

  private static final long[] SEEDS = {1L, 2L, 3L, 5L, 8L, 13L, 21L, 34L};

  @TempDir
  Path temporary;

  static Stream<Arguments> cases() {
    final List<Arguments> cases = new ArrayList<>();
    for (final CountModel model : CountModel.values()) {
      for (final long seed : SEEDS) {
        cases.add(Arguments.of(model, seed));
      }
    }
    return cases.stream();
  }

  @ParameterizedTest(name = "{0} seed {1}")
  @MethodSource("cases")
  @CountPlanned(step = CountSteps.COUNTS, value = {"TXN-901", "TXN-902", "TXN-903"})
  @DisplayName("TXN-901: random mutation sequences keep every container exact in every view and committed revision")
  void randomSequencesKeepCountsExact(final CountModel model, final long seed) throws Exception {
    final List<Long2LongOpenHashMap> none = run(model, seed, CountModel.Settings.COUNTS_NONE);
    final List<Long2LongOpenHashMap> rolling = run(model, seed, CountModel.Settings.COUNTS_ROLLING);
    assertEquals(none.size(), rolling.size(), "both runs commit the same revisions");
    for (int revision = 0; revision < none.size(); revision++) {
      assertEquals(none.get(revision), rolling.get(revision),
          "TXN-901: the same content holds the same counts with hashing on and off (revision " + (revision + 1) + ")");
    }
  }

  /**
   * Runs the sequence; returns the stored counts of every committed revision, read after cold reopen.
   */
  private List<Long2LongOpenHashMap> run(final CountModel model, final long seed, final CountModel.Settings settings)
      throws Exception {
    CountSeam.requireDiagnostics("TXN-901");
    final Path directory = Files.createDirectories(temporary.resolve(settings.name()));
    final Path database = model.create(directory, settings);
    final SplittableRandom random = new SplittableRandom(seed);
    try (final Database<?> db = model.open(database); final ResourceSession<?, ?> session = model.session(db)) {
      try (final NodeTrx writer = session.beginNodeTrx()) {
        model.importAsFirstChild(writer, model == CountModel.JSON
            ? "{\"a\":[1,{\"b\":[2,3]}],\"c\":{}}"
            : "<r xmlns:p=\"urn:p\" a=\"1\">t<a><b>u</b><!--c--></a><c/></r>");
        writer.commit();
      }
      // Some seeds auto-commit every few modifications, so intermediate revisions are published
      // mid-sequence.
      final int maxNodeCount = (seed & 1) == 0
          ? 7
          : 0;
      final NodeTrx writer = model.writer(session, maxNodeCount, AfterCommitState.KEEP_OPEN);
      try {
        for (int step = 0; step < OPERATIONS; step++) {
          final Long2LongOpenHashMap pathsBefore = CountOracle.expectedPathCounts(writer.getPathSummary());
          CountSeam.resetDiagnostics();
          final String what = step(model, session, writer, random);
          final long[] pathsModified = CountSeam.pathCountModifiedKeys();
          assertEquals(pathsModified.length, CountSeam.pathCountModifications());
          final String context = settings + " seed " + seed + " step " + step + " (" + what + ")";
          model.assertExact(writer, context);
          if (!what.equals("rollback") && !what.startsWith("revert") && !what.equals("streaming import")) {
            DescendantCountMaintenanceConformanceTest.assertModifiedExactlyTheChangedContainers(
                context + ": path summary", pathsBefore, CountOracle.expectedPathCounts(writer.getPathSummary()),
                pathsModified);
          }
        }
        writer.commit();
      } finally {
        writer.close();
      }
    }
    model.assertEveryRevisionExactAfterColdReopen(database, settings + " seed " + seed);
    final List<Long2LongOpenHashMap> revisions = new ArrayList<>();
    try (final Database<?> db = model.open(database); final ResourceSession<?, ?> session = model.session(db)) {
      for (int revision = 1; revision <= session.getMostRecentRevisionNumber(); revision++) {
        try (final NodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx(revision)) {
          revisions.add(model.storedCounts(reader, model.expectedCounts(reader)));
        }
      }
    }
    return revisions;
  }

  /**
   * One random step; returns a label for failure messages.
   */
  private static String step(final CountModel model, final ResourceSession<?, ?> session, final NodeTrx writer,
      final SplittableRandom random) {
    final int choice = random.nextInt(100);
    if (choice < 6) {
      writer.commit();
      return "commit";
    }
    if (choice < 9) {
      writer.rollback();
      return "rollback";
    }
    if (choice < 11 && session.getMostRecentRevisionNumber() >= 2) {
      final int target = 1 + random.nextInt(session.getMostRecentRevisionNumber());
      writer.revertTo(target);
      writer.commit();
      return "revert to " + target;
    }
    final LongArrayList nodes = nodes(writer);
    return model == CountModel.JSON
        ? jsonStep((JsonNodeTrx) writer, session, nodes, random, choice)
        : xmlStep((XmlNodeTrx) writer, session, nodes, random, choice);
  }

  /** Every node reachable through child links below the document root, in preorder. */
  private static LongArrayList nodes(final NodeTrx writer) {
    final NodeCursor cursor = (NodeCursor) writer;
    final LongArrayList keys = new LongArrayList();
    cursor.moveToDocumentRoot();
    while (next(cursor)) {
      if (!(writer instanceof JsonNodeReadOnlyTrx json && json.isFusedSyntheticChild())) {
        keys.add(cursor.getNodeKey());
      }
    }
    cursor.moveToDocumentRoot();
    return keys;
  }

  private static boolean next(final NodeCursor cursor) {
    if (cursor.moveToFirstChild()) {
      return true;
    }
    do {
      if (cursor.moveToRightSibling()) {
        return true;
      }
    } while (cursor.moveToParent());
    return false;
  }

  private static long pick(final LongArrayList keys, final SplittableRandom random) {
    return keys.getLong(random.nextInt(keys.size()));
  }

  private static NodeKind kindAt(final NodeTrx writer, final long key) {
    assertTrue(writer.moveTo(key));
    return (NodeKind) ((NodeCursor) writer).getKind();
  }

  private static boolean objectLike(final NodeKind kind) {
    return kind == NodeKind.OBJECT || kind == NodeKind.OBJECT_NAMED_OBJECT;
  }

  private static boolean arrayLike(final NodeKind kind) {
    return kind == NodeKind.ARRAY || kind == NodeKind.OBJECT_NAMED_ARRAY;
  }

  /** Whether {@code key} lies in the subtree rooted at {@code root} (root included). */
  private static boolean within(final NodeTrx writer, final long key, final long root) {
    assertTrue(writer.moveTo(key));
    final NodeCursor cursor = (NodeCursor) writer;
    do {
      if (cursor.getNodeKey() == root) {
        return true;
      }
    } while (cursor.moveToParent());
    return false;
  }

  private static long parentOf(final NodeTrx writer, final long key) {
    assertTrue(writer.moveTo(key));
    assertTrue(((NodeCursor) writer).moveToParent());
    return writer.getNodeKey();
  }

  private static String jsonStep(final JsonNodeTrx writer, final ResourceSession<?, ?> session,
      final LongArrayList nodes, final SplittableRandom random, final int choice) {
    final LongArrayList objects = new LongArrayList();
    final LongArrayList arrays = new LongArrayList();
    for (final long key : nodes) {
      final NodeKind kind = kindAt(writer, key);
      if (objectLike(kind)) {
        objects.add(key);
      } else if (arrayLike(kind)) {
        arrays.add(key);
      }
    }
    final int name = random.nextInt(1_000_000);
    if (choice < 25 && !arrays.isEmpty()) {
      writer.moveTo(pick(arrays, random));
      switch (random.nextInt(3)) {
        case 0 -> writer.insertNumberValueAsFirstChild(name);
        case 1 -> writer.insertArrayAsFirstChild();
        default -> writer.insertObjectAsFirstChild();
      }
      return "array insert";
    }
    if (choice < 38 && !objects.isEmpty()) {
      writer.moveTo(pick(objects, random));
      writer.insertObjectRecordWithPrimitiveAsFirstChild("k" + name, new NumberValue(name));
      return "fused member insert";
    }
    if (choice < 46 && !arrays.isEmpty()) {
      writer.moveTo(pick(arrays, random));
      writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader("[{\"x\":" + name + ",\"y\":[true,null]},[]]"),
          JsonNodeTrx.Commit.NO);
      return "streaming import";
    }
    if (choice < 54 && nodes.size() > 2) {
      final long victim = nodes.getLong(1 + random.nextInt(nodes.size() - 1));
      writer.moveTo(victim);
      writer.remove();
      return "remove";
    }
    if (choice < 62 && session.getMostRecentRevisionNumber() >= 1 && !arrays.isEmpty()) {
      try (final JsonNodeReadOnlyTrx source = (JsonNodeReadOnlyTrx) session.beginNodeReadOnlyTrx()) {
        final LongArrayList sourceArrays = new LongArrayList();
        source.moveToDocumentRoot();
        while (next(source)) {
          if (arrayLike((NodeKind) source.getKind())) {
            sourceArrays.add(source.getNodeKey());
          }
        }
        if (sourceArrays.isEmpty()) {
          return "copy skipped";
        }
        source.moveTo(pick(sourceArrays, random));
        if (!source.moveToFirstChild()) {
          return "copy skipped";
        }
        writer.moveTo(pick(arrays, random));
        writer.copySubtreeAsFirstChild(source);
        return "copy";
      }
    }
    if (choice < 72 && arrays.size() > 1) {
      final long target = pick(arrays, random);
      final LongArrayList movable = new LongArrayList();
      for (final long key : nodes) {
        if (key != target && arrayLike(kindAt(writer, parentOf(writer, key))) && !within(writer, target, key)) {
          movable.add(key);
        }
      }
      if (movable.isEmpty()) {
        return "move skipped";
      }
      final long moved = pick(movable, random);
      writer.moveTo(target);
      writer.moveSubtreeToFirstChild(moved);
      return "move";
    }
    if (choice < 82) {
      final LongArrayList members = new LongArrayList();
      for (final long key : nodes) {
        final NodeKind kind = kindAt(writer, key);
        if (kind == NodeKind.OBJECT_NAMED_NUMBER || kind == NodeKind.OBJECT_NAMED_ARRAY
            || kind == NodeKind.OBJECT_NAMED_OBJECT) {
          members.add(key);
        }
      }
      if (members.isEmpty()) {
        return "replace skipped";
      }
      writer.moveTo(pick(members, random));
      writer.replaceObjectRecordValue(random.nextBoolean()
          ? new NumberValue(name)
          : ArrayValue.INSTANCE);
      return "replace/type change";
    }
    final LongArrayList numbers = new LongArrayList();
    for (final long key : nodes) {
      if (kindAt(writer, key) == NodeKind.NUMBER_VALUE) {
        numbers.add(key);
      }
    }
    if (numbers.isEmpty()) {
      return "update skipped";
    }
    writer.moveTo(pick(numbers, random));
    writer.setNumberValue(name);
    return "value update";
  }

  private static String xmlStep(final XmlNodeTrx writer, final ResourceSession<?, ?> session, final LongArrayList nodes,
      final SplittableRandom random, final int choice) {
    final LongArrayList elements = new LongArrayList();
    final LongArrayList texts = new LongArrayList();
    for (final long key : nodes) {
      final NodeKind kind = kindAt(writer, key);
      if (kind == NodeKind.ELEMENT) {
        elements.add(key);
      } else if (kind == NodeKind.TEXT) {
        texts.add(key);
      }
    }
    final int name = random.nextInt(1_000_000);
    if (choice < 22 && !elements.isEmpty()) {
      writer.moveTo(pick(elements, random));
      switch (random.nextInt(4)) {
        case 0 -> writer.insertElementAsFirstChild(new QNm("n" + name));
        case 1 -> writer.insertTextAsFirstChild("t" + name);
        case 2 -> writer.insertCommentAsFirstChild("c" + name);
        default -> writer.insertPIAsFirstChild("p" + name, "d");
      }
      return "child insert (texts may merge)";
    }
    if (choice < 30 && !elements.isEmpty()) {
      writer.moveTo(pick(elements, random));
      if (random.nextBoolean()) {
        writer.insertAttribute(new QNm("a" + name), "v");
      } else {
        writer.insertNamespace(new QNm("urn:n" + name, "n" + name, ""));
      }
      return "attribute/namespace insert";
    }
    if (choice < 38 && !elements.isEmpty()) {
      writer.moveTo(pick(elements, random));
      writer.insertSubtreeAsFirstChild(XmlShredder.createStringReader("<i q=\"" + name + "\"><j>z</j><!--k--></i>"),
          XmlNodeTrx.Commit.No);
      return "streaming import";
    }
    if (choice < 50 && nodes.size() > 2) {
      final long victim = nodes.getLong(1 + random.nextInt(nodes.size() - 1));
      writer.moveTo(victim);
      writer.remove();
      return "remove (texts may merge)";
    }
    if (choice < 58 && !texts.isEmpty()) {
      writer.moveTo(pick(texts, random));
      writer.setValue(random.nextInt(4) == 0
          ? ""
          : "v" + name);
      return "text update (empty removes the record)";
    }
    if (choice < 66 && !elements.isEmpty() && session.getMostRecentRevisionNumber() >= 1) {
      try (final XmlNodeReadOnlyTrx source = (XmlNodeReadOnlyTrx) session.beginNodeReadOnlyTrx()) {
        source.moveToDocumentRoot();
        if (!source.moveToFirstChild()) {
          return "copy skipped";
        }
        writer.moveTo(pick(elements, random));
        writer.copySubtreeAsFirstChild(source);
        return "copy";
      }
    }
    if (choice < 80 && elements.size() > 1) {
      final long target = pick(elements, random);
      final LongArrayList movable = new LongArrayList();
      for (final long key : nodes) {
        if (key != target && key != nodes.getLong(0) && !within(writer, target, key)) {
          movable.add(key);
        }
      }
      if (movable.isEmpty()) {
        return "move skipped";
      }
      final long moved = pick(movable, random);
      writer.moveTo(target);
      writer.moveSubtreeToFirstChild(moved);
      return "move (texts may merge on both chains)";
    }
    if (!elements.isEmpty()) {
      writer.moveTo(pick(elements, random));
      if (writer.getAttributeCount() > 0 && random.nextBoolean()) {
        writer.moveToAttribute(0);
        writer.remove();
        return "attribute remove";
      }
      writer.setName(new QNm("r" + name));
      return "name change";
    }
    return "nothing";
  }
}
