/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.diff;

import io.brackit.query.atomic.QNm;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.HashType;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.diff.DiffFactory.DiffOptimized;
import io.sirix.diff.DiffFactory.DiffType;
import io.sirix.service.xml.shredder.XmlShredder;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.function.Consumer;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * QRY-901: the comments and processing instructions beside the root element are compared like any
 * other nodes. With hashes the diff ended at the first top-level node as soon as its subtree was
 * equal, and reported no difference for whatever stood behind it.
 */
@Verifies("QRY-901")
final class XmlTopLevelNodeDiffTest {

  /** The root element is node 1; a leading comment, inserted later, is node 2, the last node 3. */
  private static final long ROOT = 1;

  private static final long BEFORE = 2;

  private static final long BEHIND = 3;

  @TempDir
  Path directory;

  private record Difference(DiffType type, long key) {
  }

  /** What the diff says beyond "equal". */
  private static final class Reported implements DiffObserver {
    private final List<Difference> differences = new ArrayList<>();

    @Override
    public void diffListener(final DiffType diffType, final long newNodeKey, final long oldNodeKey,
        final DiffDepth depth) {
      if (diffType != DiffType.SAME && diffType != DiffType.SAMEHASH) {
        differences.add(new Difference(diffType, diffType == DiffType.DELETED
            ? oldNodeKey
            : newNodeKey));
      }
    }

    @Override
    public void diffDone() {
      // The diff is invoked synchronously.
    }
  }

  static Stream<Arguments> edits() {
    final Consumer<XmlNodeTrx> none = writer -> {
    };
    return Stream.of(Arguments.of("nothing", none, List.of()),
        Arguments.of("a node behind the last one", at(BEHIND, writer -> writer.insertCommentAsRightSibling("new")),
            List.of(new Difference(DiffType.INSERTED, 4))),
        Arguments.of("a node behind the root", at(ROOT, writer -> writer.insertPIAsRightSibling("new", "x")),
            List.of(new Difference(DiffType.INSERTED, 4))),
        Arguments.of("the last node removed", at(BEHIND, XmlNodeTrx::remove),
            List.of(new Difference(DiffType.DELETED, BEHIND))),
        Arguments.of("the last node changed", at(BEHIND, writer -> writer.setValue("new")),
            List.of(new Difference(DiffType.UPDATED, BEHIND))),
        Arguments.of("the root changed behind an equal comment",
            at(ROOT, writer -> writer.insertElementAsFirstChild(new QNm("a"))),
            List.of(new Difference(DiffType.INSERTED, 4))),
        Arguments.of("the first node removed", at(BEFORE, XmlNodeTrx::remove),
            List.of(new Difference(DiffType.DELETED, BEFORE))));
  }

  private static Consumer<XmlNodeTrx> at(final long key, final Consumer<XmlNodeTrx> edit) {
    return writer -> {
      writer.moveTo(key);
      edit.accept(writer);
    };
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("edits")
  void theNodesBesideTheRootElementAreCompared(final String edit, final Consumer<XmlNodeTrx> change,
      final List<Difference> expected) {
    for (final HashType hashes : HashType.values()) {
      final Path path = directory.resolve(hashes.name());
      Databases.createXmlDatabase(new DatabaseConfiguration(path));
      try (final var database = Databases.openXmlDatabase(path)) {
        database.createResource(ResourceConfiguration.newBuilder("resource").hashType(hashes).build());
        try (final XmlResourceSession session = database.beginResourceSession("resource")) {
          try (final XmlNodeTrx writer = session.beginNodeTrx()) {
            writer.insertSubtreeAsFirstChild(XmlShredder.createStringReader("<r/>"), XmlNodeTrx.Commit.No);
            writer.insertCommentAsLeftSibling("before");
            writer.moveTo(ROOT);
            writer.insertCommentAsRightSibling("behind");
            writer.commit();
            change.accept(writer);
            writer.commit();
          }
          for (final boolean full : new boolean[] {true, false}) {
            final Reported reported = new Reported();
            final var builder = new DiffFactory.Builder<XmlNodeReadOnlyTrx, XmlNodeTrx>(session, 2, 1,
                hashes == HashType.NONE
                    ? DiffOptimized.NO
                    : DiffOptimized.HASHED,
                Set.of(reported));
            if (full) {
              DiffFactory.invokeFullXmlDiff(builder);
            } else {
              DiffFactory.invokeStructuralXmlDiff(builder);
            }
            assertEquals(expected, reported.differences, edit + ", " + hashes + ", full=" + full);
          }
        }
      }
    }
  }
}
