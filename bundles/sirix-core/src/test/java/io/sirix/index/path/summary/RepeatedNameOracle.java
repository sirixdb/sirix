package io.sirix.index.path.summary;

import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.axis.DescendantAxis;
import io.sirix.node.NodeKind;
import it.unimi.dsi.fastutil.longs.LongOpenHashSet;

import java.util.Set;
import java.util.TreeSet;

import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * What a walk over all objects of a revision says about its repeated names, beside what the flags
 * say.
 */
final class RepeatedNameOracle {

  private RepeatedNameOracle() {}

  /** The paths of the members whose object has an earlier member of the same name. */
  static Set<String> repeatedPaths(final JsonNodeReadOnlyTrx trx) {
    final Set<String> repeated = new TreeSet<>();
    final LongOpenHashSet objects = new LongOpenHashSet();
    final long cursor = trx.getNodeKey();
    trx.moveToDocumentRoot();
    for (final var axis = new DescendantAxis(trx); axis.hasNext();) {
      final long key = axis.nextLong();
      if (trx.getKind() == NodeKind.OBJECT || trx.getKind() == NodeKind.OBJECT_NAMED_OBJECT) {
        objects.add(key);
      }
    }
    for (final long object : objects) {
      final Set<String> names = new TreeSet<>();
      assertTrue(trx.moveTo(object));
      if (trx.moveToFirstChild()) {
        do {
          final String name = trx.getName().getLocalName();
          if (!names.add(name)) {
            repeated.add(pathOfName(trx));
          }
        } while (trx.moveToRightSibling());
      }
    }
    trx.moveTo(cursor);
    return repeated;
  }

  /** Built from the document alone, without the path summary. */
  private static String pathOfName(final JsonNodeReadOnlyTrx trx) {
    final long member = trx.getNodeKey();
    final StringBuilder path = new StringBuilder("/").append(trx.getName().getLocalName());
    while (trx.moveToParent() && trx.getKind() != NodeKind.JSON_DOCUMENT) {
      if (trx.getKind() == NodeKind.ARRAY || trx.getKind() == NodeKind.OBJECT_NAMED_ARRAY) {
        path.insert(0, "/[]");
      }
      if (trx.getKind().playsObjectKeyRole()) {
        path.insert(0, "/" + trx.getName().getLocalName());
      }
    }
    trx.moveTo(member);
    return path.toString();
  }

  /** The paths with the flag. */
  static Set<String> flaggedPaths(final PathSummaryReader summary) {
    final Set<String> flagged = new TreeSet<>();
    final long cursor = summary.getNodeKey();
    summary.moveToDocumentRoot();
    for (final var axis = new DescendantAxis(summary); axis.hasNext();) {
      final long key = axis.nextLong();
      if (summary.getPathNodeForPathNodeKey(key).isNameRepeated()) {
        assertTrue(summary.moveTo(key));
        flagged.add(summary.getPath().toString());
      }
    }
    summary.moveTo(cursor);
    return flagged;
  }

  /** Every repeated name has the flag. */
  static void assertFlagged(final JsonNodeReadOnlyTrx trx, final PathSummaryReader summary, final String context) {
    final Set<String> missing = new TreeSet<>(repeatedPaths(trx));
    missing.removeAll(flaggedPaths(summary));
    assertTrue(missing.isEmpty(), () -> "repeated without the flag: " + missing + " " + context);
  }
}
