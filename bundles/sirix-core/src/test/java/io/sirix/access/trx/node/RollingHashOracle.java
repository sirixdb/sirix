package io.sirix.access.trx.node;

import io.sirix.node.Bytes;
import io.sirix.node.BytesOut;
import io.sirix.node.NodeKind;
import io.sirix.node.interfaces.DataRecord;
import io.sirix.node.interfaces.Node;
import io.sirix.node.interfaces.StructNode;
import io.sirix.node.xml.ElementNode;
import it.unimi.dsi.fastutil.longs.LongArrayList;
import java.util.ArrayList;
import java.util.List;
import java.util.function.LongFunction;

import static org.junit.jupiter.api.Assertions.assertEquals;

/** TXN-909. Only the comparison reads stored hashes. Every child contribution is recomputed. */
public final class RollingHashOracle {
  private static final long PRIME = 77081L;

  private RollingHashOracle() {}

  /**
   * Rehashes the document from its records and collects every record whose stored hash differs.
   *
   * @param records the record source of a transaction
   * @param context what led to this state, for the failure message
   */
  public static void assertStoredHashesEqualFullRehash(final LongFunction<DataRecord> records, final String context) {
    final List<String> mismatches = new ArrayList<>();
    try (final BytesOut<?> bytes = Bytes.elasticHeapByteBuffer()) {
      rehash(records, 0L, bytes, mismatches);
    }
    assertEquals(List.of(), mismatches, "every stored hash must equal a full rehash; " + context);
  }

  private static long rehash(final LongFunction<DataRecord> records, final long key, final BytesOut<?> bytes,
      final List<String> mismatches) {
    final DataRecord visited = records.apply(key);
    // Read everything of one record before the next read: records may be shared views.
    final Node node = (Node) visited;
    final NodeKind kind = node.getKind();
    final long stored = node.getHash();
    long rehashed = node.computeHash(bytes);
    final LongArrayList children = new LongArrayList();
    if (visited instanceof ElementNode element) {
      for (int i = 0, count = element.getAttributeCount(); i < count; i++) {
        children.add(element.getAttributeKey(i));
      }
      for (int i = 0, count = element.getNamespaceCount(); i < count; i++) {
        children.add(element.getNamespaceKey(i));
      }
    }
    long child = visited instanceof StructNode struct
        ? struct.getFirstChildKey()
        : -1;
    while (child != -1) {
      children.add(child);
      child = ((StructNode) records.apply(child)).getRightSiblingKey();
    }
    for (int i = 0; i < children.size(); i++) {
      rehashed += PRIME * rehash(records, children.getLong(i), bytes, mismatches);
    }
    if (rehashed != stored) {
      mismatches.add(kind + " " + key + ": stored " + stored + ", rehashed " + rehashed);
    }
    return rehashed;
  }
}
