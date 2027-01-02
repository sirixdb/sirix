package io.sirix.access.trx.node;

import io.sirix.api.StorageEngineReader;
import io.sirix.index.IndexType;
import io.sirix.node.Bytes;
import io.sirix.node.BytesOut;
import io.sirix.node.NodeKind;
import io.sirix.node.interfaces.DataRecord;
import io.sirix.node.interfaces.Node;
import io.sirix.node.interfaces.StructNode;
import io.sirix.node.interfaces.immutable.ImmutableNameNode;
import io.sirix.node.xml.ElementNode;
import it.unimi.dsi.fastutil.longs.LongArrayList;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import net.openhft.hashing.LongHashFunction;

import static org.junit.jupiter.api.Assertions.assertEquals;

/** TXN-909. Only the comparison reads stored hashes. Every child contribution is recomputed. */
public final class RollingHashOracle {
  private static final long PRIME = 77081L;

  private RollingHashOracle() {}

  /**
   * Rehashes the document from its records and collects every record whose stored hash differs.
   *
   * @param reader the storage of a transaction, the writer's for one that has changed something
   * @param context what led to this state, for the failure message
   */
  public static void assertStoredHashesEqualFullRehash(final StorageEngineReader reader, final String context) {
    final List<String> mismatches = new ArrayList<>();
    try (final BytesOut<?> bytes = Bytes.elasticHeapByteBuffer()) {
      rehash(reader, 0L, bytes, mismatches);
    }
    assertEquals(List.of(), mismatches, "every stored hash must equal a full rehash; " + context);
  }

  /**
   * The own hash of a record as TXN-909 states it, clause 7 from the texts of the name.
   *
   * @param reader the storage of the record's transaction
   * @param node the record
   * @param bytes scratch storage
   * @return the own hash
   */
  public static long ownHash(final StorageEngineReader reader, final Node node, final BytesOut<?> bytes) {
    final long fields = node.computeHash(bytes);
    if (!(node instanceof ImmutableNameNode named)) {
      return fields;
    }
    final NodeKind kind = node.getKind();
    final long words = text(reader, named.getLocalNameKey(), kind)
        + Long.rotateLeft(text(reader, named.getPrefixKey(), kind), 21)
        + Long.rotateLeft(text(reader, named.getURIKey(), NodeKind.NAMESPACE), 42);
    long part = words ^ (node.getNodeKey() * 0x9E3779B97F4A7C15L);
    part = (part ^ (part >>> 30)) * 0xBF58476D1CE4E5B9L;
    part = (part ^ (part >>> 27)) * 0x94D049BB133111EBL;
    return fields + (part ^ (part >>> 31));
  }

  private static long text(final StorageEngineReader reader, final int key, final NodeKind kind) {
    return key == -1
        ? 0L
        : LongHashFunction.xx3().hashBytes(reader.getName(key, kind).getBytes(StandardCharsets.UTF_8));
  }

  private static long rehash(final StorageEngineReader reader, final long key, final BytesOut<?> bytes,
      final List<String> mismatches) {
    final DataRecord visited = reader.getRecord(key, IndexType.DOCUMENT, -1);
    // Read everything of one record before the next read: records may be shared views.
    final Node node = (Node) visited;
    final NodeKind kind = node.getKind();
    // A record without children stores no hash; the one its transaction answers has the name part.
    final long stored = node.getHash();
    final boolean stores =
        !AbstractNodeHashing.isValueNode(kind) && !(kind == NodeKind.NAMESPACE && stored == 0);
    long rehashed = ownHash(reader, node, bytes);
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
      child = ((StructNode) reader.getRecord(child, IndexType.DOCUMENT, -1)).getRightSiblingKey();
    }
    for (int i = 0; i < children.size(); i++) {
      rehashed += PRIME * rehash(reader, children.getLong(i), bytes, mismatches);
    }
    if (stores && rehashed != stored) {
      mismatches.add(kind + " " + key + ": stored " + stored + ", rehashed " + rehashed);
    }
    return rehashed;
  }
}
