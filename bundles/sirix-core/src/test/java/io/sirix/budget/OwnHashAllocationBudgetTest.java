package io.sirix.budget;

import io.brackit.query.atomic.QNm;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.HashType;
import io.sirix.budget.ZeroAllocationBudget.Lane;
import io.sirix.budget.ZeroAllocationBudget.Windows;
import io.sirix.node.Bytes;
import io.sirix.node.BytesOut;
import io.sirix.node.NodeKind;
import io.sirix.node.interfaces.FlyweightNode;
import io.sirix.node.interfaces.Node;
import io.sirix.node.xml.CommentNode;
import io.sirix.node.xml.ElementNode;
import io.sirix.node.xml.PINode;
import io.sirix.node.xml.TextNode;
import io.sirix.utils.Compression;
import it.unimi.dsi.fastutil.longs.LongArrayList;
import net.openhft.hashing.LongHashFunction;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import com.sun.management.ThreadMXBean;
import java.lang.foreign.MemorySegment;
import java.nio.charset.StandardCharsets;
import java.util.zip.Deflater;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * TXN-909 clause 3 and TXN-910 clause 5: the own hash of a record is computed from the page it is
 * bound to on every read of a leaf's hash, and twice for every record a move or rename relinks, so
 * computing it must not allocate. Measured as an exact-zero budget on {@link ZeroAllocationBudget}
 * (CONV-306), for an XML element, text, comment and processing instruction, each bound again before
 * every computation as the engine's reusable record is. A text whose value is stored compressed is
 * the domain positive control: its value has to be decompressed to be hashed, which must allocate,
 * and keeps the zero bound from being vacuous.
 */
@Isolated
final class OwnHashAllocationBudgetTest {

  private static final int HASHES = 16_384;

  private static final long KEY = 13;

  private static final LongHashFunction FUNCTION =
      ResourceConfiguration.newBuilder("hashes").hashKind(HashType.ROLLING).build().nodeHashFunction;

  /** Keeps the hashes from being optimized away without allocating itself. */
  private static volatile long sink;

  @ParameterizedTest
  @EnumSource(value = NodeKind.class, names = {"ELEMENT", "TEXT", "COMMENT", "PROCESSING_INSTRUCTION"})
  void theOwnHashOfABoundRecordAllocatesNothing(final NodeKind kind) throws Exception {
    final byte[] value = "a value of a leaf, stored as it is".getBytes(StandardCharsets.UTF_8);
    final long inMemory;
    try (final var bytes = Bytes.elasticOffHeapByteBuffer()) {
      inMemory = create(kind, value, false).computeHash(bytes);
    }
    final Node node = create(kind, value, false);
    final MemorySegment page = serialize(node);
    try (final var bytes = Bytes.elasticOffHeapByteBuffer()) {
      final Windows windows = ZeroAllocationBudget.assertAllocatesNothing(Lane.NO_TOP_TIER,
          "own hash of a bound " + kind, HASHES, 3, (operations, plantedObjects) -> {
            long matching = 0;
            for (int i = 0; i < operations; i++) {
              if (hashBound(node, page, bytes) == inMemory) {
                matching++;
              }
              if (i < plantedObjects) {
                ZeroAllocationBudget.plant();
              }
            }
            return matching;
          });
      for (int window = 0; window < windows.results().length; window++) {
        assertEquals(HASHES * (1L + (window & 1)), windows.results()[window],
            "every measured hash must be the one of the same record held in memory");
      }

      // The domain control, on the same counter: a compressed value is decompressed to be hashed.
      final Node compressed = create(NodeKind.TEXT, Compression.compress(value, Deflater.HUFFMAN_ONLY), true);
      final MemorySegment compressedPage = serialize(compressed);
      final ThreadMXBean bean = ZeroAllocationBudget.counter();
      final long thread = Thread.currentThread().threadId();
      for (int i = 0; i < HASHES; i++) {
        sink ^= hashBound(compressed, compressedPage, bytes);
      }
      final long before = bean.getThreadAllocatedBytes(thread);
      for (int i = 0; i < HASHES; i++) {
        sink ^= hashBound(compressed, compressedPage, bytes);
      }
      assertTrue(bean.getThreadAllocatedBytes(thread) - before > 0,
          "hashing a compressed value must allocate its decompression, otherwise the zero bound is vacuous");
      assertEquals(create(NodeKind.TEXT, value, false).computeHash(bytes), hashBound(compressed, compressedPage, bytes),
          "a compressed value is hashed uncompressed");
    }
  }

  /** Binds the record to its page again, as the engine does per record, and computes its own hash. */
  private static long hashBound(final Node node, final MemorySegment page, final BytesOut<?> bytes) {
    ((FlyweightNode) node).bind(page, 0, KEY, 0);
    return node.computeHash(bytes);
  }

  private static MemorySegment serialize(final Node node) {
    final MemorySegment page = MemorySegment.ofArray(new byte[4096]);
    // The element's count is one of its hashed fields, so its image stores it.
    ((FlyweightNode) node).serializeToHeap(page, 0, true);
    return page;
  }

  private static Node create(final NodeKind kind, final byte[] value, final boolean compressed) {
    return switch (kind) {
      case ELEMENT -> new ElementNode(KEY, 11, 2, 3, 17, 15, 19, 21, 2, 5, 99, 23, 29, 31, 37, FUNCTION, (byte[]) null,
          new LongArrayList(), new LongArrayList(), new QNm("urn:test", "p", "element"));
      case TEXT -> new TextNode(KEY, 11, 2, 3, 17, 15, 99, value, compressed, FUNCTION, (byte[]) null);
      case COMMENT -> new CommentNode(KEY, 11, 2, 3, 17, 15, 99, value, compressed, FUNCTION, (byte[]) null);
      case PROCESSING_INSTRUCTION -> new PINode(KEY, 11, 2, 3, 17, 15, -1, -1, 0, 0, 99, 19, 23, 29, 31, value,
          compressed, FUNCTION, (byte[]) null, new QNm("urn:test", "p", "pi"));
      default -> throw new AssertionError(kind);
    };
  }
}
