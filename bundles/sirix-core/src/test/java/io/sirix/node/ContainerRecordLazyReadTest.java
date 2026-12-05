/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */

package io.sirix.node;

import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.HashType;
import io.sirix.node.interfaces.StructNode;
import io.sirix.node.json.ArrayNode;
import io.sirix.node.json.ObjectNamedArrayNode;
import io.sirix.node.json.ObjectNamedObjectNode;
import io.sirix.node.json.ObjectNode;
import io.sirix.node.xml.ElementNode;
import io.brackit.query.atomic.QNm;
import it.unimi.dsi.fastutil.longs.LongArrayList;
import net.openhft.hashing.LongHashFunction;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.ArrayList;
import java.util.List;
import java.util.function.ToLongFunction;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * FMT-501 for the reader's reusable record objects: a container record read from its record-codec
 * image holds every field of the record that was written, the descendant count included, whichever
 * field is asked for first.
 *
 * <p>
 * A reader keeps one record object per kind and fills it from the image it moves to. The links are
 * read at once; the revisions, the child count, the hash and the descendant count are read when
 * one of them is first asked for. Each of those fields is optional or of variable length, so each
 * case asks for a different one first, and the image is followed by a second record whose first
 * bytes would be taken for the count if the count were read from the wrong place.
 *
 * <p>
 * The expectations are the values the record was written with. A field the resource does not store
 * reads 0: the child count without {@code storeChildCount} (a fused named container always stores
 * it), the hash with hash kind NONE, the descendant count without {@code descendantCounts}. The
 * descendant count 300 takes two bytes, the hash is eight bytes without a zero byte, and the child
 * count 70 takes two.
 */
final class ContainerRecordLazyReadTest {

  private static final LongHashFunction HASH_FUNCTION = LongHashFunction.xx3();

  private static final long KEY = 100L;
  private static final long PARENT = 90L;
  private static final long RIGHT = 101L;
  private static final long LEFT = 99L;
  private static final long FIRST_CHILD = 102L;
  private static final long LAST_CHILD = 110L;
  private static final long PATH = 7L;
  private static final int NAME = 17;
  private static final int PREVIOUS_REVISION = 3;
  private static final int LAST_MODIFIED_REVISION = 5;
  private static final long CHILD_COUNT = 70L;
  private static final long DESCENDANT_COUNT = 300L;
  private static final long HASH = 0x1122334455667788L;

  private enum Lazy {
    PREVIOUS_REVISION(StructNode::getPreviousRevisionNumber),
    LAST_MODIFIED_REVISION(StructNode::getLastModifiedRevisionNumber),
    CHILD_COUNT(StructNode::getChildCount),
    HASH(StructNode::getHash),
    DESCENDANT_COUNT(StructNode::getDescendantCount);

    private final ToLongFunction<StructNode> getter;

    Lazy(final ToLongFunction<StructNode> getter) {
      this.getter = getter;
    }
  }

  static List<Arguments> cases() {
    final List<Arguments> cases = new ArrayList<>();
    for (final NodeKind kind : new NodeKind[] {NodeKind.ARRAY, NodeKind.OBJECT, NodeKind.OBJECT_NAMED_OBJECT,
        NodeKind.OBJECT_NAMED_ARRAY, NodeKind.ELEMENT}) {
      for (final String settings : new String[] {"counts+ROLLING", "counts+NONE", "no counts"}) {
        for (final boolean childCount : new boolean[] {true, false}) {
          for (final Lazy first : Lazy.values()) {
            cases.add(Arguments.of(kind, settings, childCount, first));
          }
        }
      }
    }
    return cases;
  }

  @ParameterizedTest(name = "{0} {1} storeChildCount={2} first={3}")
  @MethodSource("cases")
  @DisplayName("FMT-501: a reusable record object reads every field of a container image, whichever is asked first")
  void aReusedRecordReadsEveryField(final NodeKind kind, final String settings, final boolean storeChildCount,
      final Lazy first) {
    final boolean counts = !settings.equals("no counts");
    final HashType hashKind = settings.equals("counts+ROLLING")
        ? HashType.ROLLING
        : HashType.NONE;
    final ResourceConfiguration config = new ResourceConfiguration.Builder("lazy").hashKind(hashKind)
                                                                                 .descendantCounts(counts)
                                                                                 .storeChildCount(storeChildCount)
                                                                                 .build();
    // A fused named container always stores its child count; the other kinds follow the setting.
    final boolean named = kind == NodeKind.OBJECT_NAMED_OBJECT || kind == NodeKind.OBJECT_NAMED_ARRAY;
    final long expectedChildCount = storeChildCount || named
        ? CHILD_COUNT
        : 0;
    final long expectedHash = hashKind == HashType.ROLLING
        ? HASH
        : 0;
    final long expectedCount = counts
        ? DESCENDANT_COUNT
        : 0;

    // The image, followed by a second record with other values.
    final BytesOut<?> sink = Bytes.elasticOffHeapByteBuffer();
    kind.serialize(sink, written(kind, KEY, DESCENDANT_COUNT), config);
    final long end = sink.writePosition();
    kind.serialize(sink, written(kind, KEY + 1, 5L), config);

    final StructNode reused = reusable(kind);
    final BytesIn<?> source = sink.asBytesIn();
    readInto(reused, source, KEY, config);
    final long expectedFirst = switch (first) {
      case PREVIOUS_REVISION -> PREVIOUS_REVISION;
      case LAST_MODIFIED_REVISION -> LAST_MODIFIED_REVISION;
      case CHILD_COUNT -> expectedChildCount;
      case HASH -> expectedHash;
      case DESCENDANT_COUNT -> expectedCount;
    };
    assertEquals(expectedFirst, first.getter.applyAsLong(reused), first + " asked first");

    assertEquals(KEY, reused.getNodeKey(), "nodeKey");
    assertEquals(PARENT, reused.getParentKey(), "parentKey");
    assertEquals(RIGHT, reused.getRightSiblingKey(), "rightSiblingKey");
    assertEquals(LEFT, reused.getLeftSiblingKey(), "leftSiblingKey");
    assertEquals(FIRST_CHILD, reused.getFirstChildKey(), "firstChildKey");
    assertEquals(LAST_CHILD, reused.getLastChildKey(), "lastChildKey");
    assertEquals(PREVIOUS_REVISION, reused.getPreviousRevisionNumber(), "previousRevision");
    assertEquals(LAST_MODIFIED_REVISION, reused.getLastModifiedRevisionNumber(), "lastModifiedRevision");
    assertEquals(expectedChildCount, reused.getChildCount(), "childCount");
    assertEquals(expectedHash, reused.getHash(), "hash");
    assertEquals(expectedCount, reused.getDescendantCount(), "descendantCount");

    // The same object, moved to the second record: nothing of the first one is left in it.
    final BytesIn<?> second = sink.asBytesIn();
    second.position(end);
    readInto(reused, second, KEY + 1, config);
    assertEquals(counts
        ? 5L
        : 0L, reused.getDescendantCount(), "descendantCount of the second record");
    assertEquals(KEY + 1, reused.getNodeKey(), "nodeKey of the second record");
    assertEquals(expectedHash, reused.getHash(), "hash of the second record");
    assertEquals(expectedChildCount, reused.getChildCount(), "childCount of the second record");
  }

  private static StructNode written(final NodeKind kind, final long key, final long descendantCount) {
    return switch (kind) {
      case ARRAY -> new ArrayNode(key, PARENT, PATH, PREVIOUS_REVISION, LAST_MODIFIED_REVISION, RIGHT, LEFT, FIRST_CHILD,
          LAST_CHILD, CHILD_COUNT, descendantCount, HASH, HASH_FUNCTION, (byte[]) null);
      case OBJECT -> new ObjectNode(key, PARENT, PREVIOUS_REVISION, LAST_MODIFIED_REVISION, RIGHT, LEFT, FIRST_CHILD,
          LAST_CHILD, CHILD_COUNT, descendantCount, HASH, HASH_FUNCTION, (byte[]) null);
      case OBJECT_NAMED_OBJECT -> new ObjectNamedObjectNode(key, PARENT, RIGHT, LEFT, FIRST_CHILD, LAST_CHILD, NAME,
          PATH, PREVIOUS_REVISION, LAST_MODIFIED_REVISION, HASH, CHILD_COUNT, descendantCount, HASH_FUNCTION,
          (byte[]) null);
      case OBJECT_NAMED_ARRAY -> new ObjectNamedArrayNode(key, PARENT, RIGHT, LEFT, FIRST_CHILD, LAST_CHILD, NAME,
          PATH, PREVIOUS_REVISION, LAST_MODIFIED_REVISION, HASH, CHILD_COUNT, descendantCount, HASH_FUNCTION,
          (byte[]) null);
      case ELEMENT -> new ElementNode(key, PARENT, PREVIOUS_REVISION, LAST_MODIFIED_REVISION, RIGHT, LEFT, FIRST_CHILD,
          LAST_CHILD, CHILD_COUNT, descendantCount, HASH, PATH, 11, NAME, 13, HASH_FUNCTION, (byte[]) null,
          new LongArrayList(new long[] {103L, 104L}), new LongArrayList(new long[] {105L}), new QNm("e"));
      default -> throw new AssertionError(kind);
    };
  }

  private static StructNode reusable(final NodeKind kind) {
    return switch (kind) {
      case ARRAY -> new ArrayNode(0, HASH_FUNCTION);
      case OBJECT -> new ObjectNode(0, HASH_FUNCTION);
      case OBJECT_NAMED_OBJECT -> new ObjectNamedObjectNode(0, HASH_FUNCTION);
      case OBJECT_NAMED_ARRAY -> new ObjectNamedArrayNode(0, HASH_FUNCTION);
      case ELEMENT -> new ElementNode(0, HASH_FUNCTION);
      default -> throw new AssertionError(kind);
    };
  }

  private static void readInto(final StructNode reused, final BytesIn<?> source, final long key,
      final ResourceConfiguration config) {
    switch (reused) {
      case ArrayNode node -> node.readFrom(source, key, null, HASH_FUNCTION, config);
      case ObjectNode node -> node.readFrom(source, key, null, HASH_FUNCTION, config);
      case ObjectNamedObjectNode node -> node.readFrom(source, key, null, HASH_FUNCTION, config);
      case ObjectNamedArrayNode node -> node.readFrom(source, key, null, HASH_FUNCTION, config);
      case ElementNode node -> node.readFrom(source, key, null, HASH_FUNCTION, config);
      default -> throw new AssertionError(reused);
    }
  }
}
