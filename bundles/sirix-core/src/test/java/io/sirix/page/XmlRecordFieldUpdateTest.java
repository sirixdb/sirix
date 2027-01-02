/*
 * Copyright (c) 2027, SirixDB. All rights reserved.
 */

package io.sirix.page;

import io.brackit.query.atomic.QNm;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.HashType;
import io.sirix.index.IndexType;
import io.sirix.node.NodeKind;
import io.sirix.node.SirixDeweyID;
import io.sirix.node.interfaces.FlyweightNode;
import io.sirix.node.interfaces.NameNode;
import io.sirix.node.interfaces.Node;
import io.sirix.node.interfaces.StructNode;
import io.sirix.node.interfaces.ValueNode;
import io.sirix.node.xml.AttributeNode;
import io.sirix.node.xml.CommentNode;
import io.sirix.node.xml.ElementNode;
import io.sirix.node.xml.NamespaceNode;
import io.sirix.node.xml.PINode;
import io.sirix.node.xml.TextNode;
import io.sirix.node.xml.XmlDocumentRootNode;
import io.sirix.settings.Fixed;
import io.sirix.utils.Compression;
import it.unimi.dsi.fastutil.longs.LongArrayList;
import net.openhft.hashing.LongHashFunction;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.BiConsumer;
import java.util.function.Function;
import java.util.zip.Deflater;

import static io.sirix.cache.MemorySegmentAllocator.SIXTYFOUR_KB;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * FMT-272, rule 10, for the records of XML: a change of one field of a record changes that field and no other, whatever
 * the widths of the old and the new value, and leaves the other records of the page alone.
 *
 * <p>
 * Each kind of node is written into a page between two records of the same kind, and each of its fields is set to
 * values of the same and of other widths, and back. After each step every field of all three records is compared with a
 * map that the test updates itself: through the object that made the change, through a second one that is bound to the
 * slot afterwards, and through a snapshot. The same steps are made with a node that has no page, which is how a record
 * that is too large for the heap of a page is kept.
 */
final class XmlRecordFieldUpdateTest {

  private static final long NULL_KEY = Fixed.NULL_NODE_KEY.getStandardProperty();
  private static final LongHashFunction HASH = LongHashFunction.xx3();
  private static final String VALUE = "value";
  private static final String LABEL = "label";
  private static final String ATTRIBUTES = "attributes";
  private static final String NAMESPACES = "namespaces";

  /** What a field is: how it is read, how it is changed, and the values that it takes one after another. */
  private record Field(String name, Function<Node, Object> get, BiConsumer<Node, Object> set, List<Object> steps) {
  }

  private Arena arena;
  private KeyValueLeafPage page;

  @AfterEach
  void tearDown() {
    if (page != null) {
      page.close();
    }
    if (arena != null) {
      arena.close();
    }
  }

  @ParameterizedTest(name = "{0} labels={1}")
  @CsvSource({"ELEMENT,false", "ELEMENT,true", "ATTRIBUTE,false", "ATTRIBUTE,true", "NAMESPACE,false", "NAMESPACE,true",
      "TEXT,false", "TEXT,true", "COMMENT,false", "COMMENT,true", "PROCESSING_INSTRUCTION,false",
      "PROCESSING_INSTRUCTION,true", "XML_DOCUMENT,false"})
  @DisplayName("FMT-272: a change of one field of a record of XML in its page changes that field only")
  @SuppressWarnings("MustBeClosedChecker") // test-scoped arena, closed in teardown
  void aFieldInAPageChangesAlone(final NodeKind kind, final boolean labels) {
    arena = Arena.ofConfined();
    final ResourceConfiguration configuration = new ResourceConfiguration.Builder("fields").hashType(HashType.ROLLING)
                                                                                           .descendantCounts(true)
                                                                                           .useDeweyIDs(labels)
                                                                                           .build();
    page = new KeyValueLeafPage(0L, IndexType.DOCUMENT, configuration, 1, arena.allocate(SIXTYFOUR_KB), null);
    // The document root is record 0 and the only one of its kind.
    final long first = kind == NodeKind.XML_DOCUMENT
        ? 0
        : 10;
    final int count = kind == NodeKind.XML_DOCUMENT
        ? 1
        : 3;
    final int target = count / 2;
    final List<Field> fields = fields(kind, labels);
    final List<Map<String, Object>> expected = new ArrayList<>();
    final Node[] records = new Node[count];
    for (int i = 0; i < count; i++) {
      final long key = first + i;
      records[i] = create(kind, key, labels, false);
      expected.add(answers(fields, records[i]));
      ((FlyweightNode) records[i]).setWriteSingleton(true);
      page.serializeNewRecord((FlyweightNode) records[i], key, (int) key);
      bind(records[i], key);
      ((FlyweightNode) records[i]).setOwnerPage(page);
    }
    compare(kind, labels, fields, expected, records, first, "after writing");

    final Node record = records[target];
    for (final Field field : fields) {
      final Object before = expected.get(target).get(field.name);
      final List<Object> steps = new ArrayList<>(field.steps);
      steps.add(before);
      for (final Object value : steps) {
        field.set.accept(record, value);
        if (!((FlyweightNode) record).isBound()) {
          // The keys of attributes and namespaces are changed in the node, and the writer puts it back into the page.
          assertTrue(field.name.equals(ATTRIBUTES) || field.name.equals(NAMESPACES), field.name + " leaves the page");
          page.resizeRecord((FlyweightNode) record, first + target, (int) (first + target));
        }
        expected.get(target).put(field.name, value);
        compare(kind, labels, fields, expected, records, first, field.name + " = " + value);
      }
    }
  }

  @ParameterizedTest(name = "{0} compressed={1}")
  @CsvSource({"ELEMENT,false", "ATTRIBUTE,false", "NAMESPACE,false", "TEXT,false", "TEXT,true", "COMMENT,false",
      "COMMENT,true", "PROCESSING_INSTRUCTION,false", "PROCESSING_INSTRUCTION,true", "XML_DOCUMENT,false"})
  @DisplayName("FMT-272: a change of one field of a record of XML that has no page changes that field only")
  void aFieldWithoutAPageChangesAlone(final NodeKind kind, final boolean compressed) {
    final long key = kind == NodeKind.XML_DOCUMENT
        ? 0
        : 11;
    final boolean labels = kind != NodeKind.XML_DOCUMENT;
    final List<Field> fields = fields(kind, labels);
    final Map<String, Object> initial = answers(fields, create(kind, key, labels, false));
    for (final Field field : fields) {
      // A new node each time: nobody has asked it for its value before it is changed.
      final Node record = create(kind, key, labels, compressed);
      final Map<String, Object> expected = new LinkedHashMap<>(initial);
      for (final Object value : field.steps) {
        field.set.accept(record, value);
        expected.put(field.name, value);
        assertEquals(expected, answers(fields, record), kind + " " + field.name);
        assertEquals(expected, answers(fields, (Node) ((FlyweightNode) record).toSnapshot()),
            kind + " snapshot, " + field.name);
      }
    }
  }

  @ParameterizedTest
  @CsvSource({"ELEMENT", "ATTRIBUTE", "NAMESPACE", "TEXT", "COMMENT", "PROCESSING_INSTRUCTION", "XML_DOCUMENT"})
  @DisplayName("FMT-272: a snapshot of a record of XML has every field and is not reached by later changes")
  @SuppressWarnings("MustBeClosedChecker") // test-scoped arena, closed in teardown
  void aSnapshotStaysAsItWas(final NodeKind kind) {
    arena = Arena.ofConfined();
    final boolean labels = kind != NodeKind.XML_DOCUMENT;
    final ResourceConfiguration configuration = new ResourceConfiguration.Builder("snapshot").hashType(HashType.ROLLING)
                                                                                             .descendantCounts(true)
                                                                                             .useDeweyIDs(labels)
                                                                                             .build();
    page = new KeyValueLeafPage(0L, IndexType.DOCUMENT, configuration, 1, arena.allocate(SIXTYFOUR_KB), null);
    final long key = kind == NodeKind.XML_DOCUMENT
        ? 0
        : 11;
    final List<Field> fields = fields(kind, labels);
    final Node record = create(kind, key, labels, false);
    final Map<String, Object> initial = answers(fields, record);
    ((FlyweightNode) record).setWriteSingleton(true);
    page.serializeNewRecord((FlyweightNode) record, key, (int) key);
    bind(record, key);
    ((FlyweightNode) record).setOwnerPage(page);

    final Node snapshot = (Node) ((FlyweightNode) record).toSnapshot();
    assertFalse(((FlyweightNode) snapshot).isBound(), "a snapshot has no page");
    assertEquals(record, snapshot, "the same node");
    assertEquals(record.hashCode(), snapshot.hashCode(), "the same node");
    for (final Field field : fields) {
      field.set.accept(record, field.steps.getFirst());
      if (!((FlyweightNode) record).isBound()) {
        page.resizeRecord((FlyweightNode) record, key, (int) key);
      }
      assertEquals(initial, answers(fields, snapshot), "after the change of " + field.name);
    }
  }

  /** All three records through the objects that the test has, through new ones of the slots, and through snapshots. */
  private void compare(final NodeKind kind, final boolean labels, final List<Field> fields,
      final List<Map<String, Object>> expected, final Node[] records, final long first, final String step) {
    for (int i = 0; i < records.length; i++) {
      final long key = first + i;
      final String what = kind + " " + step + ", record " + key;
      assertEquals(expected.get(i), answers(fields, records[i]), what);
      final Node fresh = unbound(kind, key);
      bind(fresh, key);
      if (labels) {
        fresh.setDeweyID(new SirixDeweyID(page.getDeweyIdAsByteArray((int) key)));
      }
      assertEquals(expected.get(i), answers(fields, fresh), what + ", read from the page");
      assertEquals(expected.get(i), answers(fields, (Node) ((FlyweightNode) fresh).toSnapshot()), what + ", snapshot");
      ((FlyweightNode) fresh).unbind();
      assertEquals(expected.get(i), answers(fields, fresh), what + ", taken out of the page");
    }
  }

  private void bind(final Node node, final long key) {
    final MemorySegment slotted = page.getSlottedPage();
    final int slot = (int) key;
    ((FlyweightNode) node).bind(slotted,
        PageLayout.heapAbsoluteOffset(PageLayout.getDirHeapOffset(slotted, slot)), key, slot);
  }

  private static Map<String, Object> answers(final List<Field> fields, final Node node) {
    final Map<String, Object> answers = new LinkedHashMap<>();
    for (final Field field : fields) {
      answers.put(field.name, field.get.apply(node));
    }
    return answers;
  }

  private static List<Field> fields(final NodeKind kind, final boolean labels) {
    final List<Field> fields = new ArrayList<>();
    if (kind != NodeKind.XML_DOCUMENT) {
      fields.add(link("parent", Node::getParentKey, Node::setParentKey));
      fields.add(number("previous revision", Node::getPreviousRevisionNumber, Node::setPreviousRevision));
      fields.add(number("last revision", Node::getLastModifiedRevisionNumber, Node::setLastModifiedRevision));
    }
    final boolean container = kind == NodeKind.ELEMENT || kind == NodeKind.XML_DOCUMENT;
    if (container || kind == NodeKind.NAMESPACE) {
      // The others make their hash when they are asked.
      fields.add(new Field("hash", Node::getHash, (node, value) -> node.setHash((Long) value),
          List.of(0x0123456789ABCDEFL, -1L, 0L)));
    }
    if (kind == NodeKind.ELEMENT || kind == NodeKind.TEXT || kind == NodeKind.COMMENT
        || kind == NodeKind.PROCESSING_INSTRUCTION) {
      fields.add(link("right", node -> ((StructNode) node).getRightSiblingKey(),
          (node, value) -> ((StructNode) node).setRightSiblingKey(value)));
      fields.add(link("left", node -> ((StructNode) node).getLeftSiblingKey(),
          (node, value) -> ((StructNode) node).setLeftSiblingKey(value)));
    }
    if (container) {
      fields.add(link("first child", node -> ((StructNode) node).getFirstChildKey(),
          (node, value) -> ((StructNode) node).setFirstChildKey(value)));
      fields.add(link("last child", node -> ((StructNode) node).getLastChildKey(),
          (node, value) -> ((StructNode) node).setLastChildKey(value)));
      final List<Object> counts = List.of(4L, 63L, 64L, 127L, 128L, 16_383L, 16_384L, 0L);
      fields.add(new Field("children", node -> ((StructNode) node).getChildCount(),
          (node, value) -> ((StructNode) node).setChildCount((Long) value), counts));
      fields.add(new Field("descendants", node -> ((StructNode) node).getDescendantCount(),
          (node, value) -> ((StructNode) node).setDescendantCount((Long) value), counts));
    }
    if (kind == NodeKind.ELEMENT || kind == NodeKind.ATTRIBUTE || kind == NodeKind.NAMESPACE
        || kind == NodeKind.PROCESSING_INSTRUCTION) {
      fields.add(link("path", node -> ((NameNode) node).getPathNodeKey(),
          (node, value) -> ((NameNode) node).setPathNodeKey(value)));
      fields.add(number("prefix", node -> ((NameNode) node).getPrefixKey(),
          (node, value) -> ((NameNode) node).setPrefixKey(value)));
      fields.add(number("local name", node -> ((NameNode) node).getLocalNameKey(),
          (node, value) -> ((NameNode) node).setLocalNameKey(value)));
      fields.add(number("URI", node -> ((NameNode) node).getURIKey(),
          (node, value) -> ((NameNode) node).setURIKey(value)));
    }
    if (kind == NodeKind.TEXT || kind == NodeKind.COMMENT || kind == NodeKind.ATTRIBUTE
        || kind == NodeKind.PROCESSING_INSTRUCTION) {
      fields.add(new Field(VALUE, node -> ((ValueNode) node).getValue(),
          (node, value) -> ((ValueNode) node).setRawValue(((String) value).getBytes(StandardCharsets.UTF_8)),
          List.of("the worth of it", "w", "", "a longer one ".repeat(20), "Schlüssel")));
    }
    if (kind == NodeKind.ELEMENT) {
      fields.add(new Field(ATTRIBUTES, node -> attributes((ElementNode) node),
          (node, value) -> setAttributes((ElementNode) node, longs(value)),
          List.of(List.of(40L, 41L), List.of(41L), List.of(), List.of(100_000L, 5L, 70L))));
      fields.add(new Field(NAMESPACES, node -> namespaces((ElementNode) node),
          (node, value) -> setNamespaces((ElementNode) node, longs(value)),
          List.of(List.of(50L, 51L), List.of(51L), List.of(), List.of(200_000L, 6L))));
    }
    if (labels) {
      fields.add(new Field(LABEL, Node::getDeweyID, (node, value) -> node.setDeweyID((SirixDeweyID) value),
          List.of(new SirixDeweyID("1.3.5"), new SirixDeweyID("1.3.7.9000.17.5"), new SirixDeweyID("1.3"))));
    }
    return fields;
  }

  private static Field link(final String name, final Function<Node, Long> get, final BiConsumer<Node, Long> set) {
    return new Field(name, get::apply, (node, value) -> set.accept(node, (Long) value),
        List.of(12L, 13L, 100_000L, NULL_KEY, 1L));
  }

  private static Field number(final String name, final Function<Node, Integer> get,
      final BiConsumer<Node, Integer> set) {
    return new Field(name, get::apply, (node, value) -> set.accept(node, (Integer) value),
        List.of(5, 6, 100_000, -1, Integer.MAX_VALUE, 0));
  }

  @SuppressWarnings("unchecked")
  private static List<Long> longs(final Object value) {
    return (List<Long>) value;
  }

  /** The keys by the count and the single keys, which are read in another way than the list. */
  private static List<Long> attributes(final ElementNode node) {
    final List<Long> keys = new ArrayList<>();
    for (int i = 0, count = node.getAttributeCount(); i < count; i++) {
      keys.add(node.getAttributeKey(i));
    }
    assertEquals(keys, node.getAttributeKeys());
    assertEquals(keys.size(), node.getAttributeCount());
    return keys;
  }

  private static List<Long> namespaces(final ElementNode node) {
    final List<Long> keys = new ArrayList<>();
    for (int i = 0, count = node.getNamespaceCount(); i < count; i++) {
      keys.add(node.getNamespaceKey(i));
    }
    assertEquals(keys, node.getNamespaceKeys());
    assertEquals(keys.size(), node.getNamespaceCount());
    return keys;
  }

  /** One key that goes is removed, every other change empties the list and adds the keys. */
  private static void setAttributes(final ElementNode node, final List<Long> keys) {
    final List<Long> before = List.copyOf(node.getAttributeKeys());
    if (before.size() == keys.size() + 1 && before.containsAll(keys)) {
      before.stream().filter(key -> !keys.contains(key)).forEach(node::removeAttribute);
      return;
    }
    node.clearAttributeKeys();
    keys.forEach(node::insertAttribute);
  }

  private static void setNamespaces(final ElementNode node, final List<Long> keys) {
    final List<Long> before = List.copyOf(node.getNamespaceKeys());
    if (before.size() == keys.size() + 1 && before.containsAll(keys)) {
      before.stream().filter(key -> !keys.contains(key)).forEach(node::removeNamespace);
      return;
    }
    node.clearNamespaceKeys();
    keys.forEach(node::insertNamespace);
  }

  /** A node with another value in each field. */
  private static Node create(final NodeKind kind, final long key, final boolean labels, final boolean compressed) {
    final SirixDeweyID label = labels
        ? new SirixDeweyID("1.3." + (2 * key + 1))
        : null;
    final byte[] plain = ("the value of " + key).getBytes(StandardCharsets.UTF_8);
    final byte[] value = compressed
        ? Compression.compress(plain, Deflater.HUFFMAN_ONLY)
        : plain;
    return switch (kind) {
      case ELEMENT -> new ElementNode(key, 2L, 1, 3, key + 1, key - 1, 30L, 35L, 3L, 9L, 0x1111111111111111L * (key % 7),
          4L, 11, 17, 13, HASH, label, new LongArrayList(new long[] {60L, 61L}), new LongArrayList(new long[] {62L}),
          new QNm("e"));
      case ATTRIBUTE -> new AttributeNode(key, 2L, 1, 3, 4L, 11, 17, 13, 0L, value, HASH, label, new QNm("a"));
      case NAMESPACE ->
        new NamespaceNode(key, 2L, 1, 3, 4L, 11, 17, 13, 0x1111111111111111L * (key % 7), HASH, label, new QNm("n"));
      case TEXT -> new TextNode(key, 2L, 1, 3, key + 1, key - 1, 0L, value, compressed, HASH, label);
      case COMMENT -> new CommentNode(key, 2L, 1, 3, key + 1, key - 1, 0L, value, compressed, HASH, label);
      case PROCESSING_INSTRUCTION -> new PINode(key, 2L, 1, 3, key + 1, key - 1, NULL_KEY, NULL_KEY, 0L, 0L, 0L, 4L, 11,
          17, 13, value, compressed, HASH, label, new QNm("p"));
      case XML_DOCUMENT -> new XmlDocumentRootNode(key, 1L, 5L, 2L, 9L, HASH);
      default -> throw new IllegalArgumentException(kind.name());
    };
  }

  private static Node unbound(final NodeKind kind, final long key) {
    return switch (kind) {
      case ELEMENT -> new ElementNode(key, HASH);
      case ATTRIBUTE -> new AttributeNode(key, HASH);
      case NAMESPACE -> new NamespaceNode(key, HASH);
      case TEXT -> new TextNode(key, HASH);
      case COMMENT -> new CommentNode(key, HASH);
      case PROCESSING_INSTRUCTION -> new PINode(key, HASH);
      case XML_DOCUMENT -> new XmlDocumentRootNode(key, HASH);
      default -> throw new IllegalArgumentException(kind.name());
    };
  }
}
