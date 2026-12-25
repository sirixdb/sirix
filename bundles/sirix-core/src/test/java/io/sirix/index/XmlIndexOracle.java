package io.sirix.index;

import io.brackit.query.atomic.QNm;
import io.brackit.query.atomic.Str;
import io.brackit.query.jdm.Type;
import io.brackit.query.util.path.Path;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.axis.DescendantAxis;
import io.sirix.index.cas.CASFilter;
import io.sirix.index.name.NameFilter;
import io.sirix.index.path.PathFilter;
import io.sirix.index.path.xml.XmlPCRCollector;
import io.sirix.index.redblacktree.keyvalue.NodeReferences;
import io.sirix.node.NodeKind;
import org.roaringbitmap.longlong.LongIterator;

import java.util.HashMap;
import java.util.Iterator;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Compares the NAME, PATH and CAS indexes of an XML resource with a walk of the document. */
public final class XmlIndexOracle {
  private static final IndexDef NAMES = IndexDefs.createNameIdxDef(0, IndexDef.DbType.XML);
  private static final IndexDef PATHS = IndexDefs.createPathIdxDef(Set.of(), 0, IndexDef.DbType.XML);
  private static final IndexDef VALUES = IndexDefs.createCASIdxDef(false, Type.STR, Set.of(), 0, IndexDef.DbType.XML);

  private XmlIndexOracle() {}

  /** One index of each kind over everything. */
  public static Set<IndexDef> definitions() {
    return Set.of(NAMES, PATHS, VALUES);
  }

  private static final class Expected {
    private final Map<QNm, Set<Long>> names = new HashMap<>();
    private final Map<Path<QNm>, Set<Long>> paths = new HashMap<>();
    private final Map<String, Set<Long>> values = new HashMap<>();
    private final Map<Path<QNm>, Set<Long>> valuePaths = new HashMap<>();

    void addNode(final XmlNodeReadOnlyTrx rtx, final Path<QNm> path) {
      final long key = rtx.getNodeKey();
      final NodeKind kind = rtx.getKind();
      final boolean isNamed =
          kind == NodeKind.ELEMENT || kind == NodeKind.ATTRIBUTE || kind == NodeKind.PROCESSING_INSTRUCTION;
      if (isNamed) {
        add(names, rtx.getName(), key);
      }
      if (isNamed || kind == NodeKind.NAMESPACE) {
        add(paths, path, key);
      }
      if (kind != NodeKind.ELEMENT && kind != NodeKind.NAMESPACE) {
        add(values, rtx.getValue(), key);
        add(valuePaths, path, key);
      }
    }

    private static <K> void add(final Map<K, Set<Long>> keys, final K name, final long key) {
      keys.computeIfAbsent(name, ignored -> new TreeSet<>()).add(key);
    }
  }

  /** Every posting for every name, path and value in the document, and nothing beside them. */
  public static void assertIndexesAgree(final XmlNodeReadOnlyTrx rtx) {
    final Expected expected = new Expected();
    rtx.moveToDocumentRoot();
    for (final DescendantAxis axis = new DescendantAxis(rtx); axis.hasNext();) {
      final long key = axis.nextLong();
      final Path<QNm> path = pathOf(rtx, key);
      expected.addNode(rtx, path);
      if (rtx.isElement()) {
        for (int i = 0, count = rtx.getNamespaceCount(); i < count; i++) {
          rtx.moveToNamespace(i);
          expected.addNode(rtx, childPath(rtx, key, false));
          rtx.moveTo(key);
        }
        for (int i = 0, count = rtx.getAttributeCount(); i < count; i++) {
          rtx.moveToAttribute(i);
          expected.addNode(rtx, childPath(rtx, key, true));
          rtx.moveTo(key);
        }
      }
    }
    final var controller = rtx.getResourceSession().getRtxIndexController(rtx.getRevisionNumber());
    final var storage = rtx.getStorageEngineReader();
    final XmlPCRCollector collector = new XmlPCRCollector(rtx);
    assertEquals(union(expected.names),
        keys(controller.openNameIndex(storage, NAMES, new NameFilter(Set.of(), Set.of()))));
    expected.names.forEach((name, keys) -> assertEquals(keys,
        keys(controller.openNameIndex(storage, NAMES, new NameFilter(Set.of(name), Set.of()))), "NAME " + name));
    assertEquals(union(expected.paths),
        keys(controller.openPathIndex(storage, PATHS, new PathFilter(Set.of(), collector))));
    expected.paths.forEach((path, keys) -> assertEquals(keys,
        keys(controller.openPathIndex(storage, PATHS, new PathFilter(Set.of(path), collector))), "PATH " + path));
    assertEquals(union(expected.values),
        keys(controller.openCASIndex(storage, VALUES, new CASFilter(Set.of(), null, SearchMode.EQUAL, collector))));
    expected.values.forEach((value, keys) -> assertEquals(keys, keys(
        controller.openCASIndex(storage, VALUES, new CASFilter(Set.of(), new Str(value), SearchMode.EQUAL, collector))),
        "CAS " + value));
    expected.valuePaths.forEach((path, keys) -> assertEquals(keys,
        keys(controller.openCASIndex(storage, VALUES, new CASFilter(Set.of(path), null, SearchMode.EQUAL, collector))),
        "CAS path " + path));
  }

  /** The path of the attribute or namespace at the cursor, which stays there. */
  private static Path<QNm> childPath(final XmlNodeReadOnlyTrx rtx, final long element, final boolean isAttribute) {
    final long key = rtx.getNodeKey();
    final QNm name = rtx.getName();
    final Path<QNm> path = pathOf(rtx, element);
    rtx.moveTo(key);
    return isAttribute
        ? path.attribute(name)
        : path.child(name);
  }

  /** The names from the document element down; a text or comment has the path of its parent. */
  private static Path<QNm> pathOf(final XmlNodeReadOnlyTrx rtx, final long nodeKey) {
    rtx.moveTo(nodeKey);
    final QNm name = rtx.getName();
    final boolean isTop = !rtx.moveToParent() || !rtx.isElement();
    final Path<QNm> path = isTop
        ? new Path<>()
        : pathOf(rtx, rtx.getNodeKey());
    rtx.moveTo(nodeKey);
    return name == null
        ? path
        : path.child(name);
  }

  private static Set<Long> union(final Map<?, Set<Long>> keys) {
    final Set<Long> all = new TreeSet<>();
    keys.values().forEach(all::addAll);
    return all;
  }

  private static Set<Long> keys(final Iterator<NodeReferences> postings) {
    final Set<Long> keys = new TreeSet<>();
    while (postings.hasNext()) {
      for (final LongIterator each = postings.next().getNodeKeys().getLongIterator(); each.hasNext();) {
        assertTrue(keys.add(each.next()), "a posting occurs twice");
      }
    }
    return keys;
  }
}
