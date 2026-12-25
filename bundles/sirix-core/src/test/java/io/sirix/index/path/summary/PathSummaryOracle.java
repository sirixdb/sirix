package io.sirix.index.path.summary;

import io.brackit.query.atomic.QNm;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.NodeCursor;
import io.sirix.api.NodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.axis.DescendantAxis;
import io.sirix.node.NodeKind;
import io.sirix.service.json.serialize.JsonSerializer;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.service.xml.shredder.XmlShredder;
import io.sirix.settings.Fixed;
import it.unimi.dsi.fastutil.longs.Long2IntOpenHashMap;
import it.unimi.dsi.fastutil.longs.LongArrayList;

import java.io.StringWriter;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

/**
 * TXN-911: what a path summary must hold after every write, checked without trusting it.
 *
 * <ul>
 * <li>{@link #assertLinksResolve} walks the summary from its root and follows every stored link:
 * each first child, sibling and parent a path node names exists and names it back, levels grow by
 * one, the stored child count is the number of children, and the child lookup finds each node under
 * its own name and kind.</li>
 * <li>{@link #assertDocumentAgrees} walks the document: each record that has a path names a path
 * node that exists, has its kind and name and hangs below its parent's path node, and every path
 * node holds exactly the number of records that name it.</li>
 * <li>{@link #snapshot} and {@link #assignments} describe a summary by path text, so that two
 * summaries with different node keys can be compared: a maintained one and one built from scratch
 * for the same document.</li>
 * </ul>
 */
public final class PathSummaryOracle {

  private PathSummaryOracle() {}

  /** One path class as a fresh build must reproduce it. */
  public record Entry(NodeKind kind, QNm name, int level, long references, long children) {
  }

  /**
   * Every stored link of the summary resolves, in both directions.
   *
   * @param summary the summary to check; its cursor is left on the document root
   * @param storedChildCounts whether the resource stores child counts
   * @param context what the caller just did, for the failure message
   */
  public static void assertLinksResolve(final PathSummaryReader summary, final boolean storedChildCounts,
      final String context) {
    summary.moveToDocumentRoot();
    final LongArrayList stack = new LongArrayList();
    stack.add(summary.getNodeKey());
    while (!stack.isEmpty()) {
      final long parent = stack.removeLong(stack.size() - 1);
      assertTrue(summary.moveTo(parent), context + ": path node " + parent + " is gone");
      final int parentLevel = summary.getLevel();
      if (!summary.hasFirstChild()) {
        if (storedChildCounts) {
          assertEquals(0, summary.getChildCount(), context + ": child count of path node " + parent);
        }
        continue;
      }
      long child = summary.getFirstChildKey();
      long expectedLeft = Fixed.NULL_NODE_KEY.getStandardProperty();
      long children = 0;
      while (child != Fixed.NULL_NODE_KEY.getStandardProperty()) {
        assertTrue(summary.moveTo(child),
            context + ": path node " + parent + " links to removed path node " + child + " as a child");
        final PathNode node = summary.getPathNode();
        assertEquals(parent, node.getParentKey(), context + ": parent of path node " + child);
        assertEquals(expectedLeft, node.getLeftSiblingKey(), context + ": left sibling of path node " + child);
        assertEquals(parentLevel + 1, node.getLevel(), context + ": level of path node " + child);
        assertTrue(node.getReferences() > 0, context + ": path node " + child + " is referenced by nothing");
        assertEquals(child, summary.findChild(parent, summary.getName(), node.getPathKind()),
            context + ": child lookup of path node " + child + " " + summary.getName());
        stack.add(child);
        children++;
        expectedLeft = child;
        child = node.getRightSiblingKey();
      }
      if (storedChildCounts) {
        assertTrue(summary.moveTo(parent));
        assertEquals(children, summary.getChildCount(), context + ": child count of path node " + parent);
      }
    }
    summary.moveToDocumentRoot();
  }

  /**
   * Every record with a path names a live path node of its kind and name below its parent's path
   * node, and every path node's reference count is the number of records naming it.
   *
   * @param trx a cursor on the document; it is left on the document root
   * @param summary the document's summary
   * @param context what the caller just did, for the failure message
   */
  public static <R extends NodeReadOnlyTrx & NodeCursor> void assertDocumentAgrees(final R trx,
      final PathSummaryReader summary, final String context) {
    final Long2IntOpenHashMap references = new Long2IntOpenHashMap();
    trx.moveToDocumentRoot();
    final DescendantAxis axis = new DescendantAxis(trx);
    while (axis.hasNext()) {
      axis.nextLong();
      final long key = trx.getNodeKey();
      final NodeKind kind = trx.getKind();
      if (hasPath(kind)) {
        checkRecord(trx, summary, references, context);
      }
      if (trx instanceof XmlNodeReadOnlyTrx xml && kind == NodeKind.ELEMENT) {
        for (int i = 0, n = xml.getNamespaceCount(); i < n; i++) {
          assertTrue(xml.moveToNamespace(i));
          checkRecord(trx, summary, references, context);
          assertTrue(xml.moveTo(key));
        }
        for (int i = 0, n = xml.getAttributeCount(); i < n; i++) {
          assertTrue(xml.moveToAttribute(i));
          checkRecord(trx, summary, references, context);
          assertTrue(xml.moveTo(key));
        }
      }
    }
    summary.moveToDocumentRoot();
    final DescendantAxis paths = new DescendantAxis(summary);
    while (paths.hasNext()) {
      final long pathNodeKey = paths.nextLong();
      final int expected = references.get(pathNodeKey);
      assertEquals(expected, summary.getReferences(),
          context + ": reference count of path node " + pathNodeKey + " " + summary.getPath());
    }
    summary.moveToDocumentRoot();
    trx.moveToDocumentRoot();
  }

  private static boolean hasPath(final NodeKind kind) {
    return kind == NodeKind.ELEMENT || kind == NodeKind.PROCESSING_INSTRUCTION || kind == NodeKind.ARRAY
        || kind.isFusedAnyNamed();
  }

  private static <R extends NodeReadOnlyTrx & NodeCursor> void checkRecord(final R trx, final PathSummaryReader summary,
      final Long2IntOpenHashMap references, final String context) {
    final long key = trx.getNodeKey();
    final NodeKind kind = trx.getKind();
    final long pathNodeKey = trx.getPathNodeKey();
    final String record = context + ": " + kind + " " + key + " " + trx.getName();
    assertTrue(summary.moveTo(pathNodeKey), record + " names removed path node " + pathNodeKey);
    references.addTo(pathNodeKey, 1);
    final long fieldPath;
    if (kind == NodeKind.OBJECT_NAMED_ARRAY) {
      // The record names the synthetic array layer; the field's own path class is its parent.
      assertEquals(NodeKind.ARRAY, summary.getPathKind(), record + ": kind of its array path");
      fieldPath = summary.getParentKey();
      references.addTo(fieldPath, 1);
      assertTrue(summary.moveTo(fieldPath), record + " names removed field path node " + fieldPath);
    } else {
      fieldPath = pathNodeKey;
    }
    final NodeKind expectedKind = kind.isFusedAnyNamed()
        ? NodeKind.OBJECT_NAMED_OBJECT
        : kind;
    assertEquals(expectedKind, summary.getPathKind(), record + ": kind of its path node " + fieldPath);
    final QNm expectedName = kind == NodeKind.ARRAY
        ? PathSummaryWriter.ARRAY_PATH_QNM
        : trx.getName();
    assertEquals(expectedName, summary.getName(), record + ": name of its path node " + fieldPath);
    final long parentPath = summary.getParentKey();
    assertEquals(parentPathOf(trx), parentPath, record + ": parent of its path node " + fieldPath);
    assertTrue(trx.moveTo(key));
  }

  /** The path node a record's path hangs below: the one of the closest ancestor that has a path. */
  private static <R extends NodeReadOnlyTrx & NodeCursor> long parentPathOf(final R trx) {
    final long key = trx.getNodeKey();
    trx.moveToParent();
    while (trx.getKind() == NodeKind.OBJECT) {
      trx.moveToParent();
    }
    final long parentPath = trx.getKind() == NodeKind.XML_DOCUMENT || trx.getKind() == NodeKind.JSON_DOCUMENT
        ? Fixed.DOCUMENT_NODE_KEY.getStandardProperty()
        : trx.getPathNodeKey();
    trx.moveTo(key);
    return parentPath;
  }

  /**
   * The summary by path text: kind, name, level, references and children of each path class.
   *
   * @param summary the summary; its cursor is left on the document root
   * @return path text, prefixed by the kind, to the path class
   */
  public static Map<String, Entry> snapshot(final PathSummaryReader summary) {
    summary.moveToDocumentRoot();
    final Map<String, Entry> paths = new TreeMap<>();
    final DescendantAxis axis = new DescendantAxis(summary);
    while (axis.hasNext()) {
      axis.nextLong();
      final String path = summary.getPathKind() + " " + summary.getPath();
      final Entry entry = new Entry(summary.getPathKind(), summary.getName(), summary.getLevel(),
          summary.getReferences(), summary.getChildCount());
      if (paths.put(path, entry) != null) {
        fail("two path classes for " + path);
      }
    }
    summary.moveToDocumentRoot();
    return paths;
  }

  /**
   * The path text each record of the document is assigned, in document order.
   *
   * @param trx a cursor on the document; it is left on the document root
   * @param summary the document's summary
   * @return one line per record with a path
   */
  public static <R extends NodeReadOnlyTrx & NodeCursor> List<String> assignments(final R trx,
      final PathSummaryReader summary) {
    trx.moveToDocumentRoot();
    final List<String> paths = new ArrayList<>();
    final DescendantAxis axis = new DescendantAxis(trx);
    while (axis.hasNext()) {
      axis.nextLong();
      final long key = trx.getNodeKey();
      if (hasPath(trx.getKind())) {
        paths.add(assignment(trx, summary));
      }
      if (trx instanceof XmlNodeReadOnlyTrx xml && trx.getKind() == NodeKind.ELEMENT) {
        // XML does not order an element's namespaces and attributes, and a parser need not keep
        // the order of the text it reads.
        final List<String> nonStructural = new ArrayList<>();
        for (int i = 0, n = xml.getNamespaceCount(); i < n; i++) {
          assertTrue(xml.moveToNamespace(i));
          nonStructural.add(assignment(trx, summary));
          assertTrue(xml.moveTo(key));
        }
        for (int i = 0, n = xml.getAttributeCount(); i < n; i++) {
          assertTrue(xml.moveToAttribute(i));
          nonStructural.add(assignment(trx, summary));
          assertTrue(xml.moveTo(key));
        }
        nonStructural.sort(null);
        paths.addAll(nonStructural);
      }
    }
    trx.moveToDocumentRoot();
    summary.moveToDocumentRoot();
    return paths;
  }

  private static <R extends NodeReadOnlyTrx & NodeCursor> String assignment(final R trx,
      final PathSummaryReader summary) {
    if (!summary.moveTo(trx.getPathNodeKey())) {
      return trx.getKind() + " -> removed path node " + trx.getPathNodeKey();
    }
    return trx.getKind() + " -> " + summary.getPathKind() + " " + summary.getPath();
  }

  /**
   * Both checks of a live summary at once.
   *
   * @param trx a cursor on the document
   * @param summary the document's summary
   * @param storedChildCounts whether the resource stores child counts
   * @param context what the caller just did
   */
  public static <R extends NodeReadOnlyTrx & NodeCursor> void assertConsistent(final R trx,
      final PathSummaryReader summary, final boolean storedChildCounts, final String context) {
    assertLinksResolve(summary, storedChildCounts, context);
    assertDocumentAgrees(trx, summary, context);
  }

  private static final String FRESH = "fresh-build";

  /**
   * The maintained summary of an XML writer equals the one a fresh resource builds for the same
   * document: the same path classes with the same kinds, levels, reference counts and children, and
   * every record assigned the same path. Reads the writer's uncommitted state.
   *
   * @param database the writer's database, where a scratch resource is built and removed again
   * @param writer the writer
   * @param context what the caller just did
   */
  public static void assertXmlMatchesFresh(final Database<XmlResourceSession> database, final XmlNodeTrx writer,
      final String context) {
    final Map<String, Entry> live = snapshot(writer.getPathSummary());
    final List<String> paths = assignments(writer, writer.getPathSummary());
    final String text = xmlText(writer);
    database.createResource(ResourceConfiguration.newBuilder(FRESH).buildPathSummary(true).build());
    try {
      try (final XmlResourceSession session = database.beginResourceSession(FRESH);
          final XmlNodeTrx fresh = session.beginNodeTrx()) {
        if (!text.isEmpty()) {
          fresh.insertSubtreeAsFirstChild(XmlShredder.createStringReader(text), XmlNodeTrx.Commit.No);
        }
        assertEquals(snapshot(fresh.getPathSummary()), live, context + ": path classes against a fresh build");
        assertEquals(assignments(fresh, fresh.getPathSummary()), paths,
            context + ": assigned paths against a fresh build");
        fresh.rollback();
      }
    } finally {
      database.removeResource(FRESH);
    }
  }

  /**
   * The JSON twin of {@link #assertXmlMatchesFresh}.
   *
   * @param database the writer's database, where a scratch resource is built and removed again
   * @param writer the writer
   * @param context what the caller just did
   */
  public static void assertJsonMatchesFresh(final Database<JsonResourceSession> database, final JsonNodeTrx writer,
      final String context) {
    final Map<String, Entry> live = snapshot(writer.getPathSummary());
    final List<String> paths = assignments(writer, writer.getPathSummary());
    final StringWriter text = new StringWriter();
    writer.moveToDocumentRoot();
    final boolean empty = !writer.hasFirstChild();
    if (!empty) {
      new JsonSerializer.Builder(writer, text).build().call();
    }
    database.createResource(ResourceConfiguration.newBuilder(FRESH).buildPathSummary(true).build());
    try {
      try (final JsonResourceSession session = database.beginResourceSession(FRESH);
          final JsonNodeTrx fresh = session.beginNodeTrx()) {
        if (!empty) {
          fresh.insertSubtreeAsFirstChild(JsonShredder.createStringReader(text.toString()), JsonNodeTrx.Commit.NO);
        }
        assertEquals(snapshot(fresh.getPathSummary()), live,
            context + ": path classes against a fresh build of " + text);
        assertEquals(assignments(fresh, fresh.getPathSummary()), paths,
            context + ": assigned paths against a fresh build of " + text);
        fresh.rollback();
      }
    } finally {
      database.removeResource(FRESH);
    }
  }

  /**
   * The document as XML text, read through any cursor, also an uncommitted writer's.
   *
   * @param trx the cursor; it is left on the document root
   * @return the document's text
   */
  public static String xmlText(final XmlNodeReadOnlyTrx trx) {
    final StringBuilder text = new StringBuilder();
    trx.moveToDocumentRoot();
    if (trx.moveToFirstChild()) {
      do {
        appendXml(trx, text);
      } while (trx.moveToRightSibling());
    }
    trx.moveToDocumentRoot();
    return text.toString();
  }

  private static void appendXml(final XmlNodeReadOnlyTrx trx, final StringBuilder text) {
    final long key = trx.getNodeKey();
    switch (trx.getKind()) {
      case ELEMENT -> {
        final String name = qualified(trx.getName());
        text.append('<').append(name);
        for (int i = 0, n = trx.getNamespaceCount(); i < n; i++) {
          assertTrue(trx.moveToNamespace(i));
          final QNm namespace = trx.getName();
          text.append(" xmlns");
          if (namespace.getPrefix() != null && !namespace.getPrefix().isEmpty()) {
            text.append(':').append(namespace.getPrefix());
          }
          text.append("=\"").append(escape(namespace.getNamespaceURI())).append('"');
          assertTrue(trx.moveTo(key));
        }
        for (int i = 0, n = trx.getAttributeCount(); i < n; i++) {
          assertTrue(trx.moveToAttribute(i));
          text.append(' ').append(qualified(trx.getName())).append("=\"").append(escape(trx.getValue())).append('"');
          assertTrue(trx.moveTo(key));
        }
        text.append('>');
        if (trx.moveToFirstChild()) {
          do {
            appendXml(trx, text);
          } while (trx.moveToRightSibling());
          assertTrue(trx.moveTo(key));
        }
        text.append("</").append(name).append('>');
      }
      case TEXT -> text.append(escape(trx.getValue()));
      case COMMENT -> text.append("<!--").append(trx.getValue()).append("-->");
      case PROCESSING_INSTRUCTION ->
        text.append("<?").append(trx.getName().getLocalName()).append(' ').append(trx.getValue()).append("?>");
      default -> fail("unexpected record kind " + trx.getKind());
    }
  }

  private static String qualified(final QNm name) {
    return name.getPrefix() == null || name.getPrefix().isEmpty()
        ? name.getLocalName()
        : name.getPrefix() + ":" + name.getLocalName();
  }

  private static String escape(final String value) {
    return value.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;").replace("\"", "&quot;");
  }
}
