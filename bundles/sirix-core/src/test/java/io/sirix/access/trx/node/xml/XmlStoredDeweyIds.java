/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */

package io.sirix.access.trx.node.xml;

import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.node.NodeKind;
import io.sirix.node.SirixDeweyID;

import java.util.LinkedHashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * JAPI-305 stated on a whole XML document: reads every DeweyID in document order, which it takes
 * from the child and sibling links and the stored order of namespaces and attributes, and checks
 * that the DeweyIDs rise strictly along it and that each lies below the one of its parent. Strictly
 * rising implies distinct.
 */
public final class XmlStoredDeweyIds {

  private final XmlNodeReadOnlyTrx rtx;
  private final String when;
  private final Map<Long, SirixDeweyID> ids = new LinkedHashMap<>();
  private SirixDeweyID previous;

  private XmlStoredDeweyIds(final XmlNodeReadOnlyTrx rtx, final String when) {
    this.rtx = rtx;
    this.when = when;
  }

  /**
   * Checks the document the transaction reads.
   *
   * @param rtx the transaction; its cursor is left where it was
   * @param when names the state that is checked in a failure
   * @return the DeweyID of every node by node key, in document order
   */
  public static Map<Long, SirixDeweyID> assertFollowDocument(final XmlNodeReadOnlyTrx rtx, final String when) {
    final long cursor = rtx.getNodeKey();
    final XmlStoredDeweyIds check = new XmlStoredDeweyIds(rtx, when);
    assertTrue(rtx.moveToDocumentRoot());
    final SirixDeweyID root = check.visit();
    assertEquals(SirixDeweyID.newRootID(), root, when);
    check.children(root);
    assertTrue(rtx.moveTo(cursor));
    return check.ids;
  }

  private void children(final SirixDeweyID parent) {
    final long key = rtx.getNodeKey();
    for (boolean found = rtx.moveToFirstChild(); found; found = rtx.moveToRightSibling()) {
      final SirixDeweyID id = visit();
      assertEquals(parent, id.getParent(), () -> when + ": child " + rtx.getNodeKey() + " has " + id);
      if (rtx.getKind() == NodeKind.ELEMENT) {
        nonStructural(id);
        children(id);
      }
    }
    assertTrue(rtx.moveTo(key));
  }

  private void nonStructural(final SirixDeweyID element) {
    final long key = rtx.getNodeKey();
    for (int i = 0, count = rtx.getNamespaceCount(); i < count; i++) {
      assertTrue(rtx.moveToNamespace(i));
      final SirixDeweyID id = visit();
      assertEquals(element, id.getParent(), () -> when + ": namespace " + rtx.getNodeKey() + " has " + id);
      assertTrue(rtx.moveTo(key));
    }
    for (int i = 0, count = rtx.getAttributeCount(); i < count; i++) {
      assertTrue(rtx.moveToAttribute(i));
      final SirixDeweyID id = visit();
      assertTrue(id.isAttributeOf(element),
          () -> when + ": attribute " + rtx.getNodeKey() + " has " + id + " in element " + element);
      assertTrue(rtx.moveTo(key));
    }
  }

  private SirixDeweyID visit() {
    final long key = rtx.getNodeKey();
    final SirixDeweyID id = rtx.getDeweyID();
    assertNotNull(id, () -> when + ": node " + key + " has no DeweyID");
    if (previous != null) {
      assertTrue(previous.compareTo(id) < 0,
          () -> when + ": node " + key + " has " + id + " but follows " + previous + " in the document");
      assertTrue(SirixDeweyID.compare(previous.toBytes(), id.toBytes()) < 0,
          () -> when + ": the bytes of " + id + " do not follow those of " + previous);
    }
    previous = id;
    ids.put(key, id);
    return id;
  }
}
