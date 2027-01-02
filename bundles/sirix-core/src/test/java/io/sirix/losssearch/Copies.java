/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.losssearch;

import io.sirix.access.trx.page.NodeStorageEngineReader;
import io.sirix.api.NodeCursor;
import io.sirix.api.NodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.index.IndexType;
import io.sirix.losssearch.Checker.Wrong;
import io.sirix.losssearch.Model.Rec;
import io.sirix.node.NodeKind;
import io.sirix.node.SirixDeweyID;
import io.sirix.node.interfaces.DataRecord;
import io.sirix.node.interfaces.FlyweightNode;
import io.sirix.node.interfaces.NameNode;
import io.sirix.node.interfaces.Node;
import io.sirix.node.interfaces.StructNode;
import io.sirix.node.interfaces.ValueNode;
import io.sirix.node.xml.ElementNode;
import io.sirix.page.KeyValueLeafPage;
import io.sirix.settings.Constants;

import java.util.Random;

/**
 * FMT-272, rule 8: nodes that a reader gives for a key, and that are asked when the reader has gone on. Each answer is the
 * one of the record, or the copy says that its page was given back. A copy that was unbound before always answers.
 */
final class Copies {

  private static final int KEPT = 64;

  private record Copy(DataRecord node, Rec rec, long hash, SirixDeweyID label, String name, XmlNodeReadOnlyTrx names, NodeKind kind, boolean apart,
       String where) {
  }

  private final Copy[] kept = new Copy[KEPT];
  private final Random random;
  private final boolean childCount;
  private final boolean descendants;
  private final boolean labels;
  long asked;
  long gone;

  Copies(final Random random, final boolean childCount, final boolean descendants, final boolean labels) {
    this.random = random;
    this.childCount = childCount;
    this.descendants = descendants;
    this.labels = labels;
  }

  /** Takes a copy of the record on which the reader stands, now and then, and asks the one that had its place. */
  <R extends NodeReadOnlyTrx & NodeCursor> void take(final R trx, final Rec rec, final String where) {
    if (random.nextInt(4) != 0) {
      return;
    }
    final long hash = trx.getHash();
    final SirixDeweyID label = labels
        ? trx.getDeweyID()
        : null;
    final XmlNodeReadOnlyTrx names = (XmlNodeReadOnlyTrx) trx;
    final String name = rec.kind() == Model.NAMESPACE || rec.name() == null
        ? null
        : names.getName().getLocalName();
    final DataRecord node = trx.getStorageEngineReader().getRecord(rec.key(), IndexType.DOCUMENT, -1);
    if (node == null) {
      throw new Wrong(where + ": no copy of " + Model.brief(rec));
    }
    // A node out of a slotted page is good as long as the reader holds that page; the newest pages are slotted in memory.
    final KeyValueLeafPage page = ((NodeStorageEngineReader) trx.getStorageEngineReader()).getCurrentPage();
    final boolean apart = random.nextInt(4) == 0 || page == null || !page.holdsRows();
    if (apart && node instanceof final FlyweightNode bound) {
      bound.unbind();
    }
    final int place = random.nextInt(KEPT);
    final Copy before = kept[place];
    kept[place] = new Copy(node, rec, hash, label, name, names, trx.getKind(), apart, where);
    if (before != null) {
      ask(before);
    }
  }

  void askAll() {
    for (int i = 0; i < KEPT; i++) {
      final Copy copy = kept[i];
      kept[i] = null;
      if (copy != null) {
        ask(copy);
      }
    }
  }

  private void ask(final Copy copy) {
    asked++;
    try {
      // What is asked first decides what the copy has read of its page when the page goes.
      final int first = random.nextInt(5);
      for (int i = 0; i < 5; i++) {
        question(copy, (first + i) % 5);
      }
    } catch (final IllegalStateException e) {
      if (copy.apart || !String.valueOf(e.getMessage()).contains("was given back")) {
        throw e;
      }
      gone++;
    }
  }

  private void question(final Copy copy, final int which) {
    final Rec rec = copy.rec;
    final String at = copy.where + ", copy of " + rec.key() + ": ";
    final DataRecord node = copy.node;
    switch (which) {
      case 0 -> {
        Checker.same(rec.key(), node.getNodeKey(), at + "key");
        Checker.same(rec.parent(), ((Node) node).getParentKey(), at + "parent");
        if (rec.kind() < Model.ATTRIBUTE && node instanceof final StructNode struct) {
          Checker.same(rec.left(), struct.getLeftSiblingKey(), at + "left sibling");
          Checker.same(rec.right(), struct.getRightSiblingKey(), at + "right sibling");
        }
      }
      case 1 -> {
        if (node instanceof final ElementNode element) {
          Checker.same(rec.first(), element.getFirstChildKey(), at + "first child");
          // A record does not always store its last child; the cursor goes there and looks (TXN-909).
          if (element.hasLastChild()) {
            Checker.same(rec.last(), element.getLastChildKey(), at + "last child");
          }
          if (childCount) {
            Checker.same(rec.childCount(), element.getChildCount(), at + "child count");
          }
          if (descendants) {
            Checker.same(rec.descendants(), element.getDescendantCount(), at + "descendant count");
          }
        }
      }
      case 2 -> {
        if (node instanceof final ValueNode valued) {
          Checker.same(rec.value(), new String(valued.getRawValue(), Constants.DEFAULT_ENCODING), at + "value");
        }
        if (copy.name != null && node instanceof final NameNode named) {
          Checker.same(copy.name, copy.names.getStorageEngineReader().getName(named.getLocalNameKey(), copy.kind), at + "name");
        }
      }
      case 3 -> {
        // The cursor adds the texts of the names, which a record of these kinds does not know.
        if (rec.kind() == Model.ELEMENT || rec.kind() == Model.TEXT || rec.kind() == Model.COMMENT) {
          Checker.same(copy.hash, ((Node) node).getHash(), at + "hash");
        }
        if (!rec.vague()) {
          Checker.same(rec.lastModified() + "/" + rec.previous(),
              node.getLastModifiedRevisionNumber() + "/" + node.getPreviousRevisionNumber(),
              at + "last modified/previous revision");
        }
      }
      default -> {
        if (labels) {
          Checker.same(copy.label, ((Node) node).getDeweyID(), at + "label");
        }
      }
    }
  }
}
