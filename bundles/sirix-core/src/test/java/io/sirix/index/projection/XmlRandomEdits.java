/*
 * Copyright (c) 2027, SirixDB. All rights reserved.
 */
package io.sirix.index.projection;

import io.brackit.query.atomic.QNm;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.node.NodeKind;
import io.sirix.service.xml.shredder.XmlShredder;

import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.Set;

/**
 * Random documents over few names and texts, so that records, fields and nesting come and go often.
 */
public final class XmlRandomEdits {

  private static final String[] ELEMENTS = {"r", "r", "n", "s", "d", "e", "x"};
  private static final String[] ATTRIBUTES = {"id", "s", "p"};
  private static final String[] TEXTS = {"1", "2", "7", "10", " 3 ", "007", "1.5", "1.50", "x", "", "-0", "a b", "1e2",
      "9007199254740993", "1d", "INF", "+5", "0x1p3", "\u0663", "2026-01-02T03:04:05", "2026-01-02T03:04:05Z", "true"};

  private final Random random;

  public XmlRandomEdits(final Random random) {
    this.random = random;
  }

  public String document(final StringBuilder history) {
    final String document = element("rs", 0);
    history.append(document).append(' ');
    return document;
  }

  private String element(final String name, final int depth) {
    final StringBuilder xml = new StringBuilder("<").append(name);
    for (final String attribute : ATTRIBUTES) {
      if (random.nextInt(3) == 0) {
        xml.append(' ').append(attribute).append("=\"").append(pick(TEXTS)).append('"');
      }
    }
    xml.append('>');
    for (int child = random.nextInt(depth == 0
        ? 7
        : 4); child > 0; child--) {
      if (depth < 5 && random.nextInt(3) != 0) {
        xml.append(element(depth == 0 && random.nextInt(4) != 0
            ? "r"
            : pick(ELEMENTS), depth + 1));
      } else {
        xml.append(random.nextInt(6) == 0
            ? "<!--c-->"
            : pick(TEXTS));
      }
    }
    return xml.append("</").append(name).append('>').toString();
  }

  /** One edit at a random place; a place where the edit is not possible is left as it is. */
  public void apply(final XmlNodeTrx trx, final StringBuilder history) {
    final List<Long> elements = keys(trx, Set.of(NodeKind.ELEMENT));
    final long root = elements.get(0);
    final long element = elements.get(random.nextInt(elements.size()));
    final QNm name = new QNm(pick(ELEMENTS));
    final String text = pick(TEXTS);
    trx.moveTo(element);
    final int edit = random.nextInt(14);
    switch (edit) {
      case 0 -> trx.insertElementAsFirstChild(name);
      case 1 -> {
        if (element != root) {
          trx.insertElementAsRightSibling(name);
        }
      }
      case 2 -> {
        if (element != root) {
          trx.insertElementAsLeftSibling(name);
        }
      }
      case 3 -> {
        if (!text.isEmpty()) {
          trx.insertTextAsFirstChild(text);
        }
      }
      case 4 -> {
        if (element != root && !text.isEmpty()) {
          trx.insertTextAsRightSibling(text);
        }
      }
      case 5 -> trx.insertAttribute(new QNm(pick(ATTRIBUTES)), text);
      case 6, 7 -> {
        if (moveToOther(trx, root, NodeKind.ELEMENT, NodeKind.TEXT, NodeKind.ATTRIBUTE, NodeKind.COMMENT)) {
          history.append(trx.getNodeKey()).append(' ');
          trx.remove();
        }
      }
      case 8, 9 -> {
        if (moveToOther(trx, root, NodeKind.TEXT, NodeKind.ATTRIBUTE)
            && !(text.isEmpty() && trx.getKind() == NodeKind.TEXT)) {
          history.append(trx.getNodeKey()).append(' ');
          trx.setValue(text);
        }
      }
      case 10 -> rename(trx, root, name, history);
      case 11 -> move(trx, root, element, history);
      case 12 -> {
        if (element != root) {
          final String content = element(name.getLocalName(), 2);
          history.append(content);
          trx.replaceNode(XmlShredder.createStringReader(content));
        }
      }
      default -> {
        final String content = element(name.getLocalName(), 1 + random.nextInt(3));
        history.append(content);
        if (element == root || random.nextBoolean()) {
          trx.insertSubtreeAsFirstChild(XmlShredder.createStringReader(content), XmlNodeTrx.Commit.No);
        } else {
          trx.insertSubtreeAsRightSibling(XmlShredder.createStringReader(content), XmlNodeTrx.Commit.No);
        }
      }
    }
    history.append("edit ")
           .append(edit)
           .append(" at ")
           .append(element)
           .append(' ')
           .append(name)
           .append(" '")
           .append(text)
           .append("'; ");
  }

  private void rename(final XmlNodeTrx trx, final long root, final QNm name, final StringBuilder history) {
    if (!moveToOther(trx, root, NodeKind.ELEMENT, NodeKind.ATTRIBUTE)) {
      return;
    }
    final long renamed = trx.getNodeKey();
    QNm to = name;
    if (trx.getKind() == NodeKind.ATTRIBUTE) {
      to = new QNm(pick(ATTRIBUTES));
      trx.moveToParent();
      final long owner = trx.getNodeKey();
      for (int index = 0; index < trx.getAttributeCount(); index++) {
        trx.moveToAttribute(index);
        if (trx.getName().equals(to)) {
          return;
        }
        trx.moveTo(owner);
      }
      trx.moveTo(renamed);
    }
    history.append(renamed).append(" to ").append(to).append(' ');
    trx.setName(to);
  }

  private void move(final XmlNodeTrx trx, final long root, final long target, final StringBuilder history) {
    if (!moveToOther(trx, root, NodeKind.ELEMENT, NodeKind.TEXT)) {
      return;
    }
    final long moved = trx.getNodeKey();
    trx.moveTo(target);
    while (trx.getNodeKey() != root) {
      if (trx.getNodeKey() == moved) {
        return;
      }
      trx.moveToParent();
    }
    trx.moveTo(target);
    history.append(moved).append(' ');
    switch (target == root
        ? 0
        : random.nextInt(3)) {
      case 0 -> trx.moveSubtreeToFirstChild(moved);
      case 1 -> trx.moveSubtreeToRightSibling(moved);
      default -> trx.moveSubtreeToLeftSibling(moved);
    }
  }

  private boolean moveToOther(final XmlNodeTrx trx, final long root, final NodeKind... kinds) {
    final List<Long> keys = keys(trx, Set.of(kinds));
    keys.remove(root);
    return !keys.isEmpty() && trx.moveTo(keys.get(random.nextInt(keys.size())));
  }

  private static List<Long> keys(final XmlNodeReadOnlyTrx trx, final Set<NodeKind> kinds) {
    final List<Long> keys = new ArrayList<>();
    trx.moveToDocumentRoot();
    collect(trx, kinds, keys);
    return keys;
  }

  private static void collect(final XmlNodeReadOnlyTrx trx, final Set<NodeKind> kinds, final List<Long> keys) {
    final long node = trx.getNodeKey();
    if (kinds.contains(trx.getKind())) {
      keys.add(node);
    }
    if (kinds.contains(NodeKind.ATTRIBUTE) && trx.getKind() == NodeKind.ELEMENT) {
      for (int index = 0; index < trx.getAttributeCount(); index++) {
        trx.moveToAttribute(index);
        keys.add(trx.getNodeKey());
        trx.moveTo(node);
      }
    }
    if (trx.moveToFirstChild()) {
      do {
        collect(trx, kinds, keys);
      } while (trx.moveToRightSibling());
      trx.moveTo(node);
    }
  }

  private String pick(final String[] choices) {
    return choices[random.nextInt(choices.length)];
  }
}
