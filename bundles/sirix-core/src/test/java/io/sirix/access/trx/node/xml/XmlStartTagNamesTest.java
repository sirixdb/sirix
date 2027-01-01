/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.access.trx.node.xml;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.brackit.query.atomic.QNm;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.exception.XmlNameConflictException;
import io.sirix.node.NodeKind;
import io.sirix.service.xml.shredder.XmlShredder;
import io.sirix.spec.Verifies;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Renames every node of many start tags to every name of a small pool and compares the answer with
 * a plain model of what an XML start tag may hold: a prefix stands for one namespace, an attribute
 * name occurs once, and a prefix is declared once.
 */
final class XmlStartTagNamesTest {
  private static final String[] ELEMENTS = {"a", "p:a"};
  private static final String[] DECLARATIONS =
      {"", "xmlns:p='u'", "xmlns:p='w'", "xmlns:q='v'", "xmlns='z'", "xmlns=''", "xmlns:p='u' xmlns:q='w'", "xmlns:s='u'"};
  private static final String[] ATTRIBUTES = {"", "a='1'", "b='1'", "p:b='1'", "b='1' c='2'", "p:b='1' b='2'",
      "p:b='1' q:b='2'", "b='1' q:c='2'", "p:b='1' p:c='2'"};
  private static final QNm[] NAMES =
      {new QNm("a"), new QNm("b"), new QNm("d"), new QNm("u", "p", "a"), new QNm("u", "p", "b"), new QNm("w", "p", "b"),
          new QNm("v", "q", "b"), new QNm("u", "q", "b"), new QNm("u", "s", "c")};
  private static final QNm[] BINDINGS = {new QNm("u", "p", ""), new QNm("w", "p", ""), new QNm("v", "q", ""),
      new QNm("u", "q", ""), new QNm("u", "s", ""), new QNm("t", "x", ""), new QNm("z", "", ""), new QNm("", "", "")};

  @TempDir
  Path directory;

  /** One name of a start tag. */
  private record Named(long key, NodeKind kind, QNm name) {
  }

  private static List<Named> tag(final XmlNodeTrx writer, final long element) {
    final List<Named> names = new ArrayList<>();
    writer.moveTo(element);
    names.add(new Named(element, NodeKind.ELEMENT, writer.getName()));
    for (int i = 0, count = writer.getNamespaceCount(); i < count; i++) {
      assertTrue(writer.moveToNamespace(i));
      names.add(new Named(writer.getNodeKey(), NodeKind.NAMESPACE, writer.getName()));
      writer.moveTo(element);
    }
    for (int i = 0, count = writer.getAttributeCount(); i < count; i++) {
      assertTrue(writer.moveToAttribute(i));
      names.add(new Named(writer.getNodeKey(), NodeKind.ATTRIBUTE, writer.getName()));
      writer.moveTo(element);
    }
    return names;
  }

  /** Whether {@code name} may stand in the place of {@code changed} beside the other names. */
  private static boolean allowed(final List<Named> tag, final Named changed, final QNm name) {
    for (final Named other : tag) {
      if (other.key == changed.key) {
        continue;
      }
      final boolean sameNamespace = other.name.getNamespaceURI().equals(name.getNamespaceURI());
      if (changed.kind == NodeKind.ATTRIBUTE && other.kind == NodeKind.ATTRIBUTE && sameNamespace
          && other.name.getLocalName().equals(name.getLocalName())) {
        return false;
      }
      // An attribute without a prefix has no namespace, whatever the default one is.
      final boolean bothBind = (changed.kind != NodeKind.ATTRIBUTE || !name.getPrefix().isEmpty())
          && (other.kind != NodeKind.ATTRIBUTE || !other.name.getPrefix().isEmpty());
      if (bothBind && other.name.getPrefix().equals(name.getPrefix())
          && (!sameNamespace || changed.kind == NodeKind.NAMESPACE && other.kind == NodeKind.NAMESPACE)) {
        return false;
      }
    }
    return true;
  }

  private static String text(final List<Named> tag) {
    final StringBuilder text = new StringBuilder();
    for (final Named named : tag) {
      text.append(' ')
          .append(named.kind)
          .append(' ')
          .append(named.name.getPrefix())
          .append('{')
          .append(named.name.getNamespaceURI())
          .append('}')
          .append(named.name.getLocalName());
    }
    return text.toString();
  }

  private static String text(final QNm name) {
    return name.getPrefix() + "{" + name.getNamespaceURI() + "}" + name.getLocalName();
  }

  @Test
  @Verifies("TXN-921")
  void aRenameIsAcceptedExactlyWhereTheStartTagStaysWellFormed() {
    final StringBuilder document = new StringBuilder("<r xmlns:p='u' xmlns:q='v'>");
    int elements = 0;
    for (final String element : ELEMENTS) {
      for (final String declarations : DECLARATIONS) {
        for (final String attributes : ATTRIBUTES) {
          document.append('<').append(element).append(' ').append(declarations).append(' ').append(attributes);
          document.append("/>");
          elements++;
        }
      }
    }
    document.append("</r>");
    final Path path = directory.resolve("names");
    Databases.createXmlDatabase(new DatabaseConfiguration(path));
    try (final Database<XmlResourceSession> database = Databases.openXmlDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder("data").build());
      try (final XmlResourceSession session = database.beginResourceSession("data");
          final XmlNodeTrx writer = session.beginNodeTrx()) {
        writer.insertSubtreeAsFirstChild(XmlShredder.createStringReader(document.toString()), XmlNodeTrx.Commit.No);
        writer.commit();
        writer.moveToDocumentRoot();
        writer.moveToFirstChild();
        writer.moveToFirstChild();
        int accepted = 0;
        int refused = 0;
        long element = writer.getNodeKey();
        for (int i = 0; i < elements; i++) {
          final List<Named> tag = tag(writer, element);
          for (final Named changed : tag) {
            for (final QNm name : changed.kind == NodeKind.NAMESPACE
                ? BINDINGS
                : NAMES) {
              if (allowed(tag, changed, name)) {
                rename(writer, tag, changed, name);
                accepted++;
              } else {
                refuse(writer, element, tag, changed, name);
                refused++;
              }
            }
          }
          writer.moveTo(element);
          writer.moveToRightSibling();
          element = writer.getNodeKey();
        }
        assertTrue(accepted > 500 && refused > 500, accepted + " accepted, " + refused + " refused");
        writer.rollback();
      }
    }
  }

  private static void rename(final XmlNodeTrx writer, final List<Named> tag, final Named changed, final QNm name) {
    final String context = text(tag) + " <- " + changed.kind + " " + text(name);
    final boolean same = text(changed.name).equals(text(name));
    writer.moveTo(changed.key);
    final long sequence = writer.getMutationSequence();
    writer.setName(name);
    assertEquals(changed.key, writer.getNodeKey(), context);
    assertEquals(text(name), text(writer.getName()), context);
    assertEquals(!same, writer.getMutationSequence() > sequence, context);
    writer.setName(changed.name);
    assertEquals(text(changed.name), text(writer.getName()), context);
  }

  private static void refuse(final XmlNodeTrx writer, final long element, final List<Named> tag, final Named changed,
      final QNm name) {
    final String context = text(tag) + " <- " + changed.kind + " " + text(name);
    writer.moveTo(changed.key);
    final long sequence = writer.getMutationSequence();
    assertThrows(XmlNameConflictException.class, () -> writer.setName(name), context);
    if (changed.kind == NodeKind.ATTRIBUTE) {
      assertThrows(XmlNameConflictException.class, () -> ((InternalXmlNodeTrx) writer).replaceAttribute(name, "other"),
          context);
    }
    assertEquals(changed.key, writer.getNodeKey(), context);
    assertEquals(sequence, writer.getMutationSequence(), context);
    assertEquals(tag, tag(writer, element), context);
  }
}
