/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.access.node.xml;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.brackit.query.atomic.QNm;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.node.SirixDeweyID;
import io.sirix.service.xml.shredder.XmlShredder;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Consumer;
import java.util.stream.Stream;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;

/** A move gives the subtree DeweyIDs in document order, whatever the writer did before it. */
final class XmlMovedSubtreeDeweyIDsTest {

  /** Longer than a page, so its record lies outside of it. */
  private static final String LONG = "long text ".repeat(40_000);

  /** Several elements with attributes and namespaces on one level, and some without. */
  private static final String DOCUMENT = "<r><from><a x='1' y='2' xmlns:p='urn:p' xmlns:q='urn:q'><b z='3'/><c/>"
      + "<d z='4' w='5'/></a><e v='6'><f u='7' xmlns:s='urn:s'/>text" + LONG
      + "<g/></e><h/></from><to><i/><j/></to></r>";

  @TempDir
  Path directory;

  static Stream<Arguments> writers() {
    return Stream.of(before("nothing", _ -> {
    }), before("a commit", XmlNodeTrx::commit), before("two commits", writer -> {
      writer.commit();
      writer.insertCommentAsFirstChild("c");
      writer.commit();
    }), before("a rollback", writer -> {
      writer.commit();
      writer.insertCommentAsFirstChild("c");
      writer.rollback();
    }), before("a revert", writer -> {
      writer.commit();
      writer.insertCommentAsFirstChild("c");
      writer.commit();
      writer.revertTo(1);
    }));
  }

  private static Arguments before(final String name, final Consumer<XmlNodeTrx> steps) {
    return Arguments.of(name, steps);
  }

  @ParameterizedTest(name = "after {0}")
  @MethodSource("writers")
  @Verifies("TXN-921")
  void idsFollowTheDocumentAfterAMove(final String name, final Consumer<XmlNodeTrx> steps) {
    final Path path = directory.resolve("store");
    final List<SirixDeweyID> ids = new ArrayList<>();
    final long rootKey;
    Databases.createXmlDatabase(new DatabaseConfiguration(path));
    try (final Database<XmlResourceSession> database = Databases.openXmlDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder("data").useDeweyIDs(true).build());
      try (final XmlResourceSession session = database.beginResourceSession("data");
          final XmlNodeTrx writer = session.beginNodeTrx()) {
        writer.insertSubtreeAsFirstChild(XmlShredder.createStringReader(DOCUMENT), XmlNodeTrx.Commit.No);
        final long root = writer.getNodeKey();
        steps.accept(writer);
        for (int position = 0; position < 3; position++) {
          final long from = child(writer, child(writer, root, "from"), "a", "e", "h");
          final long to = child(writer, root, "to");
          switch (position) {
            case 0 -> {
              writer.moveTo(to);
              writer.moveSubtreeToFirstChild(from);
            }
            case 1 -> {
              writer.moveTo(child(writer, to, "j"));
              writer.moveSubtreeToLeftSibling(from);
            }
            default -> {
              writer.moveTo(child(writer, to, "j"));
              writer.moveSubtreeToRightSibling(from);
            }
          }
          check(writer, root);
          writer.commit();
          try (final XmlNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx()) {
            check(reader, root);
          }
        }
        writer.moveTo(root);
        collect(writer, ids);
        rootKey = root;
      }
    }
    try (final Database<XmlResourceSession> database = Databases.openXmlDatabase(path);
        final XmlResourceSession session = database.beginResourceSession("data");
        final XmlNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx()) {
      final List<SirixDeweyID> stored = new ArrayList<>();
      reader.moveTo(rootKey);
      collect(reader, stored);
      assertEquals(ids, stored);
    }
  }

  /**
   * Below 300 elements an ID takes some hundred bytes, so the IDs of the subtree outgrow their pages.
   */
  @ParameterizedTest
  @EnumSource(VersioningType.class)
  @Verifies("TXN-921")
  void idsThatOutgrowTheirPageAreStored(final VersioningType versioning) {
    final int depth = 300;
    final String document = "<r><from>" + "<a x='1'><b/>text</a>".repeat(1_500) + "</from></r>";
    final Path path = directory.resolve("store");
    final List<SirixDeweyID> ids = new ArrayList<>();
    final long root;
    Databases.createXmlDatabase(new DatabaseConfiguration(path));
    try (final Database<XmlResourceSession> database = Databases.openXmlDatabase(path)) {
      database.createResource(
          ResourceConfiguration.newBuilder("data").useDeweyIDs(true).versioningApproach(versioning).build());
      try (final XmlResourceSession session = database.beginResourceSession("data");
          final XmlNodeTrx writer = session.beginNodeTrx()) {
        writer.insertSubtreeAsFirstChild(XmlShredder.createStringReader(document), XmlNodeTrx.Commit.No);
        root = writer.getNodeKey();
        writer.commit();
        final long from = child(writer, root, "from");
        writer.insertElementAsRightSibling(new QNm("d"));
        for (int i = 1; i < depth; i++) {
          writer.insertElementAsFirstChild(new QNm("d"));
        }
        writer.moveSubtreeToFirstChild(from);
        check(writer, root);
        writer.moveTo(root);
        collect(writer, ids);
        writer.commit();
      }
    }
    try (final Database<XmlResourceSession> database = Databases.openXmlDatabase(path);
        final XmlResourceSession session = database.beginResourceSession("data");
        final XmlNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx()) {
      check(reader, root);
      final List<SirixDeweyID> stored = new ArrayList<>();
      reader.moveTo(root);
      collect(reader, stored);
      assertEquals(ids, stored);
    }
  }

  /** The first child of {@code parent} with one of the names. */
  private static long child(final XmlNodeTrx writer, final long parent, final String... names) {
    writer.moveTo(parent);
    assertTrue(writer.moveToFirstChild());
    do {
      if (writer.isElement() && List.of(names).contains(writer.getName().getLocalName())) {
        return writer.getNodeKey();
      }
    } while (writer.moveToRightSibling());
    throw new AssertionError("no child " + List.of(names));
  }

  private static void check(final XmlNodeReadOnlyTrx reader, final long root) {
    final List<SirixDeweyID> ids = new ArrayList<>();
    reader.moveTo(root);
    collect(reader, ids);
    assertEquals(ids.stream().sorted().distinct().toList(), ids);
    for (int i = 1; i < ids.size(); i++) {
      assertTrue(ids.getFirst().isAncestorOf(ids.get(i)), () -> "below the root: " + ids);
    }
  }

  private static void collect(final XmlNodeReadOnlyTrx reader, final List<SirixDeweyID> ids) {
    final long key = reader.getNodeKey();
    ids.add(reader.getDeweyID());
    if (reader.isElement()) {
      for (int i = 0; i < reader.getNamespaceCount(); i++) {
        reader.moveToNamespace(i);
        ids.add(reader.getDeweyID());
        reader.moveTo(key);
      }
      for (int i = 0; i < reader.getAttributeCount(); i++) {
        reader.moveToAttribute(i);
        ids.add(reader.getDeweyID());
        reader.moveTo(key);
      }
    }
    if (reader.moveToFirstChild()) {
      do {
        collect(reader, ids);
      } while (reader.moveToRightSibling());
    }
    reader.moveTo(key);
  }
}
