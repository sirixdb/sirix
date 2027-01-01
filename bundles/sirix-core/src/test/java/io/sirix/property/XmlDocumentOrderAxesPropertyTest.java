/*
 * Copyright (c) 2027, SirixDB. All rights reserved.
 */
package io.sirix.property;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Axis;
import io.sirix.api.Database;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.axis.FollowingAxis;
import io.sirix.axis.PrecedingAxis;
import io.sirix.axis.PrecedingInDocumentOrderAxis;
import io.sirix.node.NodeKind;
import io.sirix.service.xml.shredder.XmlShredder;
import io.sirix.spec.Verifies;
import io.sirix.utils.SirixFiles;
import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * QRY-810: {@code following} and {@code preceding} from every node of a random document, against
 * the definition of XPath 3.1, 3.3.2.1. The model is the list of all nodes in document order, where
 * the namespaces and attributes of an element stand before its children.
 */
@Verifies("QRY-810")
@Verifies("QRY-954")
final class XmlDocumentOrderAxesPropertyTest {

  /** A node in document order; {@code end} is the place behind its last descendant. */
  private record Place(long key, NodeKind kind, Set<Long> ancestors, int end) {
    private boolean isOnTheAxes() {
      return kind != NodeKind.ATTRIBUTE && kind != NodeKind.NAMESPACE;
    }
  }

  @Provide
  Arbitrary<String> documents() {
    final Arbitrary<String> start =
        Arbitraries.of("<e>", "<e a=\"1\">", "<e a=\"1\" b=\"2\">", "<e xmlns:p=\"u\" p:a=\"1\">");
    final Arbitrary<String> leaf = Arbitraries.of("t", "<!--c-->", "<?p i?>", "<e a=\"1\"/>", "<e/>");
    final Arbitrary<String> nested = Arbitraries.recursive(() -> leaf, inner -> start.flatMap(
        open -> inner.list().ofMaxSize(3).map(children -> open + String.join("", children) + "</e>")), 0, 4);
    return start.flatMap(
        open -> nested.list()
                      .ofMaxSize(4)
                      .flatMap(children -> Arbitraries.of("",
                          "<!--c-->").map(beside -> beside + open + String.join("", children) + "</e>" + beside)));
  }

  @Property(tries = 150)
  void everyNodeHasTheNodesBeforeAndBehindIt(@ForAll("documents") final String document) throws IOException {
    final Path directory = Files.createTempDirectory("axes");
    try {
      final Path path = directory.resolve("db");
      Databases.createXmlDatabase(new DatabaseConfiguration(path));
      try (final Database<XmlResourceSession> database = Databases.openXmlDatabase(path)) {
        database.createResource(ResourceConfiguration.newBuilder("r").build());
        try (final XmlResourceSession session = database.beginResourceSession("r");
            final XmlNodeTrx writer = session.beginNodeTrx()) {
          writer.insertSubtreeAsFirstChild(XmlShredder.createStringReader(document));
          compare(writer);
        }
      }
    } finally {
      SirixFiles.recursiveRemove(directory);
    }
  }

  private static void compare(final XmlNodeReadOnlyTrx rtx) {
    final List<Place> order = new ArrayList<>();
    rtx.moveToDocumentRoot();
    collect(rtx, Set.of(), order);
    for (int i = 0; i < order.size(); i++) {
      final Place context = order.get(i);
      final List<Long> following =
          order.subList(context.end(), order.size()).stream().filter(Place::isOnTheAxes).map(Place::key).toList();
      final List<Long> preceding =
          order.subList(0, i)
               .stream()
               .filter(place -> place.isOnTheAxes() && !context.ancestors().contains(place.key()))
               .map(Place::key)
               .toList()
               .reversed();
      final String from = "from " + context.kind() + " " + context.key();
      rtx.moveTo(context.key());
      final FollowingAxis followingAxis = new FollowingAxis(rtx);
      assertEquals(following, nodes(followingAxis), "following " + from);
      assertEquals(context.key(), rtx.getNodeKey(), "the cursor after following " + from);
      final PrecedingAxis precedingAxis = new PrecedingAxis(rtx);
      assertEquals(preceding, nodes(precedingAxis), "preceding " + from);
      assertEquals(context.key(), rtx.getNodeKey(), "the cursor after preceding " + from);
      final PrecedingInDocumentOrderAxis forwardAxis = new PrecedingInDocumentOrderAxis(rtx);
      assertEquals(preceding.reversed(), nodes(forwardAxis), "preceding in document order " + from);
      assertEquals(context.key(), rtx.getNodeKey(), "the cursor after preceding in document order " + from);
      // An axis that is used again starts anew.
      forwardAxis.reset(context.key());
      assertEquals(preceding.reversed(), nodes(forwardAxis), "preceding in document order, again, " + from);
      // Also if it was left in the middle of its walk.
      forwardAxis.reset(context.key());
      if (forwardAxis.hasNext()) {
        forwardAxis.nextLong();
      }
      rtx.moveTo(context.key());
      forwardAxis.reset(context.key());
      assertEquals(preceding.reversed(), nodes(forwardAxis), "preceding in document order, after one node, " + from);
      followingAxis.reset(context.key());
      assertEquals(following, nodes(followingAxis), "following, again, " + from);
      precedingAxis.reset(context.key());
      assertEquals(preceding, nodes(precedingAxis), "preceding, again, " + from);
    }
  }

  private static List<Long> nodes(final Axis axis) {
    final List<Long> keys = new ArrayList<>();
    while (axis.hasNext()) {
      keys.add(axis.nextLong());
    }
    return keys;
  }

  private static void collect(final XmlNodeReadOnlyTrx rtx, final Set<Long> ancestors, final List<Place> order) {
    final long key = rtx.getNodeKey();
    final int place = order.size();
    final NodeKind kind = rtx.getKind();
    order.add(null);
    final Set<Long> below = new HashSet<>(ancestors);
    below.add(key);
    if (kind == NodeKind.ELEMENT) {
      for (int i = 0; i < rtx.getNamespaceCount(); i++) {
        rtx.moveToNamespace(i);
        order.add(new Place(rtx.getNodeKey(), rtx.getKind(), below, order.size() + 1));
        rtx.moveTo(key);
      }
      for (int i = 0; i < rtx.getAttributeCount(); i++) {
        rtx.moveToAttribute(i);
        order.add(new Place(rtx.getNodeKey(), rtx.getKind(), below, order.size() + 1));
        rtx.moveTo(key);
      }
    }
    for (boolean child = rtx.moveToFirstChild(); child; child = rtx.moveToRightSibling()) {
      collect(rtx, below, order);
    }
    assertTrue(rtx.moveTo(key));
    order.set(place, new Place(key, kind, ancestors, order.size()));
  }
}
