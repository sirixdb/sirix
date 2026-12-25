/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.query.function.xml.diff;

import io.brackit.query.Query;
import io.brackit.query.atomic.Str;
import io.brackit.query.jdm.Sequence;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.node.NodeKind;
import io.sirix.query.SirixCompileChain;
import io.sirix.query.SirixQueryContext;
import io.sirix.query.node.BasicXmlDBStore;
import io.sirix.query.node.XmlDBCollection;
import io.sirix.service.xml.shredder.XmlShredder;
import org.jspecify.annotations.Nullable;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.TreeMap;
import java.util.TreeSet;

/**
 * One XML store, and the oracle for the scripts of {@code xn:diff}: run the script against the old
 * revision and read the revision it produces.
 */
final class XmlDiffReplay implements AutoCloseable {

  static final String DATABASE = "replay";

  private final BasicXmlDBStore store;
  private final SirixCompileChain chain;
  private final SirixQueryContext context;
  private final XmlDBCollection collection;

  XmlDiffReplay(final Path directory) {
    store = BasicXmlDBStore.newBuilder().location(directory).build();
    chain = SirixCompileChain.createWithNodeStore(store);
    context = SirixQueryContext.createWithNodeStore(store);
    collection = store.create(DATABASE);
  }

  /** Creates a resource with the default settings whose revision 1 is {@code document}. */
  XmlResourceSession create(final String resource, final String document) {
    return create(ResourceConfiguration.newBuilder(resource).build(), resource, document);
  }

  XmlResourceSession create(final ResourceConfiguration settings, final String resource, final String document) {
    final var database = collection.getDatabase();
    database.createResource(settings);
    final XmlResourceSession session = database.beginResourceSession(resource);
    try (final var writer = session.beginNodeTrx()) {
      writer.insertSubtreeAsFirstChild(XmlShredder.createStringReader(document));
    }
    return session;
  }

  XmlResourceSession session(final String resource) {
    return collection.getDatabase().beginResourceSession(resource);
  }

  /** Runs a query; a failed one leaves none of its pending updates to the next. */
  @Nullable
  Sequence query(final String query) {
    try {
      return new Query(chain, query).execute(context);
    } catch (final RuntimeException failure) {
      context.setUpdateList(null);
      throw failure;
    }
  }

  /** The script that {@code xn:diff} answers; {@code null} when the revisions do not differ. */
  @Nullable
  String diff(final String resource, final int from, final int to) {
    final Sequence script =
        query("xn:diff('" + DATABASE + "','" + resource.replace("'", "''") + "'," + from + "," + to + ")");
    return script == null
        ? null
        : ((Str) script).stringValue();
  }

  /** Runs the script and answers the revision that then is the most recent one. */
  int run(final String resource, final String script) {
    query(script);
    return session(resource).getMostRecentRevisionNumber();
  }

  /**
   * One line per node in document order: depth, kind, name, value, attributes and the namespace
   * bindings in scope. Node keys are left out, because a script inserts copies, and so is the order
   * of attributes, which has no meaning in XML.
   */
  static List<String> nodes(final XmlResourceSession session, final int revision) {
    final List<String> nodes = new ArrayList<>();
    try (final XmlNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx(revision)) {
      if (reader.moveToFirstChild()) {
        addSiblings(reader, 0, new TreeMap<>(), nodes);
      }
    }
    return nodes;
  }

  private static void addSiblings(final XmlNodeReadOnlyTrx reader, final int depth,
      final TreeMap<String, String> outerScope, final List<String> nodes) {
    boolean more = true;
    while (more) {
      final long key = reader.getNodeKey();
      final NodeKind kind = reader.getKind();
      final TreeMap<String, String> scope = new TreeMap<>(outerScope);
      final TreeSet<String> attributes = new TreeSet<>();
      if (kind == NodeKind.ELEMENT) {
        for (int i = 0; i < reader.getNamespaceCount(); i++) {
          reader.moveToNamespace(i);
          scope.put(reader.getName().getPrefix(), reader.getName().getNamespaceURI());
          reader.moveTo(key);
        }
        scope.values().removeIf(String::isEmpty);
        for (int i = 0; i < reader.getAttributeCount(); i++) {
          reader.moveToAttribute(i);
          attributes.add(name(reader) + '=' + reader.getValue());
          reader.moveTo(key);
        }
        nodes.add(depth + " ELEMENT " + name(reader) + ' ' + attributes + " scope " + scope);
      } else {
        nodes.add(depth + " " + kind + ' ' + (kind == NodeKind.PROCESSING_INSTRUCTION
            ? name(reader) + ' '
            : "") + '[' + reader.getValue() + ']');
      }
      if (reader.moveToFirstChild()) {
        addSiblings(reader, depth + 1, scope, nodes);
        reader.moveTo(key);
      }
      more = reader.moveToRightSibling();
    }
  }

  private static String name(final XmlNodeReadOnlyTrx reader) {
    return '{' + reader.getName().getNamespaceURI() + '}' + reader.getName();
  }

  @Override
  public void close() {
    context.close();
    chain.close();
    store.close();
  }
}
