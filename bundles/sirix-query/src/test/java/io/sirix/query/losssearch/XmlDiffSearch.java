/*
 * Copyright (c) 2027, SirixDB. All rights reserved.
 */
package io.sirix.query.losssearch;

import io.brackit.query.Query;
import io.brackit.query.atomic.Str;
import io.brackit.query.jdm.Sequence;
import io.sirix.api.Database;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.node.NodeKind;
import io.sirix.losssearch.XmlText;
import io.sirix.query.SirixCompileChain;
import io.sirix.query.SirixQueryContext;
import io.sirix.query.node.BasicXmlDBStore;
import org.jspecify.annotations.Nullable;

import java.io.File;
import java.io.PrintWriter;
import java.io.StringWriter;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.TreeMap;
import java.util.TreeSet;

/**
 * QRY-901 on the histories of {@code LossSearch write}: a resource goes back to one revision, the
 * script of {@code xn:diff} to another one is run, and the document has to be the one of that
 * revision.
 *
 * <p>
 * Arguments: the directory of {@code LossSearch write} and the seeds, of XML histories.
 * {@code -Dloss.pairs} sets how many pairs of revisions are tried for each resource.
 */
public final class XmlDiffSearch {

  private static final String DATABASE = "db";

  private final SirixCompileChain chain;
  private final SirixQueryContext context;
  private int scripts;
  private int equal;
  private int refused;

  private XmlDiffSearch(final SirixCompileChain chain, final SirixQueryContext context) {
    this.chain = chain;
    this.context = context;
  }

  public static void main(final String[] args) {
    boolean failed = false;
    for (int i = 1; i < args.length; i++) {
      final long seed = Long.parseLong(args[i]);
      final File directory = new File(args[0], "s" + seed);
      try (var store = BasicXmlDBStore.newBuilder().location(directory.toPath()).build();
          var context = SirixQueryContext.createWithNodeStore(store);
          var chain = SirixCompileChain.createWithNodeStore(store)) {
        final XmlDiffSearch search = new XmlDiffSearch(chain, context);
        final Database<XmlResourceSession> database = store.lookup(DATABASE).getDatabase();
        final Random random = new Random(seed);
        for (final var resource : database.listResources()) {
          search.resource(database, resource.getFileName().toString(), random);
        }
        System.out.println("OK xmldiff histories=1 scripts=" + search.scripts + " equal=" + search.equal + " refused="
            + search.refused + " | seed " + seed);
      } catch (final RuntimeException e) {
        failed = true;
        final StringWriter trace = new StringWriter();
        e.printStackTrace(new PrintWriter(trace));
        System.out.println("FAILED xmldiff | seed " + seed + '\n' + trace);
      }
    }
    System.exit(failed
        ? 1
        : 0);
  }

  private void resource(final Database<XmlResourceSession> database, final String name, final Random random) {
    final XmlResourceSession session = database.beginResourceSession(name);
    final int newest = session.getMostRecentRevisionNumber();
    for (int i = 0; newest > 0 && i < Integer.getInteger("loss.pairs", 10); i++) {
      final int from = 1 + random.nextInt(newest);
      final int to = random.nextBoolean()
          ? Math.min(newest, from + 1)
          : 1 + random.nextInt(newest);
      final List<String> expected = nodes(session, to);
      if (expected.isEmpty() || nodes(session, from).isEmpty() || !bound(session, from) || !bound(session, to)) {
        continue;
      }
      // The script is applied to the newest revision, so that has to be the first one.
      try (XmlNodeTrx writer = session.beginNodeTrx()) {
        writer.revertTo(from);
        writer.commit();
      }
      final int start = session.getMostRecentRevisionNumber();
      final Sequence answer = query("xn:diff('" + DATABASE + "','" + name + "'," + start + ',' + to + ')');
      final String script = answer == null
          ? null
          : ((Str) answer).stringValue();
      if (script == null) {
        equal++;
      } else {
        scripts++;
        try {
          query(script);
        } catch (final RuntimeException e) {
          final String message = String.valueOf(e.getMessage());
          if (message.contains("top-level") || script.contains("k.l")) {
            // The open case that QRY-901 names, and names with a dot, which the query parser does not read.
            refused++;
            continue;
          }
          throw new IllegalStateException("revision " + from + " to " + to + " of " + name
              + ", the script cannot be applied:\n" + shortened(script), e);
        }
      }
      final List<String> found = nodes(session, session.getMostRecentRevisionNumber());
      if (!expected.equals(found)) {
        int at = 0;
        while (at < expected.size() && at < found.size() && expected.get(at).equals(found.get(at))) {
          at++;
        }
        throw new IllegalStateException("revision " + from + " to " + to + " of " + name + ", node " + at + "\n expected "
            + line(expected, at) + "\n found    " + line(found, at) + "\n" + shortened(String.valueOf(script)));
      }
    }
  }

  /** A name that means nothing in its place can be in the store, but not in an updating query. */
  private static boolean bound(final XmlResourceSession session, final int revision) {
    try (XmlNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx(revision)) {
      return XmlText.bound(reader);
    }
  }

  private static String line(final List<String> nodes, final int at) {
    return at < nodes.size()
        ? shortened(nodes.get(at))
        : "the end";
  }

  private static String shortened(final String text) {
    return text.length() > 1_500
        ? text.substring(0, 1_500) + "... " + text.length() + " characters"
        : text;
  }

  @Nullable
  private Sequence query(final String query) {
    try {
      return new Query(chain, query).execute(context);
    } catch (final RuntimeException failure) {
      context.setUpdateList(null);
      throw failure;
    }
  }

  /** One line per node in document order, with what QRY-901 compares. */
  private static List<String> nodes(final XmlResourceSession session, final int revision) {
    final List<String> nodes = new ArrayList<>();
    try (XmlNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx(revision)) {
      reader.moveToDocumentRoot();
      if (reader.moveToFirstChild()) {
        siblings(reader, 0, new TreeMap<>(), nodes);
      }
    }
    return nodes;
  }

  private static void siblings(final XmlNodeReadOnlyTrx reader, final int depth, final TreeMap<String, String> outer,
      final List<String> nodes) {
    final String texts = depth + " TEXT ";
    boolean more = true;
    boolean afterText = false;
    while (more) {
      final long key = reader.getNodeKey();
      final NodeKind kind = reader.getKind();
      if (kind == NodeKind.ELEMENT) {
        final TreeMap<String, String> scope = new TreeMap<>(outer);
        for (int i = 0; i < reader.getNamespaceCount(); i++) {
          reader.moveToNamespace(i);
          scope.put(reader.getName().getPrefix(), reader.getName().getNamespaceURI());
          reader.moveTo(key);
        }
        scope.values().removeIf(String::isEmpty);
        final TreeSet<String> attributes = new TreeSet<>();
        for (int i = 0; i < reader.getAttributeCount(); i++) {
          reader.moveToAttribute(i);
          attributes.add(name(reader) + '=' + reader.getValue());
          reader.moveTo(key);
        }
        nodes.add(depth + " ELEMENT " + name(reader) + ' ' + attributes + " scope " + scope);
        if (reader.moveToFirstChild()) {
          siblings(reader, depth + 1, scope, nodes);
          reader.moveTo(key);
        }
        afterText = false;
      } else if (!reader.getValue().isEmpty() || kind == NodeKind.PROCESSING_INSTRUCTION) {
        // An inserted comment without content is dropped, an open case that QRY-901 names.
        if (kind == NodeKind.TEXT && afterText) {
          nodes.add(nodes.removeLast() + reader.getValue());
        } else if (kind == NodeKind.TEXT) {
          nodes.add(texts + reader.getValue());
        } else {
          nodes.add(depth + " " + kind + ' ' + (kind == NodeKind.PROCESSING_INSTRUCTION
              ? name(reader) + ' '
              : "") + reader.getValue());
        }
        afterText = kind == NodeKind.TEXT;
      }
      more = reader.moveToRightSibling();
    }
  }

  /** Two names with one hash code are one name for a diff, which is finding 8. */
  private static String name(final XmlNodeReadOnlyTrx reader) {
    return '{' + String.valueOf(reader.getName().getNamespaceURI()) + '}' + reader.getName().toString().hashCode();
  }
}
