package io.sirix.transfer;

import io.brackit.query.jdm.DocumentException;
import io.brackit.query.jdm.node.Node;
import io.brackit.query.util.serialize.SubtreePrinter;
import io.sirix.access.trx.node.IndexController;
import io.sirix.index.IndexDef;
import io.sirix.index.Indexes;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.List;

/**
 * The index definitions of a revision in an export: the {@code index} elements of the catalogue.
 */
final class ExportedIndexes {

  private ExportedIndexes() {}

  /** The text of every definition, by type and id. */
  static List<String> texts(final Collection<IndexDef> definitions) {
    final List<IndexDef> ordered = new ArrayList<>(definitions);
    ordered.sort(Comparator.comparing(IndexDef::getType).thenComparingInt(IndexDef::getID));
    final List<String> texts = new ArrayList<>(ordered.size());
    for (final IndexDef definition : ordered) {
      texts.add(text(definition));
    }
    return texts;
  }

  private static String text(final IndexDef definition) {
    final var bytes = new ByteArrayOutputStream();
    try (var out = new PrintStream(bytes, false, StandardCharsets.UTF_8)) {
      new SubtreePrinter(out).print(definition.materialize());
    } catch (final DocumentException e) {
      throw new IllegalStateException("Index definition " + definition.getID() + " has no text", e);
    }
    return bytes.toString(StandardCharsets.UTF_8);
  }

  static void write(final List<String> texts, final ExportLines lines) throws IOException {
    lines.line("indexes").beginArray();
    for (final String text : texts) {
      lines.value(text);
    }
    lines.endArray().end();
  }

  /** Read the array at the current position. */
  static List<IndexDef> read(final ImportLines lines) {
    final var catalogue = new StringBuilder("<indexes version=\"").append(Indexes.CATALOGUE_VERSION).append("\">");
    final List<String> texts = new ArrayList<>();
    lines.beginArray();
    while (lines.element()) {
      final String text = lines.string();
      catalogue.append(text);
      texts.add(text);
    }
    catalogue.append("</indexes>");
    final var indexes = new Indexes();
    try {
      indexes.init(parse(catalogue.toString()));
    } catch (final RuntimeException e) {
      throw lines.refuse("The index definitions are not valid", e);
    }
    final List<IndexDef> definitions = List.copyOf(indexes.getIndexDefsInOrder());
    // What was understood has to be what is written: nothing left out, repeated or in another order.
    if (!texts(definitions).equals(texts)) {
      throw lines.refuse("The index definitions are not in the form an export gives them", null);
    }
    return definitions;
  }

  private static Node<?> parse(final String catalogue) throws DocumentException {
    return IndexController.deserialize(new ByteArrayInputStream(catalogue.getBytes(StandardCharsets.UTF_8)))
                          .getFirstChild();
  }
}
