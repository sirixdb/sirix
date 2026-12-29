package io.sirix.format.corpus;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.index.IndexDef;
import io.sirix.service.xml.shredder.XmlShredder;
import org.jspecify.annotations.Nullable;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Set;

/**
 * A history of an XML element with records as children, beside the same records as a list.
 *
 * <p>
 * A record is an element with an attribute and a text of its own; a loaded document may hold other
 * children, which the script does not change.
 */
final class XmlHistory extends CorpusHistory<XmlNodeReadOnlyTrx, XmlNodeTrx, XmlResourceSession> {

  private @Nullable String open;
  private @Nullable List<String> records;

  XmlHistory(final Path member, final ResourceConfiguration.Builder settings) {
    super(member, settings);
  }

  @Override
  Database<XmlResourceSession> create(final DatabaseConfiguration configuration, final Path directory) {
    Databases.createXmlDatabase(configuration);
    return Databases.openXmlDatabase(directory, USER);
  }

  @Override
  List<String> content() {
    if (records == null) {
      return List.of();
    }
    final List<String> content = new ArrayList<>(records.size() + 1);
    content.add(Objects.requireNonNull(open));
    content.addAll(records);
    return content;
  }

  /** The document the pieces of a content stand for. */
  static String document(final List<String> content) {
    return content.isEmpty()
        ? ""
        : String.join("", content) + "</corpus>";
  }

  @Override
  void restore(final List<String> content) {
    records = null;
    if (!content.isEmpty()) {
      records = new ArrayList<>(content);
      open = records.removeFirst();
    }
  }

  /**
   * Loads a document whose root element is {@code corpus}.
   *
   * @param openTag the start tag of the root
   * @param children its children, each a well-formed piece without white space around it
   */
  XmlHistory load(final String openTag, final List<String> children) {
    uses("load");
    open = openTag;
    records = new ArrayList<>(children);
    trx().moveToDocumentRoot();
    trx().insertSubtreeAsFirstChild(XmlShredder.createStringReader(document(content())), XmlNodeTrx.Commit.No);
    return this;
  }

  @Override
  XmlHistory index(final IndexDef... definitions) {
    for (final Set<IndexDef> definition : oneByOne(definitions)) {
      session().getWtxIndexController(trx().getRevisionNumber()).createIndexes(definition, trx());
    }
    return this;
  }

  static String record(final int id, final String text) {
    return "<record id=\"" + id + "\">" + text + "</record>";
  }

  private void moveToRecord(final int record) {
    trx().moveToDocumentRoot();
    require(trx().moveToFirstChild());
    require(trx().moveToFirstChild());
    for (int i = 0; i < record; i++) {
      require(trx().moveToRightSibling());
    }
  }

  /** Replaces the text of a record. */
  XmlHistory setText(final int record, final String text) {
    uses("set-string");
    moveToRecord(record);
    require(trx().moveToFirstChild());
    trx().setValue(text);
    final List<String> children = Objects.requireNonNull(records);
    final String old = children.get(record);
    children.set(record, old.substring(0, old.indexOf('>') + 1) + text + "</record>");
    return this;
  }

  XmlHistory append(final String record) {
    uses("insert");
    final List<String> children = Objects.requireNonNull(records);
    moveToRecord(children.size() - 1);
    trx().insertSubtreeAsRightSibling(XmlShredder.createStringReader(record), XmlNodeTrx.Commit.No);
    children.add(record);
    return this;
  }

  XmlHistory remove(final int record) {
    uses("remove");
    moveToRecord(record);
    trx().remove();
    Objects.requireNonNull(records).remove(record);
    return this;
  }
}
