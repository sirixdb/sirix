package io.sirix.service.validtime;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.service.xml.shredder.XmlShredder;

import java.nio.file.Path;
import java.util.function.UnaryOperator;

/**
 * One stored XML resource and one writer, for tests of the valid-time split. The bounds are the
 * attributes {@code validFrom} and {@code validTo} unless a test configures other ones.
 */
final class XmlRecords implements AutoCloseable {
  static final String RESOURCE = "records";

  final Path path;
  final Database<XmlResourceSession> database;
  final XmlResourceSession session;
  XmlNodeTrx wtx;

  /** Stores {@code xml}, whose month names stand for instants, as revision 1. */
  XmlRecords(final Path path, final String xml) {
    this(path, xml, UnaryOperator.identity());
  }

  XmlRecords(final Path path, final String xml, final UnaryOperator<ResourceConfiguration.Builder> configuration) {
    this.path = path;
    Databases.createXmlDatabase(new DatabaseConfiguration(path));
    database = Databases.openXmlDatabase(path);
    database.createResource(
        configuration.apply(ResourceConfiguration.newBuilder(RESOURCE).validTimePaths("@validFrom", "@validTo"))
                     .build());
    session = database.beginResourceSession(RESOURCE);
    wtx = session.beginNodeTrx();
    wtx.insertSubtreeAsFirstChild(XmlShredder.createStringReader(expand(xml)));
  }

  /** The month names of the chapter as instants, where they are a whole value or a whole text. */
  static String expand(final String xml) {
    String expanded = xml;
    for (final String month : new String[] {"Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep"}) {
      final String instant = JsonSplitExample.instant(month);
      expanded =
          expanded.replace("'" + month + "'", "'" + instant + "'").replace(">" + month + "<", ">" + instant + "<");
    }
    return expanded;
  }

  static ValidTimeSplitPatch setCity(final String city) {
    return ValidTimeSplitPatch.forXml("[{\"op\":\"replace\",\"path\":\"city\",\"value\":\"" + city + "\"}]");
  }

  /** Replaces a writer that a test has closed. */
  void reopenWriter() {
    wtx = session.beginNodeTrx();
  }

  /** Gives up what the writer has not committed. */
  @Override
  public void close() {
    wtx.rollback();
    wtx.close();
    session.close();
    database.close();
  }
}
