package io.sirix.query.function.xml.temporal;

import io.brackit.query.Query;
import io.brackit.query.jdm.Sequence;
import io.brackit.query.util.serialize.StringSerializer;
import io.sirix.access.Databases;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.query.SirixCompileChain;
import io.sirix.query.SirixQueryContext;
import io.sirix.query.node.BasicXmlDBStore;
import java.io.PrintWriter;
import java.io.StringWriter;
import java.nio.file.Path;
import java.time.Instant;
import java.util.function.Consumer;

/** One XML database {@code db} below a directory, driven by queries. */
final class XmlValidTimeFixture {
  static final String DATABASE = "db";
  static final String RESOURCE = "prices";
  static final String ATTRIBUTES = "'validFromPath':'@validFrom','validToPath':'@validTo'";
  static final String CHILDREN = "'validFromPath':'validFrom','validToPath':'validTo'";
  /** A transaction time after every commit of these tests. */
  static final String LATEST = "2100-01-01T00:00:00Z";

  private final Path location;

  XmlValidTimeFixture(final Path location) {
    this.location = location;
  }

  Path location() {
    return location;
  }

  /** Stores {@code xml} as {@code prices} with the members {@code options}. */
  void store(final String xml, final String options) {
    query("xn:store('" + DATABASE + "','" + RESOURCE + "'," + xml + ",{" + options + "})");
  }

  /** The {@code id} attributes of the records {@code xn:valid-at} answers, in result order. */
  String validAt(final String point) {
    return ids("xn:valid-at('" + DATABASE + "','" + RESOURCE + "',xs:dateTime('" + point + "'))");
  }

  /** As {@link #validAt}, for the half-open read of the latest revision. */
  String openBitemporal(final String point) {
    return openBitemporal(LATEST, point);
  }

  String openBitemporal(final String transactionTime, final String point) {
    return ids("xn:open-bitemporal('" + DATABASE + "','" + RESOURCE + "',xs:dateTime('" + transactionTime
        + "'),xs:dateTime('" + point + "'))");
  }

  private String ids(final String source) {
    return query("for $r in " + source + " return string($r/@id)");
  }

  String query(final String query) {
    try (final BasicXmlDBStore store = BasicXmlDBStore.newBuilder().location(location).build();
        final SirixQueryContext context = SirixQueryContext.createWithNodeStore(store);
        final SirixCompileChain chain = SirixCompileChain.createWithNodeStore(store)) {
      return evaluate(chain, context, query);
    }
  }

  static String evaluate(final SirixCompileChain chain, final SirixQueryContext context, final String query) {
    final Sequence result = new Query(chain, query).evaluate(context);
    final StringWriter out = new StringWriter();
    try (final PrintWriter writer = new PrintWriter(out)) {
      new StringSerializer(writer).serialize(result);
    }
    return out.toString();
  }

  /** Applies {@code edit} in one transaction. */
  void edit(final Consumer<XmlNodeTrx> edit) {
    try (final var database = Databases.openXmlDatabase(location.resolve(DATABASE));
        final var session = database.beginResourceSession(RESOURCE);
        final XmlNodeTrx wtx = session.beginNodeTrx()) {
      edit.accept(wtx);
      wtx.commit();
    }
  }

  /** The commit time of a revision. */
  Instant committed(final int revision) {
    try (final var database = Databases.openXmlDatabase(location.resolve(DATABASE));
        final var session = database.beginResourceSession(RESOURCE);
        final XmlNodeReadOnlyTrx rtx = session.beginNodeReadOnlyTrx(revision)) {
      return rtx.getRevisionTimestamp();
    }
  }
}
