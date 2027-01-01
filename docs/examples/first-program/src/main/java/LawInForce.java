import io.brackit.query.Query;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.query.SirixCompileChain;
import io.sirix.query.SirixQueryContext;
import io.sirix.query.node.BasicXmlDBStore;
import io.sirix.service.xml.shredder.XmlShredder;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;

/**
 * Stores a law whose sections say when they are in force, corrects one sentence, shows what changed,
 * and asks with both dates: when we knew it, and which day we ask about.
 *
 * <p>
 * Needs a version after 1.0.0-beta7.
 */
public final class LawInForce {

  /** A line ends with a backslash so that the law has no white space between its elements: a load would keep it. */
  private static final String LAW = """
      <law>\
      <section n="1" from="2026-01-01T00:00:00Z" to="2027-01-01T00:00:00Z">Shops close at 20:00.</section>\
      <section n="2" from="2027-01-01T00:00:00Z" to="2028-01-01T00:00:00Z">Shops never close.</section>\
      </law>""";

  public static void main(final String[] args) throws IOException {
    final Path folder = Files.createTempDirectory("law-in-force");
    store(folder.resolve("laws"));
    try (var store = BasicXmlDBStore.newBuilder().location(folder).build()) {
      final Instant beforeTheCorrection = Instant.now();
      correct(store);
      showWhatChanged(store);
      askWithBothDates(store, beforeTheCorrection);
    }
    System.out.println("\nThe database is in " + folder);
  }

  /** Step 1: store the law. The attributes from and to say when a section is in force. */
  private static void store(final Path laws) {
    Databases.createXmlDatabase(new DatabaseConfiguration(laws));
    try (var database = Databases.openXmlDatabase(laws)) {
      database.createResource(ResourceConfiguration.newBuilder("opening-hours").validTimePaths("@from", "@to").build());
      try (var session = database.beginResourceSession("opening-hours"); var writer = session.beginNodeTrx()) {
        writer.insertSubtreeAsFirstChild(XmlShredder.createStringReader(LAW)); // commits revision 1
      }
    }
  }

  /** Step 2: the first section was printed wrong. The correction commits revision 2. */
  private static void correct(final BasicXmlDBStore store) {
    ask(store, """
        for $section in xn:doc('laws','opening-hours')/law/section
        where $section/@n = '1'
        return replace value of node $section/text() with 'Shops close at 22:00.'
        """);
  }

  /** Step 3: the difference between revision 1 and 2, as the update that turns the one into the other. */
  private static void showWhatChanged(final BasicXmlDBStore store) {
    System.out.println("What changed between revision 1 and 2:");
    System.out.println(ask(store, "xn:diff('laws','opening-hours',1,2)"));
  }

  /** Step 4: two dates. The first is when we knew it, the second is the day we ask about. */
  private static void askWithBothDates(final BasicXmlDBStore store, final Instant earlier) {
    final String question = """
        xn:open-bitemporal('laws','opening-hours', xs:dateTime('%s'), xs:dateTime('2026-07-01T00:00:00Z'))/text()
        """;
    System.out.println("The law in force on 1 July 2026");
    System.out.println("  as we knew it before the correction: " + ask(store, question.formatted(earlier)));
    System.out.println("  as we know it now:                   " + ask(store, question.formatted(Instant.now())));
  }

  /** Runs a query or an update. The result is text; the result of an update is empty. */
  private static String ask(final BasicXmlDBStore store, final String query) {
    final var result = new ByteArrayOutputStream();
    try (var context = SirixQueryContext.createWithNodeStore(store);
        var chain = SirixCompileChain.createWithNodeStore(store);
        var out = new PrintStream(result, false, StandardCharsets.UTF_8)) {
      new Query(chain, query).serialize(context, out);
    }
    return result.toString(StandardCharsets.UTF_8);
  }
}
