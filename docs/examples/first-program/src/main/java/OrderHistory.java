import io.brackit.query.Query;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.query.SirixCompileChain;
import io.sirix.query.SirixQueryContext;
import io.sirix.query.json.BasicJsonDBStore;
import io.sirix.service.json.shredder.JsonShredder;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;

/**
 * Stores an order, changes it twice, shows what changed, and asks what was known earlier.
 *
 * <p>
 * Three words to know: a <em>database</em> is a folder, a <em>resource</em> is one document in it,
 * and every commit creates a <em>revision</em> of that document. No revision is ever overwritten.
 */
public final class OrderHistory {

  public static void main(final String[] args) throws IOException {
    final Path folder = Files.createTempDirectory("order-history");
    store(folder.resolve("shop"));

    // Questions are written in JSONiq. jn:doc('shop','orders') is the newest revision of the document.
    try (var store = BasicJsonDBStore.newBuilder().location(folder).build()) {
      final Instant beforeTheCorrection = Instant.now();
      change(store);
      showWhatChanged(store);
      showTheHistoryOfThePrice(store);
      askWithBothDates(store, beforeTheCorrection);
    }
    System.out.println("\nThe database is in " + folder);
  }

  /** Step 1: create the database and store the first revision. */
  private static void store(final Path shop) {
    final String orders = """
        [{"id": 1, "price": 100, "status": "paid",
          "validFrom": "2026-01-01T00:00:00Z", "validTo": "2027-01-01T00:00:00Z"}]
        """;
    Databases.createJsonDatabase(new DatabaseConfiguration(shop));
    try (var database = Databases.openJsonDatabase(shop)) {
      // The two fields say from when to when an order is true. Step 5 needs them.
      database.createResource(
          ResourceConfiguration.newBuilder("orders").validTimePaths("validFrom", "validTo").build());
      try (var session = database.beginResourceSession("orders"); var writer = session.beginNodeTrx()) {
        writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(orders)); // commits revision 1
      }
    }
  }

  /** Step 2: change the order twice. Each statement commits one revision. */
  private static void change(final BasicJsonDBStore store) {
    ask(store, "replace json value of jn:doc('shop','orders')[0].price with 95");
    ask(store, "replace json value of jn:doc('shop','orders')[0].status with 'shipped'");
  }

  /** Step 3: the difference between revision 1 and revision 3. */
  private static void showWhatChanged(final BasicJsonDBStore store) {
    System.out.println("What changed between revision 1 and 3:");
    System.out.println(ask(store, "jn:diff('shop','orders',1,3)"));
  }

  /** Step 4: one line per revision. */
  private static void showTheHistoryOfThePrice(final BasicJsonDBStore store) {
    System.out.println("\nThe price in each revision:");
    System.out.println(ask(store, """
        for $order in jn:all-times(jn:doc('shop','orders')[0])
        return {"revision": sdb:revision($order), "price": $order.price}
        """));
  }

  /**
   * Step 5: two dates. The first is when we knew it, the second is the day we ask about. The price was
   * corrected later, so the answer about the same day differs.
   */
  private static void askWithBothDates(final BasicJsonDBStore store, final Instant earlier) {
    final String question = """
        jn:open-bitemporal('shop','orders', xs:dateTime('%s'), xs:dateTime('2026-01-10T00:00:00Z')).price
        """;
    System.out.println("\nThe price on 10 January");
    System.out.println("  as we knew it before the correction: " + ask(store, question.formatted(earlier)));
    System.out.println("  as we know it now:                   " + ask(store, question.formatted(Instant.now())));
  }

  /** Runs a query or an update. The result is JSON text; the result of an update is empty. */
  private static String ask(final BasicJsonDBStore store, final String query) {
    final var result = new ByteArrayOutputStream();
    try (var context = SirixQueryContext.createWithJsonStore(store);
        var chain = SirixCompileChain.createWithJsonStore(store);
        var out = new PrintStream(result, false, StandardCharsets.UTF_8)) {
      new Query(chain, query).serialize(context, out);
    }
    return result.toString(StandardCharsets.UTF_8);
  }
}
