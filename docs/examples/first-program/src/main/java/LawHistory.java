import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.service.xml.shredder.XmlShredder;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;

/** Stores a short law as XML, changes one sentence, and reads what the law said before. */
public final class LawHistory {

  /** A line ends with a backslash so that the law has no white space between its elements: a load would keep it. */
  private static final String LAW = """
      <law>\
      <section n="1">Shops close at 20:00.</section>\
      <section n="2">The fine is 50 euros.</section>\
      </law>""";

  public static void main(final String[] args) throws IOException {
    final Path folder = Files.createTempDirectory("law-history").resolve("laws");
    Databases.createXmlDatabase(new DatabaseConfiguration(folder));
    try (var database = Databases.openXmlDatabase(folder)) {
      database.createResource(ResourceConfiguration.newBuilder("opening-hours").build());
      try (var session = database.beginResourceSession("opening-hours")) {
        final long sentence = store(session);
        final Instant beforeTheChange = Instant.now();
        change(session, sentence, "Shops close at 22:00.");
        showTheHistory(session, sentence);
        showTheLawAt(session, sentence, beforeTheChange);
      }
    }
    System.out.println("\nThe database is in " + folder);
  }

  /** Step 1: store the law. The result is the key of the sentence; it stays the same for ever. */
  private static long store(final XmlResourceSession session) {
    try (var writer = session.beginNodeTrx()) {
      writer.insertSubtreeAsFirstChild(XmlShredder.createStringReader(LAW)); // commits revision 1
      writer.moveToDocumentRoot();
      writer.moveToFirstChild(); // <law>
      writer.moveToFirstChild(); // <section n="1">
      writer.moveToFirstChild(); // its text
      return writer.getNodeKey();
    }
  }

  /** Step 2: change one sentence. The commit creates revision 2. */
  private static void change(final XmlResourceSession session, final long sentence, final String text) {
    try (var writer = session.beginNodeTrx()) {
      writer.moveTo(sentence);
      writer.setValue(text);
      writer.commit();
    }
  }

  /** Step 3: the sentence in each revision. */
  private static void showTheHistory(final XmlResourceSession session, final long sentence) {
    for (int revision = 1; revision <= session.getMostRecentRevisionNumber(); revision++) {
      try (var reader = session.beginNodeReadOnlyTrx(revision)) {
        System.out.println("Revision " + revision + ", " + reader.getRevisionTimestamp() + ": " + read(reader, sentence));
      }
    }
  }

  /** Step 4: what the law said at a moment in the past. */
  private static void showTheLawAt(final XmlResourceSession session, final long sentence, final Instant moment) {
    try (var reader = session.beginNodeReadOnlyTrx(moment)) {
      System.out.println("\nAt " + moment + " the law said: " + read(reader, sentence));
    }
  }

  private static String read(final XmlNodeReadOnlyTrx reader, final long key) {
    reader.moveTo(key);
    return reader.getValue();
  }
}
