package io.sirix.query.function;

import io.brackit.query.Query;
import io.brackit.query.util.serialize.StringSerializer;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.query.SirixCompileChain;
import io.sirix.query.SirixQueryContext;
import io.sirix.query.SirixQueryContext.CommitStrategy;
import io.sirix.query.json.BasicJsonDBStore;
import io.sirix.query.node.BasicXmlDBStore;
import io.sirix.service.json.serialize.JsonSerializer;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.service.validtime.ValidTimeRange;
import io.sirix.service.validtime.ValidTimeSplit;
import io.sirix.service.validtime.ValidTimeSplitPatch;
import io.sirix.service.xml.serialize.XmlSerializer;
import io.sirix.service.xml.shredder.XmlShredder;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.PrintWriter;
import java.io.StringWriter;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.regex.MatchResult;
import java.util.regex.Pattern;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Runs the examples of {@code docs/VALID_TIME_SPLIT.md}, so that the page cannot promise what is
 * not so.
 */
final class ValidTimeSplitGuideTest {
  /** The tests run in the directory of their module. */
  private static final Path REPOSITORY = Path.of("..", "..");
  private static final Pattern BLOCK = Pattern.compile("^```(\\w+)\\n(.*?)^```$", Pattern.MULTILINE | Pattern.DOTALL);

  @TempDir
  Path directory;

  /** A query is followed by its result, except where it stores something. */
  @Test
  @Verifies("VTP-202")
  @Verifies("VTP-601")
  void everyQueryOfTheGuideGivesTheResultThatFollowsIt() throws IOException {
    final List<MatchResult> blocks = blocks("docs/VALID_TIME_SPLIT.md");
    int results = 0;
    try (BasicJsonDBStore json = BasicJsonDBStore.newBuilder().location(directory).build();
        BasicXmlDBStore xml = BasicXmlDBStore.newBuilder().location(directory).build();
        SirixCompileChain chain = SirixCompileChain.createWithNodeAndJsonStore(xml, json)) {
      for (int index = 0; index < blocks.size(); index++) {
        if (!blocks.get(index).group(1).equals("xquery")) {
          continue;
        }
        final String query = blocks.get(index).group(2);
        final StringWriter result = new StringWriter();
        try (
            SirixQueryContext context =
                SirixQueryContext.createWithJsonStoreAndNodeStoreAndCommitStrategy(xml, json, CommitStrategy.AUTO);
            PrintWriter out = new PrintWriter(result)) {
          new StringSerializer(out).serialize(new Query(chain, query).evaluate(context));
        }
        if (query.contains(":store(")) {
          continue;
        }
        assertEquals("json", blocks.get(index + 1).group(1), query);
        assertEquals(withoutSpace(blocks.get(index + 1).group(2)), withoutSpace(result.toString()), query);
        results++;
      }
    }
    assertTrue(results > 0, "The guide has no query with a result");
  }

  @Test
  @Verifies("VTP-601")
  void theJsonExampleInJavaDoesWhatTheGuideSays() throws IOException {
    final Path path = directory.resolve("json");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (var database = Databases.openJsonDatabase(path)) {
      database.createResource(
          ResourceConfiguration.newBuilder("customers").validTimePaths("validFrom", "validTo").build());
      try (var session = database.beginResourceSession("customers"); var wtx = session.beginNodeTrx()) {
        wtx.insertSubtreeAsFirstChild(JsonShredder.createStringReader("[" + json("01", "07", "Berlin") + "]"));
      }
    }
    // @formatter:off
    var portion = ValidTimeRange.parse("2026-03-01T00:00:00Z", "2026-06-01T00:00:00Z");
    var patch = ValidTimeSplitPatch.forJson("[{\"op\": \"replace\", \"path\": \"/city\", \"value\": \"Munich\"}]");

    try (var database = Databases.openJsonDatabase(path);
        var session = database.beginResourceSession("customers");
        var wtx = session.beginNodeTrx()) {
      wtx.moveToDocumentRoot();
      wtx.moveToFirstChild(); // the array
      wtx.moveToFirstChild(); // its first record
      long[] nodeKeys = {wtx.getNodeKey()};

      var result = ValidTimeSplit.update(wtx, nodeKeys, 0, nodeKeys.length, portion, patch);
      wtx.commit();
      System.out.println(result.toJson());
    }
    // @formatter:on
    final StringWriter stored = new StringWriter();
    try (var database = Databases.openJsonDatabase(path); var session = database.beginResourceSession("customers")) {
      JsonSerializer.newBuilder(session, stored).build().call();
    }
    assertEquals(
        "[" + json("01", "03", "Berlin") + "," + json("03", "06", "Munich") + "," + json("06", "07", "Berlin") + "]",
        stored.toString());
  }

  @Test
  @Verifies("VTP-601")
  void theXmlExampleInJavaDoesWhatTheGuideSays() throws IOException {
    final Path path = directory.resolve("xml");
    Databases.createXmlDatabase(new DatabaseConfiguration(path));
    try (var database = Databases.openXmlDatabase(path)) {
      database.createResource(
          ResourceConfiguration.newBuilder("customers").validTimePaths("@validFrom", "@validTo").build());
      try (var session = database.beginResourceSession("customers"); var wtx = session.beginNodeTrx()) {
        wtx.insertSubtreeAsFirstChild(XmlShredder.createStringReader("<customers>" + xml("01", "07") + "</customers>"));
      }
    }
    // @formatter:off
    var untilJune = ValidTimeRange.parse(null, "2026-06-01T00:00:00Z");

    try (var database = Databases.openXmlDatabase(path);
        var session = database.beginResourceSession("customers");
        var wtx = session.beginNodeTrx()) {
      wtx.moveToDocumentRoot();
      wtx.moveToFirstChild(); // the document element
      wtx.moveToFirstChild(); // its first record
      long[] nodeKeys = {wtx.getNodeKey()};

      ValidTimeSplit.delete(wtx, nodeKeys, 0, nodeKeys.length, untilJune);
      wtx.commit();
    }
    // @formatter:on
    final ByteArrayOutputStream stored = new ByteArrayOutputStream();
    try (var database = Databases.openXmlDatabase(path); var session = database.beginResourceSession("customers")) {
      XmlSerializer.newBuilder(session, stored).build().call();
    }
    assertEquals("<customers>" + xml("06", "07") + "</customers>", stored.toString(StandardCharsets.UTF_8));
  }

  /** What the two tests above run is the text of the guide. */
  @Test
  void theJavaOfTheGuideIsTheJavaOfThisTest() throws IOException {
    final String source =
        Files.readString(Path.of("src", "test", "java").resolve(getClass().getName().replace('.', '/') + ".java"))
             .replace("\r", "");
    int examples = 0;
    for (final MatchResult block : blocks("docs/VALID_TIME_SPLIT.md")) {
      if (block.group(1).equals("java")) {
        assertTrue(source.contains(block.group(2).indent(4).replace("    \n", "\n")), block.group(2));
        examples++;
      }
    }
    assertTrue(examples > 0, "The guide has no Java");
  }

  /** The README shows one query of the guide, which the first test runs. */
  @Test
  void theQueryOfTheReadmeIsInTheGuide() throws IOException {
    final List<String> guide = blocks("docs/VALID_TIME_SPLIT.md").stream().map(block -> block.group(2)).toList();
    final List<String> readme = blocks("README.md").stream()
                                                   .map(block -> block.group(2))
                                                   .filter(query -> query.contains("-valid-time-portion("))
                                                   .toList();
    assertEquals(1, readme.size());
    assertTrue(guide.containsAll(readme), () -> readme.getFirst());
  }

  private static List<MatchResult> blocks(final String page) throws IOException {
    final String text = Files.readString(REPOSITORY.resolve(page)).replace("\r", "");
    return new ArrayList<>(BLOCK.matcher(text).results().toList());
  }

  private static String withoutSpace(final String text) {
    return text.replaceAll("\\s", "");
  }

  private static String json(final String from, final String to, final String city) {
    return "{\"id\":\"alice\",\"city\":\"" + city + "\",\"validFrom\":\"2026-" + from
        + "-01T00:00:00Z\",\"validTo\":\"2026-" + to + "-01T00:00:00Z\"}";
  }

  private static String xml(final String from, final String to) {
    return "<customer id=\"alice\" validFrom=\"2026-" + from + "-01T00:00:00Z\" validTo=\"2026-" + to
        + "-01T00:00:00Z\"><city>Berlin</city></customer>";
  }
}
