package io.sirix.query.function.jn.diff;

import com.google.gson.JsonArray;
import io.brackit.query.Query;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.HashType;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.diff.JsonDiffReplay;
import io.sirix.diff.JsonDiffReplay.Tree;
import io.sirix.diff.JsonRandomEdits;
import io.sirix.diff.JsonRandomEdits.Edit;
import io.sirix.query.SirixCompileChain;
import io.sirix.query.SirixQueryContext;
import io.sirix.query.json.BasicJsonDBStore;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.spec.Verifies;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;
import net.jqwik.api.lifecycle.AfterContainer;
import net.jqwik.api.lifecycle.BeforeContainer;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * JAPI-306 for {@code jn:diff} on random edits: the answer for any two revisions, applied to the
 * older one, yields the newer one. With DeweyIDs neighbouring revisions are answered from the file
 * their commit wrote, all others by comparison. The function takes the older revision first; the
 * last commit reverts to a random revision, so that older content is the newer revision as well.
 * That revision holds a document, which the function requires of the newest one (QRY-801).
 */
@Verifies("JAPI-306")
class JsonDiffFunctionPropertyTest {
  private static final String DATABASE = "db";

  private static final AtomicInteger RESOURCES = new AtomicInteger();

  private static Path directory;

  @BeforeContainer
  static void create() throws IOException {
    directory = Files.createTempDirectory("sirix-jn-diff-property-");
    Databases.createJsonDatabase(new DatabaseConfiguration(directory.resolve(DATABASE)));
  }

  @AfterContainer
  static void delete() throws IOException {
    try (final var files = Files.walk(directory)) {
      for (final Path file : files.sorted(Comparator.reverseOrder()).toList()) {
        Files.delete(file);
      }
    }
  }

  @Provide
  Arbitrary<String> documents() {
    return JsonRandomEdits.documents();
  }

  @Provide
  Arbitrary<List<Edit>> edits() {
    return JsonRandomEdits.edits(8);
  }

  @Property(tries = 100)
  void theAnswerAppliedToTheOlderRevisionYieldsTheNewer(@ForAll("documents") final String document,
      @ForAll("edits") final List<Edit> edits, @ForAll final boolean hashes, @ForAll final boolean deweyIds)
      throws IOException {
    final String resource = "r" + RESOURCES.incrementAndGet();
    final List<Tree> revisions = commit(resource, document, edits, hashes, deweyIds);
    try (final var store = BasicJsonDBStore.newBuilder().location(directory).storeDeweyIds(deweyIds).build();
        final var context = SirixQueryContext.createWithJsonStore(store);
        final var chain = SirixCompileChain.createWithJsonStore(store)) {
      for (int from = 1; from < revisions.size(); from++) {
        for (int to = from + 1; to <= revisions.size(); to++) {
          final var output = new ByteArrayOutputStream();
          try (final var stream = new PrintStream(output, false, StandardCharsets.UTF_8)) {
            new Query(chain, "jn:diff('" + DATABASE + "','" + resource + "'," + from + ',' + to + ')').serialize(
                context, stream);
          }
          final Tree before = revisions.get(from - 1);
          final Tree after = revisions.get(to - 1);
          final JsonArray operations = JsonDiffReplay.operations(output.toString(StandardCharsets.UTF_8));
          try {
            JsonDiffReplay.assertYields(before, after, operations, true);
          } catch (final AssertionError failure) {
            throw new AssertionError("jn:diff " + from + " -> " + to + ": " + failure.getMessage() + "\nfirst:  "
                + before + "\nsecond: " + after + "\ndiff:   " + operations, failure);
          }
        }
      }
    }
  }

  private static List<Tree> commit(final String resource, final String document, final List<Edit> edits,
      final boolean hashes, final boolean deweyIds) {
    try (final var database = Databases.openJsonDatabase(directory.resolve(DATABASE))) {
      database.createResource(ResourceConfiguration.newBuilder(resource)
                                                   .hashType(hashes
                                                       ? HashType.ROLLING
                                                       : HashType.NONE)
                                                   .descendantCounts(hashes)
                                                   .useDeweyIDs(deweyIds)
                                                   .storeDiffs(true)
                                                   .build());
      try (final var session = database.beginResourceSession(resource)) {
        try (final var writer = session.beginNodeTrx()) {
          writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(document), JsonNodeTrx.Commit.NO);
          writer.commit();
          for (final Edit edit : edits) {
            if (JsonRandomEdits.apply(writer, edit) && edit.commit()) {
              writer.commit();
            }
          }
          writer.commit();
          final int random = 1 + edits.getFirst().value() % session.getMostRecentRevisionNumber();
          writer.revertTo(JsonDiffReplay.read(session, random).document().children().isEmpty()
              ? 1
              : random);
          writer.commit();
        }
        final List<Tree> revisions = new ArrayList<>();
        for (int revision = 1; revision <= session.getMostRecentRevisionNumber(); revision++) {
          revisions.add(JsonDiffReplay.read(session, revision));
        }
        return revisions;
      }
    }
  }
}
