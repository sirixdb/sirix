package io.sirix.property;

import io.brackit.query.atomic.QNm;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.DatabaseType;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.User;
import io.sirix.api.Database;
import io.sirix.api.NodeReadOnlyTrx;
import io.sirix.api.NodeTrx;
import io.sirix.api.ResourceSession;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import io.sirix.utils.SirixFiles;
import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.Combinators;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * VER-209 against a list: whatever sequence of commits, reverts and truncates a resource sees, its
 * history is the list of what each surviving commit was given.
 */
@Verifies("VER-209")
class CommitMetadataPropertyTest {

  private static final String RESOURCE = "resource";

  private static final User[] USERS =
      {new User("alice", new UUID(0L, 1L)), new User("bob", new UUID(0L, 2L)), new User("alice", new UUID(0L, 3L))};

  private enum Kind {
    COMMIT, EMPTY_COMMIT, REVERT, TRUNCATE
  }

  /**
   * One step. {@code target} picks the revision of a revert or a truncate. {@code cold} empties the
   * caches after the step.
   */
  private record Step(Kind kind, String message, int user, int target, boolean cold) {
  }

  private record Entry(User author, String message) {
  }

  @Property(tries = 60)
  void theHistoryIsWhatEachCommitWasGiven(@ForAll final DatabaseType type, @ForAll final VersioningType versioning,
      @ForAll("steps") final List<Step> steps) throws Exception {
    final Path directory = temporaryDirectory();
    try {
      create(directory, type, versioning);
      final List<Entry> model = new ArrayList<>();
      for (final Step step : steps) {
        apply(directory, type, step, model);
        if (step.cold()) {
          Databases.clearGlobalCaches();
        }
        assertEquals(model, history(directory, type), () -> "after " + step);
      }
    } finally {
      SirixFiles.recursiveRemove(directory);
    }
  }

  private static void apply(final Path directory, final DatabaseType type, final Step step, final List<Entry> model)
      throws Exception {
    final User user = USERS[step.user()];
    try (final var database = open(directory, type, user);
        final var session = database.beginResourceSession(RESOURCE);
        final var writer = session.beginNodeTrx()) {
      switch (step.kind()) {
        case COMMIT -> insert(writer);
        case EMPTY_COMMIT -> {
          // Nothing is changed before the commit.
        }
        case REVERT -> {
          if (!model.isEmpty()) {
            writer.revertTo(1 + step.target() % model.size());
          }
        }
        case TRUNCATE -> {
          if (model.size() > 1) {
            final int keep = 1 + step.target() % (model.size() - 1);
            writer.truncateTo(keep);
            model.subList(keep, model.size()).clear();
          }
          return;
        }
      }
      writer.commit(step.message());
      model.add(new Entry(user, step.message()));
    }
  }

  private static List<Entry> history(final Path directory, final DatabaseType type) {
    try (final var database = open(directory, type, new User("reader", new UUID(0L, 9L)));
        final var session = database.beginResourceSession(RESOURCE)) {
      return session.getHistory()
                    .reversed()
                    .stream()
                    .map(info -> new Entry(info.getUser(), info.getCommitMessage().orElse(null)))
                    .toList();
    }
  }

  @Provide
  Arbitrary<List<Step>> steps() {
    final Arbitrary<String> messages =
        Arbitraries.strings().withCharRange(' ', '\uD7FF').ofMaxLength(12).injectNull(0.5);
    return Combinators.combine(Arbitraries.of(Kind.class), messages, Arbitraries.integers().between(0, 2),
        Arbitraries.integers().between(0, 1_000), Arbitraries.of(true, false)).as(Step::new).list().ofMaxSize(12);
  }

  private static void insert(final NodeTrx writer) {
    if (writer instanceof JsonNodeTrx json) {
      json.moveToDocumentRoot();
      if (json.moveToFirstChild()) {
        json.insertNullValueAsFirstChild();
      } else {
        json.insertArrayAsFirstChild();
      }
    } else {
      final XmlNodeTrx xml = (XmlNodeTrx) writer;
      xml.moveToDocumentRoot();
      xml.moveToFirstChild();
      xml.insertElementAsFirstChild(new QNm("e"));
    }
  }

  private static void create(final Path directory, final DatabaseType type, final VersioningType versioning) {
    if (type == DatabaseType.JSON) {
      Databases.createJsonDatabase(new DatabaseConfiguration(directory));
    } else {
      Databases.createXmlDatabase(new DatabaseConfiguration(directory));
    }
    try (final var database = open(directory, type, USERS[0])) {
      database.createResource(ResourceConfiguration.newBuilder(RESOURCE).versioningApproach(versioning).build());
    }
  }

  private static Database<? extends ResourceSession<? extends NodeReadOnlyTrx, ? extends NodeTrx>> open(
      final Path directory, final DatabaseType type, final User user) {
    return type == DatabaseType.JSON
        ? Databases.openJsonDatabase(directory, user)
        : Databases.openXmlDatabase(directory, user);
  }

  private static Path temporaryDirectory() {
    try {
      return Files.createTempDirectory("sirix-commit-metadata");
    } catch (final IOException e) {
      throw new UncheckedIOException(e);
    }
  }
}
