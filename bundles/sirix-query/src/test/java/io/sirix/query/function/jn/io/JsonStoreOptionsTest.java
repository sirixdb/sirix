package io.sirix.query.function.jn.io;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.brackit.query.Query;
import io.brackit.query.QueryException;
import io.brackit.query.atomic.Bool;
import io.brackit.query.atomic.QNm;
import io.brackit.query.atomic.Str;
import io.brackit.query.jdm.Sequence;
import io.brackit.query.jsonitem.object.ArrayObject;
import io.sirix.access.Databases;
import io.sirix.access.trx.node.HashType;
import io.sirix.query.SirixCompileChain;
import io.sirix.query.SirixQueryContext;
import io.sirix.query.function.jn.JNFun;
import io.sirix.query.json.BasicJsonDBStore;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * The {@code hashType} and {@code descendantCounts} members of the {@code jn:store} and
 * {@code jn:load} options object together (CONF-110): node hashes require descendant counts, so
 * {@code ROLLING} with {@code descendantCounts} false is refused with the invalid-argument error,
 * naming both, before anything is created - whether the call chooses both or one of them is the
 * store's setting.
 */
final class JsonStoreOptionsTest {
  private static final String DATABASE = "db";

  @TempDir
  Path directory;

  @Test
  void hashesWithoutCountsAreRefusedBeforeAnythingIsCreated() throws IOException {
    final Path source = Files.writeString(directory.resolve("source.json"), "[1]");
    final String options = "{'hashType':'ROLLING','descendantCounts':false()}";
    for (final String call : creations(source, options)) {
      // A missing database stays missing.
      final Path missing = Files.createTempDirectory(directory, "missing");
      assertNamesBothSettings(
          assertThrows(QueryException.class, () -> run(BasicJsonDBStore.newBuilder().location(missing), call), call));
      assertFalse(Files.exists(missing.resolve(DATABASE)), call + " created the database");

      // An existing database keeps exactly its resources.
      final Path existing = Files.createTempDirectory(directory, "existing");
      run(BasicJsonDBStore.newBuilder().location(existing), "jn:store('" + DATABASE + "','kept','[1]')");
      assertNamesBothSettings(
          assertThrows(QueryException.class, () -> run(BasicJsonDBStore.newBuilder().location(existing), call), call));
      assertEquals(List.of("kept"), resources(existing), call);
    }
  }

  @Test
  void hashesWithoutCountsAreRefusedWhenOneOfTheTwoIsTheStoreSetting() throws IOException {
    final Path source = Files.writeString(directory.resolve("source.json"), "[1]");
    for (final boolean storeHashes : List.of(true, false)) {
      final String options = storeHashes
          ? "{'descendantCounts':false()}"
          : "{'hashType':'ROLLING'}";
      for (final String call : creations(source, options)) {
        // A missing database stays missing.
        final Path missing = Files.createTempDirectory(directory, "missing");
        assertNamesBothSettings(assertThrows(QueryException.class, () -> run(store(missing, storeHashes), call), call));
        assertFalse(Files.exists(missing.resolve(DATABASE)), call + " created the database");

        // An existing database keeps exactly its resources.
        final Path existing = Files.createTempDirectory(directory, "existing");
        run(store(existing, storeHashes), "jn:store('" + DATABASE + "','kept','[1]')");
        assertNamesBothSettings(
            assertThrows(QueryException.class, () -> run(store(existing, storeHashes), call), call));
        assertEquals(List.of("kept"), resources(existing), call);
      }
    }
  }

  /**
   * The store's Java interface raises the query module's invalid-argument error for the same pair.
   */
  @Test
  void theStoreRefusesTheOptionsObjectWithTheInvalidArgumentError() {
    final Path location = directory.resolve("stores");
    final ArrayObject options = new ArrayObject(new QNm[] {new QNm("hashType"), new QNm("descendantCounts")},
        new Sequence[] {new Str("ROLLING"), Bool.FALSE});
    try (final BasicJsonDBStore store = BasicJsonDBStore.newBuilder().location(location).build()) {
      final QueryException refused =
          assertThrows(QueryException.class, () -> store.create(DATABASE, "refused", "[1]", options));
      assertEquals(JNFun.ERR_INVALID_ARGUMENT, refused.getCode());
      assertNamesBothSettings(refused);
    }
    assertFalse(Files.exists(location.resolve(DATABASE)), "the refused call created the database");
  }

  /** The creating calls: one string, a sequence of strings and a loaded source. */
  private static List<String> creations(final Path source, final String options) {
    return List.of("jn:store('" + DATABASE + "','refused','[1]'," + options + ")",
        "jn:store('" + DATABASE + "',(),('[1]','[2]')," + options + ")",
        "jn:load('" + DATABASE + "','refused','" + source.toUri() + "'," + options + ")");
  }

  /** A store whose own settings are ROLLING with counts, or NONE without counts. */
  private static BasicJsonDBStore.Builder store(final Path location, final boolean hashes) {
    return hashes
        ? BasicJsonDBStore.newBuilder().location(location).hashType(HashType.ROLLING)
        : BasicJsonDBStore.newBuilder().location(location).descendantCounts(false);
  }

  private static void assertNamesBothSettings(final QueryException refused) {
    final String message = refused.getMessage();
    assertTrue(message.contains("hashType") && message.contains("descendantCounts"),
        "the refusal names hashType and descendantCounts: " + message);
  }

  private static void run(final BasicJsonDBStore.Builder builder, final String query) {
    try (final BasicJsonDBStore store = builder.build();
        final SirixQueryContext context = SirixQueryContext.createWithJsonStore(store);
        final SirixCompileChain chain = SirixCompileChain.createWithJsonStore(store)) {
      new Query(chain, query).evaluate(context);
    }
  }

  private static List<String> resources(final Path location) {
    try (final var database = Databases.openJsonDatabase(location.resolve(DATABASE))) {
      return database.listResources().stream().map(path -> path.getFileName().toString()).sorted().toList();
    }
  }
}
