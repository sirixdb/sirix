package io.sirix.query.function.xml.io;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.brackit.query.Query;
import io.brackit.query.QueryException;
import io.sirix.access.Databases;
import io.sirix.access.trx.node.HashType;
import io.sirix.api.RevisionInfo;
import io.sirix.query.SirixCompileChain;
import io.sirix.query.SirixQueryContext;
import io.sirix.query.node.BasicXmlDBStore;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Comparator;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * The options object of {@code xn:store} and {@code xn:load} (docs/STORE_LOAD_FUNCTIONS_SPEC.md,
 * "XML creation options").
 */
final class XmlStoreOptionsTest {
  private static final String DATABASE = "db";

  @TempDir
  Path directory;

  @Test
  void theHashTypeMemberSelectsTheKindOfTheCreatedResourceOnly() {
    final Path location = directory.resolve("stores");
    // A missing database: the option decides, not the builder's NONE.
    run(location, "xn:store('" + DATABASE + "','hashed',<a/>,{'hashType':'ROLLING'})");
    assertEquals(HashType.ROLLING, hashKind(location, "hashed"));
    // An existing database: a later call without options keeps the store's setting ...
    run(location, "xn:store('" + DATABASE + "','plain',<a/>)");
    assertEquals(HashType.NONE, hashKind(location, "plain"));
    // ... and a later call with options changes only the resource it creates.
    run(location, "xn:store('" + DATABASE + "','hashed-too',<a/>,{'hashType':'ROLLING'})");
    assertEquals(HashType.ROLLING, hashKind(location, "hashed-too"));
    assertEquals(HashType.ROLLING, hashKind(location, "hashed"));
    assertEquals(HashType.NONE, hashKind(location, "plain"));
  }

  @Test
  void theOptionsApplyToEveryResourceASequenceCreates() {
    final Path created = directory.resolve("created");
    run(created, "xn:store('" + DATABASE + "',(),(<a/>,<b/>),{'hashType':'ROLLING'})");
    assertEquals(List.of("resource1", "resource2"), resources(created));
    assertEquals(HashType.ROLLING, hashKind(created, "resource1"));
    assertEquals(HashType.ROLLING, hashKind(created, "resource2"));

    final Path existing = directory.resolve("existing");
    run(existing, "xn:store('" + DATABASE + "','first',<a/>)");
    run(existing, "xn:store('" + DATABASE + "',(),(<a/>,<b/>),{'hashType':'ROLLING'})");
    assertEquals(HashType.NONE, hashKind(existing, "first"));
    for (final String resource : resources(existing)) {
      if (!resource.equals("first")) {
        assertEquals(HashType.ROLLING, hashKind(existing, resource), resource);
      }
    }
    assertEquals(3, resources(existing).size());
  }

  @Test
  void loadTakesTheSameOptions() throws IOException {
    final Path first = Files.writeString(directory.resolve("first.xml"), "<a/>");
    final Path second = Files.writeString(directory.resolve("second.xml"), "<b/>");
    final Path location = directory.resolve("stores");
    run(location, "xn:load('" + DATABASE + "','loaded','" + first.toUri() + "',{'hashType':'ROLLING'})");
    assertEquals(HashType.ROLLING, hashKind(location, "loaded"));
    run(location, "xn:load('" + DATABASE + "','added','" + second.toUri() + "',{'hashType':'ROLLING'})");
    assertEquals(HashType.ROLLING, hashKind(location, "added"));
    run(location, "xn:load('" + DATABASE + "','plain','" + second.toUri() + "')");
    assertEquals(HashType.NONE, hashKind(location, "plain"));
    assertEquals(List.of("added", "loaded", "plain"), resources(location));
  }

  @Test
  void theCommitMembersAreTheCommitMetadata() {
    final Path location = directory.resolve("stores");
    run(location, "xn:store('" + DATABASE + "','created',<a/>,"
        + "{'commitMessage':'first','commitTimestamp':xs:dateTime('2024-01-01T00:00:00Z')})");
    run(location, "xn:store('" + DATABASE + "','added',<a/>,"
        + "{'commitMessage':'second','commitTimestamp':'2024-02-01T00:00:00Z'})");
    assertEquals("first 2024-01-01T00:00:00Z", commit(location, "created"));
    assertEquals("second 2024-02-01T00:00:00Z", commit(location, "added"));
    // The string form of the fourth argument is unchanged.
    run(location, "xn:store('" + DATABASE + "','message',<a/>,'third')");
    assertTrue(commit(location, "message").startsWith("third "), commit(location, "message"));
  }

  @Test
  void eachCommitMemberWorksWithoutTheOtherInObjectsAndLegacyArguments() throws IOException {
    final Path source = Files.writeString(directory.resolve("metadata.xml"), "<a/>");
    final String timestamp = "2024-03-01T00:00:00Z";
    for (final boolean load : List.of(false, true)) {
      final String function = load
          ? "xn:load"
          : "xn:store";
      final String input = load
          ? "'" + source.toUri() + "'"
          : "<a/>";
      for (final boolean object : List.of(false, true)) {
        for (final boolean message : List.of(false, true)) {
          final Path location = directory.resolve(function.substring(3) + "-" + object + "-" + message);
          final String argument = message
              ? (object
                  ? "{'commitMessage':'only'}"
                  : "'only'")
              : (object
                  ? "{'commitTimestamp':'" + timestamp + "'}"
                  : "(),xs:dateTime('" + timestamp + "')");
          // Both a missing database and an addition to an existing one keep the sole member.
          for (final String resource : List.of("created", "added")) {
            run(location, function + "('" + DATABASE + "','" + resource + "'," + input + "," + argument + ")");
            final String metadata = commit(location, resource);
            if (message) {
              assertTrue(metadata.startsWith("only "), metadata);
            } else {
              assertEquals(" " + timestamp, metadata);
            }
          }
        }
      }
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {
      // Outside the hashType domain (CONF-111).
      "{'hashType':'POSTORDER'}", "{'hashType':'rolling '}",
      // A value of the wrong kind.
      "{'hashType':1}", "{'hashType':true()}", "{'commitMessage':1}", "{'commitTimestamp':'yesterday'}",
      // A member the function does not have: never read as a default.
      "{'hashtype':'ROLLING'}", "{'hashType':'ROLLING','storageType':'MEMORY_MAPPED'}"})
  void anInvalidObjectIsRefusedBeforeAnythingIsCreated(final String options) throws IOException {
    final Path source = Files.writeString(directory.resolve("source.xml"), "<a/>");
    for (final String call : List.of("xn:store('" + DATABASE + "','refused',<a/>," + options + ")",
        "xn:store('" + DATABASE + "',(),(<a/>,<b/>)," + options + ")",
        "xn:load('" + DATABASE + "','refused','" + source.toUri() + "'," + options + ")")) {
      // A missing database stays missing.
      final Path missing = Files.createTempDirectory(directory, "missing");
      final QueryException refused = assertThrows(QueryException.class, () -> run(missing, call), call);
      assertNamesMember(refused.getMessage(), options);
      assertFalse(Files.exists(missing.resolve(DATABASE)), call + " created the database");

      // An existing database keeps exactly its resources.
      final Path existing = Files.createTempDirectory(directory, "existing");
      run(existing, "xn:store('" + DATABASE + "','kept',<a/>)");
      final QueryException refusedAgain = assertThrows(QueryException.class, () -> run(existing, call), call);
      assertNamesMember(refusedAgain.getMessage(), options);
      assertEquals(List.of("kept"), resources(existing), call);
    }
  }

  @Test
  void aRefusedHashTypeNamesTheValueAndTheSupportedKinds() {
    final QueryException refused = assertThrows(QueryException.class,
        () -> run(directory.resolve("stores"), "xn:store('" + DATABASE + "','r',<a/>,{'hashType':'POSTORDER'})"));
    final String message = refused.getMessage();
    assertTrue(message.contains("hashType") && message.contains("POSTORDER") && message.contains("NONE")
        && message.contains("ROLLING"), message);
  }

  @Test
  void aFifthArgumentBesideAnOptionsObjectIsRefused() throws IOException {
    final Path source = Files.writeString(directory.resolve("source.xml"), "<a/>");
    for (final String call : List.of(
        "xn:store('" + DATABASE + "','r',<a/>,{'hashType':'ROLLING'},xs:dateTime('2024-01-01T00:00:00Z'))",
        "xn:load('" + DATABASE + "','r','" + source.toUri() + "',{},xs:dateTime('2024-01-01T00:00:00Z'))")) {
      final Path location = Files.createTempDirectory(directory, "fifth");
      final QueryException refused = assertThrows(QueryException.class, () -> run(location, call), call);
      assertTrue(refused.getMessage().contains("commitTimestamp"), refused.getMessage());
      assertFalse(Files.exists(location.resolve(DATABASE)), call + " created the database");
    }
  }

  @Test
  void anEmptyObjectKeepsTheStoreSettings() {
    final Path location = directory.resolve("stores");
    try (
        final BasicXmlDBStore store =
            BasicXmlDBStore.newBuilder().location(location).hashType(HashType.ROLLING).build();
        final SirixQueryContext context = SirixQueryContext.createWithNodeStore(store);
        final SirixCompileChain chain = SirixCompileChain.createWithNodeStore(store)) {
      new Query(chain, "xn:store('" + DATABASE + "','kept',<a/>,{})").evaluate(context);
      new Query(chain, "xn:store('" + DATABASE + "','chosen',<a/>,{'hashType':'NONE'})").evaluate(context);
    }
    assertEquals(HashType.ROLLING, hashKind(location, "kept"));
    assertEquals(HashType.NONE, hashKind(location, "chosen"));
  }

  /** The refusal names the member the object got wrong. */
  private static void assertNamesMember(final String message, final String options) {
    final String member = options.substring(options.lastIndexOf("{'") + 2).contains("storageType")
        ? "storageType"
        : options.substring(2, options.indexOf('\'', 2));
    assertTrue(message.contains(member), "the refusal of " + options + " names " + member + ": " + message);
  }

  private static void run(final Path location, final String query) {
    try (final BasicXmlDBStore store = BasicXmlDBStore.newBuilder().location(location).build();
        final SirixQueryContext context = SirixQueryContext.createWithNodeStore(store);
        final SirixCompileChain chain = SirixCompileChain.createWithNodeStore(store)) {
      new Query(chain, query).evaluate(context);
    }
  }

  private static HashType hashKind(final Path location, final String resource) {
    try (final var database = Databases.openXmlDatabase(location.resolve(DATABASE));
        final var session = database.beginResourceSession(resource)) {
      return session.getResourceConfig().hashType;
    }
  }

  private static List<String> resources(final Path location) {
    try (final var database = Databases.openXmlDatabase(location.resolve(DATABASE))) {
      return database.listResources().stream().map(path -> path.getFileName().toString()).sorted().toList();
    }
  }

  /** Message and timestamp of the resource's first commit. */
  private static String commit(final Path location, final String resource) {
    try (final var database = Databases.openXmlDatabase(location.resolve(DATABASE));
        final var session = database.beginResourceSession(resource)) {
      final RevisionInfo revision =
          session.getHistory().stream().max(Comparator.comparingInt(RevisionInfo::getRevision)).orElseThrow();
      return revision.getCommitMessage().orElse("") + " " + revision.getRevisionTimestamp();
    }
  }
}
