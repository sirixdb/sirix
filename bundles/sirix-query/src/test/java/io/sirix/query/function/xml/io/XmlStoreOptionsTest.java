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

  /**
   * CONF-110 through the options object: {@code ROLLING} with {@code descendantCounts} false is
   * refused naming both members, and nothing is created.
   */
  @Test
  void hashesWithoutCountsAreRefusedBeforeAnythingIsCreated() throws IOException {
    final String options = "{'hashType':'ROLLING','descendantCounts':false()}";
    final Path source = Files.writeString(directory.resolve("source.xml"), "<a/>");
    for (final String call : creations(source, options)) {
      // A missing database stays missing.
      final Path missing = Files.createTempDirectory(directory, "missing");
      assertNamesBothSettings(assertThrows(QueryException.class, () -> run(missing, call), call));
      assertFalse(Files.exists(missing.resolve(DATABASE)), call + " created the database");

      // An existing database keeps exactly its resources.
      final Path existing = Files.createTempDirectory(directory, "existing");
      run(existing, "xn:store('" + DATABASE + "','kept',<a/>)");
      assertNamesBothSettings(assertThrows(QueryException.class, () -> run(existing, call), call));
      assertEquals(List.of("kept"), resources(existing), call);
    }
  }

  /**
   * The hash kind may be the store's setting and the call's only choice {@code descendantCounts}
   * false, or the other way round: the pair the created resource would get is refused all the same,
   * before a database is created.
   */
  @Test
  void hashesWithoutCountsAreRefusedWhenOneOfTheTwoIsTheStoreSetting() throws IOException {
    final Path source = Files.writeString(directory.resolve("source.xml"), "<a/>");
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
        run(store(existing, storeHashes), "xn:store('" + DATABASE + "','kept',<a/>)");
        assertNamesBothSettings(
            assertThrows(QueryException.class, () -> run(store(existing, storeHashes), call), call));
        assertEquals(List.of("kept"), resources(existing), call);
      }
    }
  }

  /**
   * A call that chooses one of the two settings keeps the store's other one where the pair is legal.
   */
  @Test
  void aLegalChoiceIsCombinedWithTheStoreSetting() {
    final Path hashed = directory.resolve("hashed");
    run(store(hashed, true), "xn:store('" + DATABASE + "','counted',<a/>,{'descendantCounts':true()})");
    assertEquals(HashType.ROLLING, hashKind(hashed, "counted"));
    assertTrue(storesCounts(hashed, "counted"));

    final Path uncounted = directory.resolve("uncounted");
    run(store(uncounted, false), "xn:store('" + DATABASE + "','kept',<a/>,{})");
    run(store(uncounted, false), "xn:store('" + DATABASE + "','plain',<a/>,{'hashType':'NONE'})");
    run(store(uncounted, false),
        "xn:store('" + DATABASE + "','both',<a/>,{'hashType':'ROLLING','descendantCounts':true()})");
    assertFalse(storesCounts(uncounted, "kept"));
    assertFalse(storesCounts(uncounted, "plain"));
    assertEquals(HashType.NONE, hashKind(uncounted, "plain"));
    assertTrue(storesCounts(uncounted, "both"));
    assertEquals(HashType.ROLLING, hashKind(uncounted, "both"));
  }

  /**
   * "The whole object MUST be validated before any database, resource or source is touched": a call
   * whose object is invalid reports the object, not the source it never opened.
   */
  @ParameterizedTest
  @ValueSource(strings = {"{'hashType':'POSTORDER'}", "{'descendantCounts':'false'}", "{'commitTimestamp':'yesterday'}",
      "{'hashtype':'ROLLING'}", "{'hashType':'ROLLING','descendantCounts':false()}"})
  void anInvalidObjectIsRefusedBeforeASourceIsOpened(final String options) {
    final Path absent = directory.resolve("absent.xml");
    final Path location = directory.resolve("stores");
    final String call = "xn:load('" + DATABASE + "','refused','" + absent.toUri() + "'," + options + ")";
    final QueryException refused = assertThrows(QueryException.class, () -> run(location, call), call);
    assertNamesMember(refused.getMessage(), options);
    assertFalse(refused.getMessage().contains("absent.xml"), "the source was opened first: " + refused.getMessage());
    assertFalse(Files.exists(location.resolve(DATABASE)), call + " created the database");
  }

  /**
   * The three creating calls of the specification: one node, a sequence of nodes and a loaded source.
   */
  private static List<String> creations(final Path source, final String options) {
    return List.of("xn:store('" + DATABASE + "','refused',<a/>," + options + ")",
        "xn:store('" + DATABASE + "',(),(<a/>,<b/>)," + options + ")",
        "xn:load('" + DATABASE + "','refused','" + source.toUri() + "'," + options + ")");
  }

  /** A store whose own settings are ROLLING with counts, or NONE without counts. */
  private static BasicXmlDBStore.Builder store(final Path location, final boolean hashes) {
    return hashes
        ? BasicXmlDBStore.newBuilder().location(location).hashType(HashType.ROLLING)
        : BasicXmlDBStore.newBuilder().location(location).descendantCounts(false);
  }

  private static void assertNamesBothSettings(final QueryException refused) {
    final String message = refused.getMessage();
    assertTrue(message.contains("hashType") && message.contains("descendantCounts"),
        "the refusal names hashType and descendantCounts: " + message);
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

  private static void run(final BasicXmlDBStore.Builder builder, final String query) {
    try (final BasicXmlDBStore store = builder.build();
        final SirixQueryContext context = SirixQueryContext.createWithNodeStore(store);
        final SirixCompileChain chain = SirixCompileChain.createWithNodeStore(store)) {
      new Query(chain, query).evaluate(context);
    }
  }

  private static boolean storesCounts(final Path location, final String resource) {
    try (final var database = Databases.openXmlDatabase(location.resolve(DATABASE));
        final var session = database.beginResourceSession(resource)) {
      return session.getResourceConfig().hasDescendantCounts();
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
