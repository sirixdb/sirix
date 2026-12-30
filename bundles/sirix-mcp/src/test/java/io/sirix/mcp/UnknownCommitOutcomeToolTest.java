package io.sirix.mcp;

import io.modelcontextprotocol.spec.McpSchema.CallToolRequest;
import io.modelcontextprotocol.spec.McpSchema.CallToolResult;
import io.modelcontextprotocol.spec.McpSchema.TextContent;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.io.fault.ForceFaults;
import io.sirix.io.fault.ForceFaults.Loss;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A write tool whose commit has an unknown outcome ({@code TXN-705}) does not answer "Operation
 * failed": the result names the revision and its commit timestamp, the failed force is not issued
 * again, and the history then shows which outcome occurred.
 */
@Isolated
@Verifies("TXN-705")
final class UnknownCommitOutcomeToolTest {

  private static final String DATABASE = "db";

  private static final String RESOURCE = "resource";

  @TempDir
  Path directory;

  @TempDir
  Path auditDirectory;

  private Path audit;

  private ForceFaults faults;

  private ToolHandlers tools;

  @BeforeEach
  void setUp() throws IOException {
    final Path database = directory.resolve(DATABASE);
    Databases.createJsonDatabase(new DatabaseConfiguration(database));
    try (final var db = Databases.openJsonDatabase(database)) {
      db.createResource(ResourceConfiguration.newBuilder(RESOURCE).build());
      try (final var session = db.beginResourceSession(RESOURCE); final JsonNodeTrx wtx = session.beginNodeTrx()) {
        wtx.insertSubtreeAsFirstChild(JsonShredder.createStringReader("{\"name\":\"Alice\",\"tags\":[1,2]}"));
      }
    }
    audit = auditDirectory.resolve("audit.jsonl");
    final McpServerConfig defaults = McpServerConfig.defaults(directory);
    final McpServerConfig config = new McpServerConfig(defaults.name(), defaults.version(), defaults.transport(),
        defaults.databasePath(), false, defaults.allowDatabases(), defaults.denyDatabases(), defaults.allowResources(),
        defaults.maxResultSize(), defaults.maxStringValueLength(), defaults.sanitizeOutput(),
        defaults.confirmDestructive(), true, audit.toString());
    final AccessControl accessControl = new AccessControl(config);
    tools = new ToolHandlers(config, accessControl, new OutputSanitizer(config), new SnapshotRegistry(accessControl),
        AuditLog.create(config));
    faults = ForceFaults.install(directory.toRealPath());
  }

  @AfterEach
  void tearDown() {
    faults.close();
  }

  @ParameterizedTest
  @ValueSource(strings = {"update", "delete", "revert"})
  void aWriteToolReportsTheUnknownOutcomeAndTheHistoryResolvesIt(final String tool) throws IOException {
    if (tool.equals("revert")) {
      assertThat(call("update").isError()).isFalse();
    }
    final int head = newestRevision();
    faults.arm(1, Loss.LOST);

    final CallToolResult result = call(tool);

    assertThat(faults.fired()).as("the armed barrier was never reached").isTrue();
    assertThat(result.isError()).isTrue();
    assertThat(text(result)).doesNotContain("Operation failed");
    final Map<String, Object> report = content(result);
    assertThat(report).containsEntry("code", ToolHandlers.COMMIT_OUTCOME_UNKNOWN);
    assertThat(report).containsEntry("database", DATABASE);
    assertThat(report).containsEntry("resource", RESOURCE);
    assertThat(report).containsEntry("revision", head + 1);
    assertThat(report).containsEntry("message", ToolHandlers.COMMIT_OUTCOME_UNKNOWN_MESSAGE);
    assertThat(faults.barriersAfterFailure()).as("barriers: %s", faults.trace()).isZero();
    // The audit trail records the call as neither a success nor an error.
    final List<String> entries = Files.readAllLines(audit);
    assertThat(entries.getLast()).contains("\"status\":\"unknown\"").contains("revision " + (head + 1) + " ");

    // The tool call closed the database, so the history is what a reopened store shows.
    faults.arm(0, Loss.KEPT);
    final String history = history();
    assertThat(history).doesNotContain("commitOutcome");
    final int resolved = newestRevision();
    assertThat(resolved).isBetween(head, head + 1);
    if (resolved == head + 1) {
      assertThat(history).contains("\"timestamp\":\"" + report.get("timestamp") + "\"");
    } else {
      assertThat(history).doesNotContain("\"timestamp\":\"" + report.get("timestamp") + "\"");
    }

    // The resource accepts writes again, on top of the resolved history: the same call if it did
    // not happen, and otherwise one that undoes it.
    final CallToolResult next = call(resolved == head
        ? tool
        : "revert");
    assertThat(next.isError()).as(text(next)).isFalse();
    assertThat(newestRevision()).isEqualTo(resolved + 1);
  }

  /**
   * Clause 7: an overlapping call holds the database, and with it the fence. The history says that it
   * cannot tell, and another write is refused as one that changed nothing and may be repeated.
   */
  @Test
  void whileAnotherCallHoldsTheDatabaseTheHistoryDoesNotPretendToKnow() throws IOException {
    final int head = newestRevision();
    try (final var held = Databases.openJsonDatabase(directory.resolve(DATABASE))) {
      assertThat(held.isOpen()).isTrue();
      faults.arm(1, Loss.LOST);
      final Map<String, Object> failed = content(call("update"));
      assertThat(failed).containsEntry("code", ToolHandlers.COMMIT_OUTCOME_UNKNOWN);

      assertThat(history()).contains("\"commitOutcome\":\"unknown\"").contains("\"revision\":" + (head + 1));
      final CallToolResult refused = call("update");
      assertThat(refused.isError()).isTrue();
      final Map<String, Object> report = content(refused);
      assertThat(report).containsEntry("code", ToolHandlers.COMMIT_OUTCOME_REFUSED);
      assertThat(report).containsEntry("message", ToolHandlers.COMMIT_OUTCOME_REFUSED_MESSAGE);
      assertThat(report).containsEntry("resource", RESOURCE);
      assertThat(report).containsEntry("timestamp", failed.get("timestamp"));
      assertThat(Files.readAllLines(audit).getLast()).contains("\"status\":\"refused\"");
      faults.arm(0, Loss.KEPT);
    }

    assertThat(history()).doesNotContain("commitOutcome").doesNotContain("\"revision\":" + (head + 1));
    assertThat(call("update").isError()).isFalse();
    assertThat(newestRevision()).isEqualTo(head + 1);
  }

  /**
   * Clause 3: the beacons of the failed commit are readable, and still the history of the held
   * database ends at the published revision and names the one after it as unknown.
   */
  @Test
  void whileAnotherCallHoldsTheDatabaseTheHistoryDoesNotListTheUncertainRevision() {
    final int head = newestRevision();
    try (final var held = Databases.openJsonDatabase(directory.resolve(DATABASE))) {
      assertThat(held.isOpen()).isTrue();
      // The second barrier follows the write of the beacons.
      faults.arm(2, Loss.KEPT);
      final Map<String, Object> failed = content(call("update"));
      assertThat(failed).containsEntry("code", ToolHandlers.COMMIT_OUTCOME_UNKNOWN);
      assertThat(failed).containsEntry("revision", head + 1);

      assertThat(newestRevision()).isEqualTo(head);
      assertThat(history()).contains("\"commitOutcome\":\"unknown\"")
                           .contains("\"revision\":" + (head + 1))
                           .doesNotContain("\"revision\":" + (head + 2))
                           .doesNotContain("\"timestamp\":\"" + failed.get("timestamp") + "\"");
      assertThat(faults.barriersAfterFailure()).as("barriers: %s", faults.trace()).isZero();
      faults.arm(0, Loss.KEPT);
    }

    // The instance has ended: the files decide, and they hold the revision.
    assertThat(newestRevision()).isEqualTo(head + 1);
    assertThat(history()).doesNotContain("commitOutcome");
  }

  private String history() {
    return text(tools.history(null, request(Map.of("database", DATABASE, "resource", RESOURCE))));
  }

  private CallToolResult call(final String tool) {
    final Map<String, Object> arguments = new HashMap<>();
    arguments.put("database", DATABASE);
    arguments.put("resource", RESOURCE);
    return switch (tool) {
      case "update" -> {
        arguments.put("nodeKey", 2);
        arguments.put("value", "Bob");
        yield tools.update(null, request(arguments));
      }
      case "delete" -> {
        arguments.put("nodeKey", 2);
        yield tools.delete(null, request(arguments));
      }
      case "revert" -> {
        arguments.put("revision", 1);
        yield tools.revert(null, request(arguments));
      }
      default -> throw new IllegalArgumentException(tool);
    };
  }

  private int newestRevision() {
    try (final var db = Databases.openJsonDatabase(directory.resolve(DATABASE));
        final var session = db.beginResourceSession(RESOURCE)) {
      return session.getMostRecentRevisionNumber();
    }
  }

  private static Map<String, Object> content(final CallToolResult result) {
    final Map<String, Object> content = new HashMap<>();
    ((Map<?, ?>) result.structuredContent()).forEach((key, value) -> content.put((String) key, value));
    return content;
  }

  private static CallToolRequest request(final Map<String, Object> arguments) {
    return new CallToolRequest("test", arguments);
  }

  private static String text(final CallToolResult result) {
    return ((TextContent) result.content().getFirst()).text();
  }
}
