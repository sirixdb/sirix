package io.sirix.mcp;

import io.modelcontextprotocol.spec.McpSchema.CallToolRequest;
import io.modelcontextprotocol.spec.McpSchema.CallToolResult;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.service.json.serialize.JsonSerializer;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.io.IOException;
import java.io.StringWriter;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Another writer is at work when a write tool is called and commits while the tool waits. The tool
 * takes the writer first, so its change is made on top of the other one.
 */
@Verifies("REST-231")
final class OverlappingWriteToolTest {

  private static final String DATABASE = "db";

  private static final String RESOURCE = "resource";

  @TempDir
  Path directory;

  private ToolHandlers tools;

  @BeforeEach
  void setUp() throws IOException {
    final Path database = directory.resolve(DATABASE);
    Databases.createJsonDatabase(new DatabaseConfiguration(database));
    try (final var db = Databases.openJsonDatabase(database)) {
      db.createResource(ResourceConfiguration.newBuilder(RESOURCE).build());
      try (final var session = db.beginResourceSession(RESOURCE); final JsonNodeTrx wtx = session.beginNodeTrx()) {
        wtx.insertSubtreeAsFirstChild(JsonShredder.createStringReader("[\"first\",\"second\"]"));
      }
    }
    final McpServerConfig defaults = McpServerConfig.defaults(directory);
    final McpServerConfig config = new McpServerConfig(defaults.name(), defaults.version(), defaults.transport(),
        defaults.databasePath(), false, defaults.allowDatabases(), defaults.denyDatabases(), defaults.allowResources(),
        defaults.maxResultSize(), defaults.maxStringValueLength(), defaults.sanitizeOutput(),
        defaults.confirmDestructive(), false, defaults.auditLogPath());
    final AccessControl accessControl = new AccessControl(config);
    tools = new ToolHandlers(config, accessControl, new OutputSanitizer(config), new SnapshotRegistry(accessControl),
        AuditLog.create(config));
  }

  @ParameterizedTest
  @CsvSource(delimiter = '|', quoteCharacter = '`', textBlock = """
      update | ["changed","second",1001]
      delete | ["second",1001]
      revert | ["first","second"]
      """)
  void aWriteToolChangesTheRevisionOfTheOtherWriter(final String tool, final String expected) throws Exception {
    final CompletableFuture<CallToolResult> called;
    try (final var db = Databases.openJsonDatabase(directory.resolve(DATABASE));
        final var session = db.beginResourceSession(RESOURCE);
        final JsonNodeTrx other = session.beginNodeTrx()) {
      other.moveToDocumentRoot();
      other.moveToFirstChild();
      other.insertNumberValueAsLastChild(1001);
      called = CompletableFuture.supplyAsync(() -> call(tool));
      Thread.sleep(300);
      assertThat(called).isNotDone();
      other.commit();
    }

    assertThat(called.get(20, TimeUnit.SECONDS).isError()).isFalse();
    try (final var db = Databases.openJsonDatabase(directory.resolve(DATABASE));
        final var session = db.beginResourceSession(RESOURCE);
        final var out = new StringWriter()) {
      new JsonSerializer.Builder(session, out).build().call();
      assertThat(out.toString()).isEqualTo(expected);
      assertThat(session.getMostRecentRevisionNumber()).isEqualTo(3);
    }
  }

  private CallToolResult call(final String tool) {
    final Map<String, Object> arguments = new HashMap<>(Map.of("database", DATABASE, "resource", RESOURCE));
    return switch (tool) {
      case "update" -> {
        arguments.putAll(Map.of("nodeKey", 2, "value", "changed"));
        yield tools.update(null, new CallToolRequest("test", arguments));
      }
      case "delete" -> {
        arguments.put("nodeKey", 2);
        yield tools.delete(null, new CallToolRequest("test", arguments));
      }
      case "revert" -> {
        arguments.put("revision", 1);
        yield tools.revert(null, new CallToolRequest("test", arguments));
      }
      default -> throw new IllegalArgumentException(tool);
    };
  }
}
