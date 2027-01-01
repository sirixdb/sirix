package io.sirix.mcp;

import io.modelcontextprotocol.spec.McpSchema.CallToolRequest;
import io.modelcontextprotocol.spec.McpSchema.CallToolResult;
import io.modelcontextprotocol.spec.McpSchema.TextContent;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.io.StorageType;
import io.sirix.io.fault.FaultInjectingStorage;
import io.sirix.io.fault.FaultInjectingWriter.Point;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.service.xml.shredder.XmlShredder;
import io.sirix.spec.Verifies;
import java.io.IOException;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.Map;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * TXN-307: a write tool whose commit succeeded and whose write transaction could not be closed
 * answers with the stored revision. "Operation failed" would make the caller store the same again.
 */
@Isolated
@Verifies("TXN-307")
final class CloseFailureToolTest {

  private static final String RESOURCE = "resource";

  /** The insertion puts a document into a resource that has none. */
  private static final String EMPTY = "empty";

  @TempDir
  Path directory;

  private ToolHandlers tools;

  @BeforeEach
  void setUp() throws IOException {
    FaultInjectingStorage.install(directory.toRealPath());
    Databases.createJsonDatabase(new DatabaseConfiguration(directory.resolve("json")));
    try (final var db = Databases.openJsonDatabase(directory.resolve("json"))) {
      db.createResource(ResourceConfiguration.newBuilder(RESOURCE).storageType(StorageType.FILE_CHANNEL).build());
      try (final var session = db.beginResourceSession(RESOURCE); final JsonNodeTrx wtx = session.beginNodeTrx()) {
        wtx.insertSubtreeAsFirstChild(JsonShredder.createStringReader("{\"name\":\"Alice\",\"tags\":[1,2]}"));
      }
      db.createResource(ResourceConfiguration.newBuilder(EMPTY).storageType(StorageType.FILE_CHANNEL).build());
    }
    Databases.createXmlDatabase(new DatabaseConfiguration(directory.resolve("xml")));
    try (final var db = Databases.openXmlDatabase(directory.resolve("xml"))) {
      db.createResource(ResourceConfiguration.newBuilder(RESOURCE).storageType(StorageType.FILE_CHANNEL).build());
      try (final var session = db.beginResourceSession(RESOURCE); final var wtx = session.beginNodeTrx()) {
        wtx.insertSubtreeAsFirstChild(XmlShredder.createStringReader("<a/>"));
      }
    }
    final McpServerConfig defaults = McpServerConfig.defaults(directory);
    final McpServerConfig config = new McpServerConfig(defaults.name(), defaults.version(), defaults.transport(),
        defaults.databasePath(), false, defaults.allowDatabases(), defaults.denyDatabases(), defaults.allowResources(),
        defaults.maxResultSize(), defaults.maxStringValueLength(), defaults.sanitizeOutput(),
        defaults.confirmDestructive(), defaults.auditLog(), defaults.auditLogPath());
    final AccessControl accessControl = new AccessControl(config);
    tools = new ToolHandlers(config, accessControl, new OutputSanitizer(config), new SnapshotRegistry(accessControl),
        AuditLog.create(config));
  }

  @AfterEach
  void tearDown() {
    FaultInjectingStorage.uninstall();
  }

  @ParameterizedTest
  @ValueSource(strings = {"insert", "update", "delete", "revert", "create json", "create xml"})
  void aWriteToolWhoseCloseFailsAnswersWithTheStoredRevision(final String tool) {
    final String resource = tool.equals("insert")
        ? EMPTY
        : RESOURCE;
    final int stored = tool.equals("insert")
        ? 1
        : 2;
    // A revert goes on with a new writer, and the commit with one more.
    FaultInjectingStorage.failInCloseAfterCommitOf(resource, Point.BEFORE_CLOSE, tool.equals("revert")
        ? 2
        : 1);

    final CallToolResult result = call(tool);

    assertThat(FaultInjectingStorage.hasFailedInWriter()).as("the close was never reached").isTrue();
    assertThat(result.isError()).as(text(result)).isFalse();
    assertThat(text(result)).containsPattern("revision\\W+" + stored + "\\b");
    assertThat(newestRevision(tool.equals("create xml"), resource)).isEqualTo(stored);

    assertThat(call("revert").isError()).isFalse();
  }

  private CallToolResult call(final String tool) {
    final Map<String, Object> arguments = new HashMap<>();
    arguments.put("database", tool.equals("create xml")
        ? "xml"
        : "json");
    arguments.put("resource", RESOURCE);
    final CallToolRequest request = new CallToolRequest("test", arguments);
    return switch (tool) {
      case "insert" -> {
        arguments.put("resource", EMPTY);
        arguments.put("data", "[3]");
        yield tools.insert(null, request);
      }
      case "update" -> {
        arguments.put("nodeKey", 2);
        arguments.put("value", "Bob");
        yield tools.update(null, request);
      }
      case "delete" -> {
        arguments.put("nodeKey", 2);
        yield tools.delete(null, request);
      }
      case "revert" -> {
        arguments.put("revision", 1);
        yield tools.revert(null, request);
      }
      case "create json" -> {
        arguments.put("data", "[3]");
        arguments.put("overwrite", true);
        yield tools.createResource(null, request);
      }
      case "create xml" -> {
        arguments.put("data", "<b/>");
        arguments.put("format", "xml");
        arguments.put("overwrite", true);
        yield tools.createResource(null, request);
      }
      default -> throw new IllegalArgumentException(tool);
    };
  }

  private int newestRevision(final boolean xml, final String resource) {
    if (xml) {
      try (final var db = Databases.openXmlDatabase(directory.resolve("xml"));
          final var session = db.beginResourceSession(resource)) {
        return session.getMostRecentRevisionNumber();
      }
    }
    try (final var db = Databases.openJsonDatabase(directory.resolve("json"));
        final var session = db.beginResourceSession(resource)) {
      return session.getMostRecentRevisionNumber();
    }
  }

  private static String text(final CallToolResult result) {
    return ((TextContent) result.content().getFirst()).text();
  }
}
