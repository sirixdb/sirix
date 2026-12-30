package io.sirix.mcp;

import static org.assertj.core.api.Assertions.assertThat;

import io.modelcontextprotocol.spec.McpSchema.CallToolRequest;
import io.modelcontextprotocol.spec.McpSchema.CallToolResult;
import io.modelcontextprotocol.spec.McpSchema.TextContent;
import io.sirix.access.Databases;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.service.json.serialize.JsonSerializer;
import io.sirix.spec.Verifies;
import java.io.IOException;
import java.io.StringWriter;
import java.nio.file.Path;
import java.util.Map;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * A tool stores exactly the value it is given, or answers with an error and stores nothing
 * (TXN-921).
 */
class ExactValueToolTest {

  private static final String DATABASE = "exact";
  private static final String RESOURCE = "data";

  @TempDir
  Path directory;

  private ToolHandlers handlers;

  @BeforeEach
  void open() throws IOException {
    final var config = McpServerConfig.defaults(directory).withReadOnly(false);
    final var access = new AccessControl(config);
    handlers = new ToolHandlers(config, access, new OutputSanitizer(config), new SnapshotRegistry(access),
        AuditLog.create(config));
    assertThat(create("[1,true,\"a\",{\"b\":2}]", false).isError()).isFalse();
  }

  private CallToolResult create(final String data, final boolean overwrite) {
    return handlers.createResource(null, new CallToolRequest("sirix_create_resource",
        Map.of("database", DATABASE, "resource", RESOURCE, "data", data, "overwrite", overwrite)));
  }

  private CallToolResult update(final long key, final String value) {
    return handlers.update(null, new CallToolRequest("sirix_update",
        Map.of("database", DATABASE, "resource", RESOURCE, "nodeKey", key, "value", value)));
  }

  private String stored() {
    try (final var database = Databases.openJsonDatabase(directory.resolve(DATABASE));
        final JsonResourceSession session = database.beginResourceSession(RESOURCE)) {
      final StringWriter out = new StringWriter();
      new JsonSerializer.Builder(session, out).build().call();
      return out.toString();
    }
  }

  private int revision() {
    try (final var database = Databases.openJsonDatabase(directory.resolve(DATABASE));
        final JsonResourceSession session = database.beginResourceSession(RESOURCE)) {
      return session.getMostRecentRevisionNumber();
    }
  }

  @ParameterizedTest
  @ValueSource(
      strings = {"0.10", "12345678901234567", "12345678901234567890123", "1E+400", "0.0", "7", "12345678901234567.25"})
  @Verifies("TXN-921")
  void aNumberIsUpdatedExactly(final String number) {
    final CallToolResult result = update(2, number);
    assertThat(result.isError()).as(result.toString()).isFalse();
    assertThat(stored()).isEqualTo("[" + number + ",true,\"a\",{\"b\":2}]");
    // The change is told as exactly as it is stored.
    final CallToolResult diff = handlers.diff(null, new CallToolRequest("sirix_diff",
        Map.of("database", DATABASE, "resource", RESOURCE, "oldRevision", 1, "newRevision", 2)));
    assertThat(((TextContent) diff.content().getFirst()).text()).contains("\"value\":" + number);
  }

  @Test
  @Verifies("TXN-921")
  void aBooleanIsUpdatedToTheValueGiven() {
    for (final String value : new String[] {"false", "true", "false"}) {
      final CallToolResult result = update(3, value);
      assertThat(result.isError()).as(result.toString()).isFalse();
      assertThat(stored()).isEqualTo("[1," + value + ",\"a\",{\"b\":2}]");
    }
  }

  @ParameterizedTest
  @CsvSource({"2,NaN", "2,Infinity", "2,1f", "2,0x10", "2,1 2", "2,''", "2,true", "3,yes", "3,TRUEE", "3,1", "3,''"})
  @Verifies("TXN-921")
  void aTextThatIsNotAValueOfTheKindIsRefused(final long key, final String value) {
    assertThat(update(key, value).isError()).isTrue();
    assertThat(stored()).isEqualTo("[1,true,\"a\",{\"b\":2}]");
    assertThat(revision()).isEqualTo(1);
  }

  @Test
  @Verifies("TXN-921")
  void halfASurrogatePairIsRefusedByEveryTool() {
    assertThat(update(4, "ab\uD800").isError()).isTrue();
    for (final String data : new String[] {"[\"ab\\uD800\"]", "{\"ab\\uD800\":1}", "[\"ab\uD800\"]", "\"ab\\uD800\""}) {
      assertThat(create(data, true).isError()).as(data).isTrue();
      assertThat(handlers
                         .insert(null,
                             new CallToolRequest("sirix_insert",
                                 Map.of("database", DATABASE, "resource", RESOURCE, "data", data)))
                         .isError()).as(data).isTrue();
    }
    assertThat(stored()).isEqualTo("[1,true,\"a\",{\"b\":2}]");
    assertThat(revision()).isEqualTo(1);
  }

  @ParameterizedTest
  @ValueSource(strings = {"[0.10,1E+400,\"\\u0000\",{\"\":\"é日😀\"}]", "0.10", "\"é\\u0000\"", "12345678901234567890"})
  @Verifies("TXN-921")
  void aDocumentIsStoredExactly(final String data) {
    final CallToolResult result = create(data, true);
    assertThat(result.isError()).as(result.toString()).isFalse();
    assertThat(stored()).isEqualTo(data);
  }
}
