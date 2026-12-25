package io.sirix.mcp;

import io.modelcontextprotocol.spec.McpSchema.CallToolRequest;
import io.modelcontextprotocol.spec.McpSchema.CallToolResult;
import io.modelcontextprotocol.spec.McpSchema.TextContent;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.damage.StoredPageDamage;
import io.sirix.damage.StoredPageDamage.Frame;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.SplittableRandom;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * FMT-701 through the tools: the answer names the damaged page and the server goes on answering.
 */
@Verifies("FMT-701")
final class UnreadablePageToolTest {

  @TempDir
  Path directory;

  @AfterEach
  void dropCaches() {
    Databases.clearGlobalCaches();
  }

  @Test
  void queryOverADamagedPageNamesPageAndResource() throws IOException {
    final Path database = directory.resolve("damaged-database");
    final SplittableRandom random = new SplittableRandom(1);
    final StringBuilder text = new StringBuilder();
    while (text.length() < 4000) {
      text.append((char) ('a' + random.nextInt(26)));
    }
    Databases.createJsonDatabase(new DatabaseConfiguration(database));
    try (final var db = Databases.openJsonDatabase(database)) {
      db.createResource(ResourceConfiguration.newBuilder("damaged-resource").build());
      try (final var session = db.beginResourceSession("damaged-resource");
          final JsonNodeTrx wtx = session.beginNodeTrx()) {
        wtx.insertSubtreeAsFirstChild(JsonShredder.createStringReader("{\"n\":7,\"text\":\"" + text + "\"}"));
      }
    }
    Databases.clearGlobalCaches();
    final Path data = StoredPageDamage.dataFile(database, "damaged-resource");
    final Frame page = StoredPageDamage.frames(data, StoredPageDamage.OVERFLOW_PAGE).getFirst();
    StoredPageDamage.flipBit(data, page, StoredPageDamage.LENGTH_BIT_BEYOND_FILE);

    final Path auditLog = directory.resolve("audit.jsonl");
    final McpServerConfig config = new McpServerConfig("test", "1.0.0", "stdio", directory.toString(), true, List.of(),
        List.of(), Map.of(), 100, 4096, false, false, true, auditLog.toString());
    final var access = new AccessControl(config);
    final var handlers = new ToolHandlers(config, access, new OutputSanitizer(config), new SnapshotRegistry(access),
        AuditLog.create(config));
    final CallToolResult refused = query(handlers, "jn:doc('damaged-database','damaged-resource').text");

    assertThat(refused.isError()).isTrue();
    assertThat(refused.structuredContent()).isInstanceOf(Map.class);
    final Map<?, ?> content = (Map<?, ?>) refused.structuredContent();
    assertThat(content.get("code")).isEqualTo("unreadable_page");
    assertThat(content.get("page")).isEqualTo(page.offset());
    assertThat((String) content.get("message"))
                                               .contains(Long.toString(page.offset()), "'damaged-resource'",
                                                   "'damaged-database'")
                                               .doesNotContain(directory.toString());

    final CallToolResult answered = query(handlers, "jn:doc('damaged-database','damaged-resource').n");
    assertThat(answered.isError()).isFalse();
    assertThat(((TextContent) answered.content().getFirst()).text()).contains("7");

    final CallToolResult malformed = handlers.query(null, new CallToolRequest("test", Map.of("query", "1")));
    assertThat(malformed.isError()).isTrue();

    // Every call is recorded with its outcome, a refused one as an error with the reason.
    final List<String> records = Files.readAllLines(auditLog);
    assertThat(records).hasSize(3);
    assertThat(records.get(0)).contains("\"status\":\"error\"", "Page at offset " + page.offset());
    assertThat(records.get(1)).contains("\"status\":\"success\"");
    assertThat(records.get(2)).contains("\"status\":\"error\"", "database");
  }

  private static CallToolResult query(final ToolHandlers handlers, final String query) {
    return handlers.query(null, new CallToolRequest("test", Map.of("query", query, "database", "damaged-database")));
  }
}
