package io.sirix.mcp;

import io.modelcontextprotocol.spec.McpSchema.CallToolRequest;
import io.modelcontextprotocol.spec.McpSchema.CallToolResult;
import io.modelcontextprotocol.spec.McpSchema.TextContent;
import io.sirix.access.Databases;
import io.sirix.service.xml.content.XmlContent;
import io.sirix.service.xml.content.XmlContent.Refused;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/** JAPI-318 for {@code sirix_create_resource}: an XML document is stored with its whole content. */
final class XmlContentToolTest {

  private static final String DATABASE = "laws";
  private static final String RESOURCE = "law";

  @TempDir
  Path directory;

  private ToolHandlers handlers;

  @BeforeEach
  void setUp() throws IOException {
    final var config = McpServerConfig.defaults(directory).withReadOnly(false);
    final var access = new AccessControl(config);
    handlers = new ToolHandlers(config, access, new OutputSanitizer(config), new SnapshotRegistry(access),
        AuditLog.create(config));
  }

  @Test
  @Verifies("JAPI-318")
  void aDocumentIsStoredWithItsContentAlsoInPlaceOfAnother() {
    for (final String document : XmlContent.documents().toList()) {
      final CallToolResult result = create(Map.of("data", document));
      assertThat(result.isError()).as(text(result)).isFalse();
      assertThat(stored()).as(document).isEqualTo(XmlContent.of(document));
    }
  }

  /** Nothing is created for a document that is refused, and nothing outside it is read. */
  @Test
  @Verifies("JAPI-320")
  void aDocumentTypeThatIsNotSupportedIsRefusedByName() throws IOException {
    final Path secret = Files.writeString(directory.resolveSibling("secret-of-the-server"), "treasure");
    try {
      for (final Refused refused : XmlContent.refusedDocuments(secret.toUri().toString())) {
        final CallToolResult result = create(Map.of("data", refused.document()));
        assertThat(result.isError()).as(text(result)).isTrue();
        assertThat(text(result)).contains(refused.named()).doesNotContain("treasure");
        assertThat(Files.exists(directory.resolve(DATABASE))).isFalse();
      }
      for (final Refused refused : XmlContent.refusedDocuments(secret.toUri().toString())) {
        final String loadable = refused.withoutDefinitions();
        final CallToolResult result = create(Map.of("data", refused.document(), XmlContent.OPTION, true));
        assertThat(result.isError()).as(refused.document()).isEqualTo(loadable == null);
        if (loadable == null) {
          assertThat(text(result)).contains(refused.stillNamed()).doesNotContain("treasure");
        } else {
          assertThat(stored()).isEqualTo(XmlContent.of(loadable));
        }
      }
    } finally {
      Files.delete(secret);
    }
    assertThat(create(Map.of("data", XmlContent.DECLARED)).isError()).isFalse();
    assertThat(stored()).isEqualTo(XmlContent.DECLARED_ITEMS);
  }

  @Test
  @Verifies("JAPI-318")
  void theOptionLeavesOutTextOfWhiteSpaceOnly() {
    final String document = "<!-- a -->\n<p>\n  <b> x </b> </p>\n<?c d?>";
    assertThat(create(Map.of("data", document, "dropWhitespaceOnlyText", true)).isError()).isFalse();
    assertThat(stored()).isEqualTo(XmlContent.of("<!-- a --><p><b> x </b></p><?c d?>"));
    assertThat(create(Map.of("data", XmlContent.DECLARED, "dropWhitespaceOnlyText", true)).isError()).isFalse();
    assertThat(stored()).isEqualTo(XmlContent.DECLARED_ITEMS_WITHOUT_WHITE_SPACE);
    assertThat(create(Map.of("data", document, "dropWhitespaceOnlyText", false)).isError()).isFalse();
    assertThat(stored()).isEqualTo(XmlContent.of(document));
  }

  @Test
  @Verifies("JAPI-318")
  void theOptionIsRefusedWhereItMeansNothing() {
    for (final Map<String, Object> arguments : List.<Map<String, Object>>of(
        Map.of("format", "json", "data", "[1]", "dropWhitespaceOnlyText", true),
        Map.of("data", "<p/>", "dropWhitespaceOnlyText", "true"),
        Map.of("format", "json", "data", "[1]", XmlContent.OPTION, true),
        Map.of("data", "<p/>", XmlContent.OPTION, "true"))) {
      final CallToolResult refused = create(arguments);
      assertThat(refused.isError()).isTrue();
      assertThat(text(refused)).contains(arguments.containsKey(XmlContent.OPTION)
          ? XmlContent.OPTION
          : "dropWhitespaceOnlyText");
    }
    assertThat(Files.exists(directory.resolve(DATABASE))).isFalse();
  }

  private CallToolResult create(final Map<String, Object> arguments) {
    final Map<String, Object> all =
        new HashMap<>(Map.of("database", DATABASE, "resource", RESOURCE, "format", "xml", "overwrite", true));
    all.putAll(arguments);
    return handlers.createResource(null, new CallToolRequest("sirix_create_resource", all));
  }

  private static String text(final CallToolResult result) {
    return ((TextContent) result.content().getFirst()).text();
  }

  private List<String> stored() {
    try (final var database = Databases.openXmlDatabase(directory.resolve(DATABASE));
        final var session = database.beginResourceSession(RESOURCE)) {
      return XmlContent.of(session);
    }
  }
}
