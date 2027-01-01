package io.sirix.mcp;

import org.jspecify.annotations.Nullable;
import io.modelcontextprotocol.spec.McpSchema.CallToolRequest;
import io.modelcontextprotocol.spec.McpSchema.CallToolResult;
import io.modelcontextprotocol.spec.McpSchema.TextContent;
import io.modelcontextprotocol.server.McpSyncServerExchange;

import io.sirix.access.DatabaseType;
import io.sirix.index.aggregate.DerivedIndexMaintainer;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceAccessScope;
import io.sirix.exception.CommitOutcomeUnknownException;
import io.sirix.exception.SirixCorruptionException;
import io.sirix.exception.SirixException;
import io.sirix.exception.SirixRevisionPrunedException;
import io.sirix.access.trx.node.CommittedWriter;
import io.sirix.api.CommitOutcome;
import io.sirix.api.Database;
import io.sirix.api.RevisionInfo;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.query.SirixCompileChain;
import io.sirix.query.SirixQueryContext;
import io.sirix.query.json.BasicJsonDBStore;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.service.json.JsonNumber;
import io.sirix.service.xml.shredder.XmlLoadOptions;
import io.sirix.service.xml.shredder.XmlShredder;
import io.sirix.api.xml.XmlNodeTrx;
import javax.xml.stream.XMLStreamException;
import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.JsonNode;

import io.brackit.query.Query;

import tools.jackson.databind.json.JsonMapper;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;

/**
 * MCP tool handler implementations for SirixDB operations.
 *
 * <p>
 * Every handler follows the same pattern:
 * <ol>
 * <li>Extract parameters from the request</li>
 * <li>Check access control (throws {@link AccessControl.AccessDeniedException} if denied)</li>
 * <li>Execute the SirixDB operation</li>
 * <li>Sanitize output</li>
 * <li>Log to audit trail</li>
 * <li>Return result</li>
 * </ol>
 */
public final class ToolHandlers {

  private static final Logger LOG = LoggerFactory.getLogger(ToolHandlers.class);
  private static final JsonMapper MAPPER = JsonMapper.builder().build();

  private static final int DEFAULT_HISTORY_COUNT = 20;
  private static final Pattern VALID_NAME = Pattern.compile("^[a-zA-Z0-9][a-zA-Z0-9._-]{0,127}$");

  private final McpServerConfig config;
  private final AccessControl accessControl;
  private final OutputSanitizer sanitizer;
  private final SnapshotRegistry snapshots;
  private final AuditLog auditLog;
  private final Path databasePath;

  public ToolHandlers(McpServerConfig config, AccessControl accessControl, OutputSanitizer sanitizer,
      SnapshotRegistry snapshots, AuditLog auditLog) {
    this.config = config;
    this.accessControl = accessControl;
    this.sanitizer = sanitizer;
    this.snapshots = snapshots;
    this.auditLog = auditLog;
    this.databasePath = Path.of(config.databasePath()).toAbsolutePath().normalize();
  }

  // --- Read tools ---

  public CallToolResult listDatabases(@Nullable McpSyncServerExchange exchange, CallToolRequest request) {
    return withAudit("sirix_list_databases", request.arguments(), () -> {
      final var dbNames = new ArrayList<String>();

      if (Files.isDirectory(databasePath)) {
        try (final DirectoryStream<Path> stream = Files.newDirectoryStream(databasePath)) {
          for (final Path entry : stream) {
            try {
              final String name = entry.getFileName().toString();
              final Path target = accessControl.databasePath(name);
              if (Databases.existsDatabase(target) && Databases.getDatabaseType(target) == DatabaseType.JSON)
                dbNames.add(name);
            } catch (final AccessControl.AliasedNameException | AccessControl.AccessDeniedException
                | IllegalArgumentException ignored) {
              // Aliases and inaccessible entries are intentionally omitted from the listing.
            }
          }
        }
      }

      return textResult(MAPPER.writeValueAsString(dbNames));
    });
  }

  public CallToolResult listResources(@Nullable McpSyncServerExchange exchange, CallToolRequest request) {
    final var args = request.arguments();

    return withAudit("sirix_list_resources", args, () -> {
      final var database = requireString(args, "database");

      accessControl.checkDatabaseAccess(database);

      final var resourceNames = new ArrayList<String>();
      final Path dbPath = safeDatabasePath(database);

      try (final Database<JsonResourceSession> db = Databases.openJsonDatabase(dbPath);
          final DirectoryStream<Path> resources = Files.newDirectoryStream(
              db.getDatabaseConfig().getDatabaseFile().resolve(DatabaseConfiguration.DatabasePaths.DATA.getFile()))) {
        for (final Path resourcePath : resources) {
          final String name = resourcePath.getFileName().toString();
          if (DerivedIndexMaintainer.isDerivedResourceName(name))
            continue;
          try {
            accessControl.resourcePath(database, name, dbPath);
            resourceNames.add(name);
          } catch (final AccessControl.AliasedNameException | AccessControl.AccessDeniedException
              | IllegalArgumentException ignored) {
            // Aliases and inaccessible entries are intentionally omitted from the listing.
          }
        }
      }

      return textResult(MAPPER.writeValueAsString(resourceNames));
    });
  }

  public CallToolResult resourceInfo(@Nullable McpSyncServerExchange exchange, CallToolRequest request) {
    final var args = request.arguments();

    return withAudit("sirix_resource_info", args, () -> {
      final var database = requireString(args, "database");
      final var resource = requireString(args, "resource");

      accessControl.checkAccess(database, resource);
      validateResourceName(resource);

      final Path dbPath = safeDatabasePath(database);

      try (final Database<JsonResourceSession> db = Databases.openJsonDatabase(dbPath);
          final JsonResourceSession session = db.beginResourceSession(resource)) {

        final int latestRevision = session.getMostRecentRevisionNumber();
        final var info = new LinkedHashMap<String, Object>();
        info.put("database", database);
        info.put("resource", resource);
        info.put("latestRevision", latestRevision);

        if (latestRevision > 1) {
          final List<RevisionInfo> history = session.getHistory(latestRevision, 1);
          if (!history.isEmpty()) {
            info.put("lastModified", history.getFirst().getRevisionTimestamp().toString());
            info.put("created", history.getLast().getRevisionTimestamp().toString());
          }
        } else {
          final List<RevisionInfo> history = session.getHistory(1);
          if (!history.isEmpty()) {
            info.put("created", history.getFirst().getRevisionTimestamp().toString());
            info.put("lastModified", history.getFirst().getRevisionTimestamp().toString());
          }
        }

        return textResult(MAPPER.writeValueAsString(info));
      }
    });
  }

  public CallToolResult query(@Nullable McpSyncServerExchange exchange, CallToolRequest request) {
    final var args = request.arguments();

    return withAudit("sirix_query", args, () -> {
      final var queryStr = requireString(args, "query");
      final var database = requireString(args, "database");
      final var resource = optionalString(args, "resource");

      if (resource != null) {
        accessControl.checkAccess(database, resource);
      } else {
        accessControl.checkDatabaseAccess(database);
      }

      safeDatabasePath(database);
      if (resource != null)
        validateResourceName(resource);
      final Integer revision = queryRevision(args, database, resource);
      final int offset = nonNegativeOffset(args);
      final var policy = new QueryAccessPolicy(databasePath, accessControl);
      return ResourceAccessScope.where(policy).call(() -> {
        final var store = BasicJsonDBStore.newBuilder().location(databasePath).build();
        try (store; final SirixCompileChain chain = SirixCompileChain.createWithJsonStore(store)) {
          if (ReadOnlyQuery.updating(queryStr)) {
            return structuredResult(
                Map.of("code", "updating_query", "message",
                    "sirix_query is read-only. Use an explicit write tool in read-write mode.", "tools",
                    List.of("sirix_create_resource", "sirix_insert", "sirix_update", "sirix_delete", "sirix_revert")),
                true);
          }
          final var query = new Query(chain, queryStr);
          try (final SirixQueryContext ctx = SirixQueryContext.createWithJsonStore(store)) {
            if (resource != null) {
              ctx.setContextItem(store.lookup(database)
                                      .getDocument(resource, revision == null
                                          ? -1
                                          : revision));
            }
            final var sequence = query.execute(ctx);
            final var result = BoundedQueryResult.serialize(sequence, offset, config, sanitizer);
            if (revision != null)
              result.put("revision", revision);
            return structuredResult(result, false);
          }
        }
      });
    });
  }

  public CallToolResult history(@Nullable McpSyncServerExchange exchange, CallToolRequest request) {
    final var args = request.arguments();

    return withAudit("sirix_history", args, () -> {
      final var database = requireString(args, "database");
      final var resource = requireString(args, "resource");

      accessControl.checkAccess(database, resource);
      validateResourceName(resource);

      final Integer count = optionalInt(args, "count");
      final int limit = count != null
          ? count
          : DEFAULT_HISTORY_COUNT;
      final Path dbPath = safeDatabasePath(database);

      try (final Database<JsonResourceSession> db = Databases.openJsonDatabase(dbPath);
          final JsonResourceSession session = db.beginResourceSession(resource)) {

        final List<RevisionInfo> revisions = session.getHistory(limit);
        final var entries = new ArrayList<Map<String, Object>>(revisions.size());

        for (final RevisionInfo rev : revisions) {
          final var entry = new LinkedHashMap<String, Object>();
          entry.put("revision", rev.getRevision());
          entry.put("timestamp", rev.getRevisionTimestamp().toString());
          rev.getCommitMessage().ifPresent(msg -> entry.put("message", msg));
          entry.put("user", rev.getUser().getName());
          entries.add(entry);
        }

        if (session.resolveCommitOutcome(session.getMostRecentRevisionNumber() + 1,
            Instant.EPOCH) == CommitOutcome.UNKNOWN) {
          // spec: TXN-705 clause 7 -- an overlapping call keeps the failed instance open: the revision after
          // the head may be on the device, and its absence from this list is no answer.
          entries.addFirst(Map.of("revision", session.getMostRecentRevisionNumber() + 1, "commitOutcome", "unknown"));
        }
        return textResult(MAPPER.writeValueAsString(entries));
      }
    });
  }

  public CallToolResult diff(@Nullable McpSyncServerExchange exchange, CallToolRequest request) {
    final var args = request.arguments();

    return withAudit("sirix_diff", args, () -> {
      final var database = requireString(args, "database");
      final var resource = requireString(args, "resource");

      accessControl.checkAccess(database, resource);
      validateResourceName(resource);

      final Path dbPath = safeDatabasePath(database);
      checkResourceTarget(database, resource, dbPath);

      try (final Database<JsonResourceSession> db = Databases.openJsonDatabase(dbPath);
          final JsonResourceSession session = db.beginResourceSession(resource)) {

        final int latest = session.getMostRecentRevisionNumber();
        if (latest < 2 && !args.containsKey("from_revision") && !args.containsKey("to_revision")
            && !args.containsKey("from_snapshot") && !args.containsKey("to_snapshot")) {
          return textResult("No diff available: only " + latest + (latest == 1
              ? " revision exists"
              : " revisions exist"));
        }

        final int fromRev = resolveRevision(args, "from_revision", "from_snapshot", database, resource, latest - 1);
        final int toRev = resolveRevision(args, "to_revision", "to_snapshot", database, resource, latest);

        if (fromRev >= toRev) {
          throw new IllegalArgumentException("from_revision must be less than to_revision");
        }
        validateRevision(session, fromRev);
        validateRevision(session, toRev);
        final var result = BoundedDiff.generate(database, session, fromRev, toRev, nonNegativeOffset(args), config);
        final String warning = sanitizer.detectInjection(MAPPER.writeValueAsString(result));
        if (warning != null)
          result.put("warning", warning);
        return new CallToolResult(List.of(new TextContent(sanitizer.sanitize(MAPPER.writeValueAsString(result)))),
            false, result, null);
      }
    });
  }

  public CallToolResult listSnapshots(@Nullable McpSyncServerExchange exchange, CallToolRequest request) {
    final var args = request.arguments();

    return withAudit("sirix_list_snapshots", args, () -> {
      final var database = requireString(args, "database");
      final var resource = requireString(args, "resource");

      accessControl.checkAccess(database, resource);
      final var snapshotMap = snapshots.list(database, resource);
      return textResult(MAPPER.writeValueAsString(snapshotMap));
    });
  }

  public CallToolResult createSnapshot(@Nullable McpSyncServerExchange exchange, CallToolRequest request) {
    final var args = request.arguments();

    return withAudit("sirix_create_snapshot", args, () -> {
      final var database = requireString(args, "database");
      final var resource = requireString(args, "resource");
      final var name = requireString(args, "name");
      final var revision = optionalInt(args, "revision");

      accessControl.checkAccess(database, resource);
      validateResourceName(resource);

      final int rev;
      final Path dbPath = safeDatabasePath(database);
      checkResourceTarget(database, resource, dbPath);
      try (final Database<JsonResourceSession> db = Databases.openJsonDatabase(dbPath);
          final JsonResourceSession session = db.beginResourceSession(resource)) {
        rev = revision != null
            ? revision
            : session.getMostRecentRevisionNumber();
        validateRevision(session, rev);
      }

      snapshots.create(database, resource, name, rev);
      return textResult("Snapshot '" + name + "' created at revision " + rev);
    });
  }

  // --- Write tools ---

  public CallToolResult createResource(@Nullable McpSyncServerExchange exchange, CallToolRequest request) {
    final var args = request.arguments();
    return withAudit("sirix_create_resource", args, () -> {
      final String database = requireString(args, "database");
      final String resource = requireString(args, "resource");
      accessControl.checkWriteAccess();
      accessControl.checkAccess(database, resource);
      validateResourceName(resource);
      final Path path = safeDatabasePath(database);
      checkResourceTarget(database, resource, path);
      final String data = requireString(args, "data");
      final String format = optionalString(args, "format");
      final DatabaseType type = format == null || format.equals("json")
          ? DatabaseType.JSON
          : format.equals("xml")
              ? DatabaseType.XML
              : null;
      if (type == null)
        throw new IllegalArgumentException("format must be json or xml");
      final boolean overwrite = optionalBoolean(args, "overwrite", false);
      final XmlLoadOptions options = new XmlLoadOptions(xmlOption(args, XmlLoadOptions.DROP_WHITESPACE_ONLY_TEXT, type),
          xmlOption(args, XmlLoadOptions.IGNORE_EXTERNAL_DEFINITIONS, type));
      final String message = optionalString(args, "message");
      final JsonNode document;
      final Number number;
      if (type == DatabaseType.JSON) {
        document = MAPPER.reader().with(DeserializationFeature.FAIL_ON_TRAILING_TOKENS).readTree(data);
        if (document == null || document.isMissingNode())
          throw new IllegalArgumentException("data must contain a JSON value");
        number = document.isNumber()
            ? JsonNumber.stringToNumber(data.strip())
            : null;
      } else {
        document = null;
        number = null;
        try {
          final var reader = XmlShredder.createStringReader(data, options);
          try {
            while (reader.hasNext())
              reader.nextEvent();
          } finally {
            reader.close();
          }
        } catch (final SirixException | XMLStreamException exception) {
          throw new IllegalArgumentException("data must contain a well-formed XML document: " + exception.getMessage(),
              exception);
        }
      }
      if (Databases.existsDatabase(path)) {
        if (Databases.getDatabaseType(path) != type)
          throw new IllegalArgumentException("format must match the existing database type");
      } else {
        if (Files.exists(path))
          throw new IllegalArgumentException("Existing path is not a database");
        if (type == DatabaseType.JSON)
          Databases.createJsonDatabase(new DatabaseConfiguration(path));
        else
          Databases.createXmlDatabase(new DatabaseConfiguration(path));
      }
      if (document != null) {
        try (final var db = Databases.openJsonDatabase(path)) {
          if (!db.createResource(ResourceConfiguration.newBuilder(resource).build()) && !overwrite)
            return resourceExists(database, resource);
          try (final var session = db.beginResourceSession(resource); final var writer = session.beginNodeTrx()) {
            writer.moveToDocumentRoot();
            while (writer.moveToFirstChild()) {
              writer.remove();
              writer.moveToDocumentRoot();
            }
            if (document.isObject() || document.isArray()) {
              writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(data), JsonNodeTrx.Commit.NO);
            } else if (document.isString()) {
              writer.insertStringValueAsFirstChild(document.asText());
            } else if (document.isBoolean()) {
              writer.insertBooleanValueAsFirstChild(document.asBoolean());
            } else if (number != null) {
              writer.insertNumberValueAsFirstChild(number);
            } else {
              writer.insertNullValueAsFirstChild();
            }
            writer.commit(message);
            return structuredResult(
                Map.of("database", database, "resource", resource, "revision", CommittedWriter.close(writer)), false);
          }
        }
      }
      try (final var db = Databases.openXmlDatabase(path)) {
        if (!db.createResource(ResourceConfiguration.newBuilder(resource).build()) && !overwrite)
          return resourceExists(database, resource);
        try (final var session = db.beginResourceSession(resource); final var writer = session.beginNodeTrx()) {
          writer.moveToDocumentRoot();
          while (writer.moveToFirstChild()) {
            writer.remove();
            writer.moveToDocumentRoot();
          }
          final var reader = XmlShredder.createStringReader(data, options);
          try {
            writer.insertSubtreeAsFirstChild(reader, XmlNodeTrx.Commit.No);
          } finally {
            reader.close();
          }
          writer.commit(message);
          return structuredResult(
              Map.of("database", database, "resource", resource, "revision", CommittedWriter.close(writer)), false);
        }
      }
    });
  }

  private static CallToolResult resourceExists(final String database, final String resource) {
    return structuredResult(Map.of("code", "resource_exists", "database", database, "resource", resource, "message",
        "Resource already exists; set overwrite to true to replace its content"), true);
  }

  public CallToolResult insert(@Nullable McpSyncServerExchange exchange, CallToolRequest request) {
    final var args = request.arguments();

    return withAudit("sirix_insert", args, () -> {
      final var database = requireString(args, "database");
      final var resource = requireString(args, "resource");
      final var data = requireString(args, "data");
      final var message = optionalString(args, "message");

      accessControl.checkWriteAccess();
      accessControl.checkAccess(database, resource);
      validateResourceName(resource);

      final Path dbPath = safeDatabasePath(database);
      checkResourceTarget(database, resource, dbPath);

      try (final Database<JsonResourceSession> db = Databases.openJsonDatabase(dbPath);
          final JsonResourceSession session = db.beginResourceSession(resource);
          final JsonNodeTrx wtx = session.beginNodeTrx()) {

        wtx.moveToDocumentRoot();
        if (wtx.moveToFirstChild()) {
          wtx.insertSubtreeAsRightSibling(JsonShredder.createStringReader(data), JsonNodeTrx.Commit.NO);
        } else {
          wtx.insertSubtreeAsFirstChild(JsonShredder.createStringReader(data), JsonNodeTrx.Commit.NO);
        }

        wtx.commit(message);

        return textResult("Insert completed (revision " + CommittedWriter.close(wtx) + ")");
      }
    });
  }

  public CallToolResult update(@Nullable McpSyncServerExchange exchange, CallToolRequest request) {
    final var args = request.arguments();

    return withAudit("sirix_update", args, () -> {
      final var database = requireString(args, "database");
      final var resource = requireString(args, "resource");
      final var nodeKey = requireLong(args, "nodeKey");
      final var value = requireString(args, "value");
      final var message = optionalString(args, "message");

      accessControl.checkWriteAccess();
      accessControl.checkAccess(database, resource);
      validateResourceName(resource);

      final Path dbPath = safeDatabasePath(database);
      checkResourceTarget(database, resource, dbPath);

      try (final Database<JsonResourceSession> db = Databases.openJsonDatabase(dbPath);
          final JsonResourceSession session = db.beginResourceSession(resource);
          final JsonNodeTrx wtx = session.beginNodeTrx()) {

        if (!wtx.moveTo(nodeKey)) {
          throw new IllegalArgumentException("Node not found: " + nodeKey);
        }

        if (wtx.isStringValue()) {
          wtx.setStringValue(value);
        } else if (wtx.isNumberValue()) {
          wtx.setNumberValue(numberOf(value));
        } else if (wtx.isBooleanValue()) {
          wtx.setBooleanValue(booleanOf(value));
        } else if (wtx.isObjectKey()) {
          wtx.setObjectKeyName(value);
        } else {
          throw new IllegalArgumentException("Node " + nodeKey + " is not a value or object key node");
        }

        wtx.commit(message);

        return textResult("Update completed (revision " + CommittedWriter.close(wtx) + ")");
      }
    });
  }

  /** The number a JSON text stands for, exactly (TXN-921). */
  private static Number numberOf(final String value) {
    final JsonNode number = MAPPER.reader().with(DeserializationFeature.FAIL_ON_TRAILING_TOKENS).readTree(value);
    if (number == null || !number.isNumber()) {
      throw new IllegalArgumentException("value must be a JSON number");
    }
    return JsonNumber.stringToNumber(value.strip());
  }

  private static boolean booleanOf(final String value) {
    return switch (value.strip()) {
      case "true" -> true;
      case "false" -> false;
      default -> throw new IllegalArgumentException("value must be true or false");
    };
  }

  public CallToolResult delete(@Nullable McpSyncServerExchange exchange, CallToolRequest request) {
    final var args = request.arguments();

    return withAudit("sirix_delete", args, () -> {
      final var database = requireString(args, "database");
      final var resource = requireString(args, "resource");
      final var nodeKey = requireLong(args, "nodeKey");
      final var message = optionalString(args, "message");

      accessControl.checkWriteAccess();
      accessControl.checkAccess(database, resource);
      validateResourceName(resource);

      final Path dbPath = safeDatabasePath(database);
      checkResourceTarget(database, resource, dbPath);

      try (final Database<JsonResourceSession> db = Databases.openJsonDatabase(dbPath);
          final JsonResourceSession session = db.beginResourceSession(resource);
          final JsonNodeTrx wtx = session.beginNodeTrx()) {

        if (!wtx.moveTo(nodeKey)) {
          throw new IllegalArgumentException("Node not found: " + nodeKey);
        }

        wtx.remove();
        wtx.commit(message);

        return textResult("Delete completed (revision " + CommittedWriter.close(wtx) + ")");
      }
    });
  }

  public CallToolResult revert(@Nullable McpSyncServerExchange exchange, CallToolRequest request) {
    final var args = request.arguments();

    return withAudit("sirix_revert", args, () -> {
      final var database = requireString(args, "database");
      final var resource = requireString(args, "resource");
      final var message = optionalString(args, "message");

      accessControl.checkWriteAccess();
      accessControl.checkAccess(database, resource);
      validateResourceName(resource);

      final Path dbPath = safeDatabasePath(database);
      checkResourceTarget(database, resource, dbPath);

      try (final Database<JsonResourceSession> db = Databases.openJsonDatabase(dbPath);
          final JsonResourceSession session = db.beginResourceSession(resource);
          final JsonNodeTrx wtx = session.beginNodeTrx()) {

        final int latest = session.getMostRecentRevisionNumber();
        final int targetRevision = resolveRevision(args, "revision", "snapshot", database, resource, -1);

        final Integer expectedHead = optionalInt(args, "expected_head");
        if (expectedHead != null && expectedHead != latest) {
          return structuredResult(Map.of("code", "stale_head", "expectedHead", expectedHead, "previousHead", latest,
              "message", "Resource head changed; inspect it before retrying"), true);
        }
        validateRevision(session, targetRevision);
        wtx.revertTo(targetRevision);

        if (message != null) {
          wtx.commit(message);
        } else {
          wtx.commit("Reverted to revision " + targetRevision);
        }

        return structuredResult(Map.of("revision", CommittedWriter.close(wtx), "previousHead", latest, "targetRevision",
            targetRevision, "message", "Reverted to revision " + targetRevision), false);
      }
    });
  }

  public CallToolResult deleteSnapshot(@Nullable McpSyncServerExchange exchange, CallToolRequest request) {
    final var args = request.arguments();

    return withAudit("sirix_delete_snapshot", args, () -> {
      final var database = requireString(args, "database");
      final var resource = requireString(args, "resource");
      final var name = requireString(args, "name");

      accessControl.checkWriteAccess();
      accessControl.checkAccess(database, resource);
      boolean existed = snapshots.delete(database, resource, name);
      return textResult(existed
          ? "Snapshot '" + name + "' deleted"
          : "Snapshot '" + name + "' not found");
    });
  }

  private Path safeDatabasePath(String database) {
    return accessControl.databasePath(database);
  }

  private void checkResourceTarget(final String database, final String resource, final Path path) {
    accessControl.resourcePath(database, resource, path);
  }

  private static void validateResourceName(String name) {
    if (!VALID_NAME.matcher(name).matches()) {
      throw new IllegalArgumentException(
          "Invalid resource name: must be 1-128 alphanumeric characters, hyphens, underscores, or dots");
    }
  }

  // --- Helpers ---

  /**
   * Resolves a revision number from either a direct revision parameter or a snapshot name.
   *
   * @param args the request arguments
   * @param revisionKey the key for the revision number parameter
   * @param snapshotKey the key for the snapshot name parameter
   * @param database the database name (for snapshot lookup)
   * @param resource the resource name (for snapshot lookup)
   * @param defaultRevision fallback if neither is specified (-1 means required)
   * @return the resolved revision number
   */
  private int resolveRevision(Map<String, ?> args, String revisionKey, String snapshotKey, String database,
      String resource, int defaultRevision) {
    final var revisionArg = optionalInt(args, revisionKey);
    final var snapshotName = optionalString(args, snapshotKey);
    if (revisionArg != null && snapshotName != null) {
      throw new IllegalArgumentException("Specify exactly one of '" + revisionKey + "' and '" + snapshotKey + "'");
    }
    if (revisionArg != null)
      return revisionArg;

    if (snapshotName != null) {
      final var rev = snapshots.resolve(database, resource, snapshotName);
      if (rev == null) {
        throw new IllegalArgumentException("Snapshot not found: " + snapshotName);
      }
      return rev;
    }

    if (defaultRevision < 0) {
      throw new IllegalArgumentException("Either '" + revisionKey + "' or '" + snapshotKey + "' must be specified");
    }
    return defaultRevision;
  }

  private @Nullable Integer queryRevision(final Map<String, ?> args, final String database,
      final @Nullable String resource) {
    final int selectors = (args.containsKey("revision")
        ? 1
        : 0)
        + (args.containsKey("snapshot")
            ? 1
            : 0)
        + (args.containsKey("timestamp")
            ? 1
            : 0);
    if (selectors > 1)
      throw new IllegalArgumentException("Specify exactly one of revision, timestamp, snapshot");
    if (selectors == 0)
      return null;
    if (resource == null)
      throw new IllegalArgumentException("A resource is required for a historical selector");
    try (final var db = Databases.openJsonDatabase(safeDatabasePath(database));
        final var session = db.beginResourceSession(resource)) {
      final int revision;
      if (args.containsKey("timestamp")) {
        final Instant timestamp = Instant.parse(requireString(args, "timestamp"));
        revision = session.getRevisionNumber(timestamp);
      } else {
        revision = resolveRevision(args, "revision", "snapshot", database, resource, -1);
      }
      validateRevision(session, revision);
      return revision;
    }
  }

  private static void validateRevision(final JsonResourceSession session, final int revision) {
    if (revision < 1 || revision > session.getMostRecentRevisionNumber()) {
      throw new IllegalArgumentException("Invalid revision: " + revision);
    }
    // The public reader API validates retention and the selected revision root.
    try (final var reader = session.beginNodeReadOnlyTrx(revision)) {
      reader.getRevisionNumber();
    }
  }

  private static int nonNegativeOffset(final Map<String, ?> args) {
    final Integer offset = optionalInt(args, "offset");
    if (offset != null && offset < 0)
      throw new IllegalArgumentException("offset must not be negative");
    return offset == null
        ? 0
        : offset;
  }

  private static CallToolResult structuredResult(final Map<String, Object> result, final boolean error) {
    return new CallToolResult(List.of(new TextContent(MAPPER.writeValueAsString(result))), error, result, null);
  }

  /** The result code of a tool call whose commit has an unknown outcome ({@code spec: TXN-705}). */
  static final String COMMIT_OUTCOME_UNKNOWN = "commit_outcome_unknown";

  /** The result code of a write tool that was refused because of an earlier commit like that. */
  static final String COMMIT_OUTCOME_REFUSED = "commit_outcome_refused";

  /**
   * What the caller of a tool is told then. Each tool call opens and closes the database, so the next
   * call sees the outcome that occurred, unless an overlapping call held the database open: then the
   * history says that it cannot tell.
   */
  static final String COMMIT_OUTCOME_UNKNOWN_MESSAGE =
      "The outcome of the commit is unknown: the revision may or may not exist. Do not repeat the call before "
          + "reading the history of the resource (sirix_history): once the history does not report an unknown "
          + "commitOutcome, the commit happened only if it lists this revision with this timestamp.";

  /** What the caller of a refused write tool is told: the revision is not one of its own. */
  static final String COMMIT_OUTCOME_REFUSED_MESSAGE =
      "The call was refused and changed nothing in this resource, because the outcome of an earlier commit of the "
          + "resource is unknown. The revision and the timestamp are those of that earlier commit. Repeat the call "
          + "once the history of the resource (sirix_history) does not report an unknown commitOutcome.";

  @FunctionalInterface
  private interface ToolAction {
    CallToolResult execute() throws Exception;
  }

  private CallToolResult withAudit(String toolName, Map<String, ?> params, ToolAction action) {
    try {
      final String database = optionalString(params, "database");
      final String resource = optionalString(params, "resource");
      if (database != null) {
        final Path target = accessControl.databasePath(database);
        if (resource != null)
          accessControl.resourcePath(database, resource, target);
      } else if (resource != null) {
        throw new IllegalArgumentException("A database is required with a resource");
      }
      final CallToolResult result;
      try {
        result = action.execute();
      } catch (final Exception e) {
        // spec: TXN-705 -- found under any wrapper (a query error, a failed task) and reported before
        // every other mapping: the commit may have happened, so this is not an "operation failed".
        final CommitOutcomeUnknownException unknown = CommitOutcomeUnknownException.findIn(e);
        if (unknown == null) {
          throw e;
        }
        final boolean refused = unknown.isRefusal();
        auditLog.log(toolName, params, refused
            ? "refused"
            : "unknown", unknown.getMessage());
        LOG.error("Tool {}: the outcome of the commit of revision {} is unknown", toolName, unknown.getRevision(), e);
        return structuredResult(Map.of("code", refused
            ? COMMIT_OUTCOME_REFUSED
            : COMMIT_OUTCOME_UNKNOWN, "database", unknown.getDatabaseName(), "resource", unknown.getResourceName(),
            "revision", unknown.getRevision(), "timestamp", unknown.getCommitTimestamp().toString(), "message", refused
                ? COMMIT_OUTCOME_REFUSED_MESSAGE
                : COMMIT_OUTCOME_UNKNOWN_MESSAGE),
            true);
      }
      auditLog.log(toolName, params, Boolean.TRUE.equals(result.isError())
          ? "error"
          : "success", null);
      return result;
    } catch (SirixRevisionPrunedException e) {
      auditLog.log(toolName, params, "error", e.getMessage());
      return structuredResult(Map.of("code", "revision_pruned", "revision", e.getRevision(), "timestamp",
          e.getTimestamp().toString(), "message", e.getMessage()), true);
    } catch (AccessControl.AliasedNameException e) {
      auditLog.log(toolName, params, "denied", e.getMessage());
      return structuredResult(Map.of("code", "aliased_name", "message", e.getMessage()), true);
    } catch (AccessControl.AccessDeniedException e) {
      auditLog.log(toolName, params, "denied", e.getMessage());
      return structuredResult(Map.of("code", "access_denied", "message", e.getMessage()), true);
    } catch (Exception e) {
      final SirixCorruptionException unreadable = SirixCorruptionException.causeOf(e);
      if (unreadable != null) {
        // FMT-248: name the page and its resource, however often the failure was wrapped.
        auditLog.log(toolName, params, "error", unreadable.getMessage());
        LOG.error("Tool {} failed", toolName, e);
        return structuredResult(
            Map.of("code", "unreadable_page", "page", unreadable.getPageKey(), "message", unreadable.getMessage()),
            true);
      }
      if (e instanceof IllegalArgumentException) {
        auditLog.log(toolName, params, "error", e.getMessage());
        return errorResult(e.getMessage());
      }
      final String detail = e.getMessage() != null
          ? e.getMessage()
          : e.getClass().getSimpleName();
      auditLog.log(toolName, params, "error", detail);
      LOG.error("Tool {} failed", toolName, e);
      return errorResult("Operation failed. Check server logs for details.");
    }
  }

  private static CallToolResult textResult(String text) {
    return new CallToolResult(List.of(new TextContent(text)), false, null, null);
  }

  private static CallToolResult errorResult(@Nullable String message) {
    return new CallToolResult(List.of(new TextContent("ERROR: " + message)), true, null, null);
  }

  private static String requireString(Map<String, ?> args, String key) {
    final var value = args.get(key);
    if (value == null) {
      throw new IllegalArgumentException("Missing required parameter: " + key);
    }
    if (!(value instanceof String text))
      throw new IllegalArgumentException("Parameter '" + key + "' must be a string");
    return text;
  }

  private static @Nullable String optionalString(Map<String, ?> args, String key) {
    final var value = args.get(key);
    if (value == null)
      return null;
    if (!(value instanceof String text))
      throw new IllegalArgumentException("Parameter '" + key + "' must be a string");
    return text;
  }

  private static boolean xmlOption(final Map<String, ?> args, final String name, final DatabaseType type) {
    final boolean chosen = optionalBoolean(args, name, false);
    if (chosen && type != DatabaseType.XML)
      throw new IllegalArgumentException(name + " is an option of the format xml");
    return chosen;
  }

  private static boolean optionalBoolean(final Map<String, ?> args, final String key, final boolean defaultValue) {
    final Object value = args.get(key);
    if (value == null && !args.containsKey(key))
      return defaultValue;
    if (!(value instanceof Boolean flag))
      throw new IllegalArgumentException("Parameter '" + key + "' must be a boolean");
    return flag;
  }

  private static @Nullable Integer optionalInt(Map<String, ?> args, String key) {
    final var value = args.get(key);
    if (value == null)
      return null;
    try {
      return Integer.valueOf(value.toString());
    } catch (NumberFormatException e) {
      throw new IllegalArgumentException("Parameter '" + key + "' must be a 32-bit integer", e);
    }
  }

  private static long requireLong(Map<String, ?> args, String key) {
    final var value = args.get(key);
    if (value == null) {
      throw new IllegalArgumentException("Missing required parameter: " + key);
    }
    try {
      return Long.parseLong(value.toString());
    } catch (NumberFormatException e) {
      throw new IllegalArgumentException("Parameter '" + key + "' must be a 64-bit integer", e);
    }
  }
}
