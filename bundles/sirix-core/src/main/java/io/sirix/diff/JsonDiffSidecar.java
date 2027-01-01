package io.sirix.diff;

import io.sirix.access.ResourceConfiguration;
import io.sirix.utils.LogWrapper;
import io.sirix.utils.ReplayWorkDiagnostics;
import com.google.gson.JsonArray;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonParseException;
import com.google.gson.JsonParser;
import com.google.gson.Strictness;
import com.google.gson.stream.JsonReader;
import com.google.gson.stream.JsonToken;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.node.SirixDeweyID;
import it.unimi.dsi.fastutil.longs.Long2BooleanOpenHashMap;
import it.unimi.dsi.fastutil.longs.Long2IntOpenHashMap;
import it.unimi.dsi.fastutil.longs.LongArrayList;
import it.unimi.dsi.fastutil.longs.LongOpenHashSet;
import it.unimi.dsi.fastutil.longs.LongSet;
import it.unimi.dsi.fastutil.longs.LongSets;
import org.slf4j.LoggerFactory;
import org.jspecify.annotations.Nullable;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.DirectoryIteratorException;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.NotDirectoryException;
import java.nio.file.Path;
import java.util.OptionalInt;
import java.util.concurrent.ThreadLocalRandom;

import static java.nio.file.StandardCopyOption.ATOMIC_MOVE;
import static java.nio.file.StandardCopyOption.REPLACE_EXISTING;
import static java.nio.file.StandardOpenOption.CREATE_NEW;
import static java.util.Objects.requireNonNull;

/** Strict single-read validation and lifecycle maintenance for JSON diff caches. */
public final class JsonDiffSidecar {

  /**
   * FMT-218: the envelope member naming the resource incarnation whose revision pair the cache
   * describes, encoded as CONF-102 persists an incarnation id.
   */
  public static final String INCARNATION_ID_FIELD = "incarnation-id";

  /** CONF-102: the encoded length of an incarnation id. */
  private static final int INCARNATION_ID_DIGITS = 16;

  /** File-name framing shared by compact sidecars and enriched caches. */
  private static final String NAME_PREFIX = "diffFromRev";

  private static final String NAME_INFIX = "toRev";

  private static final String NAME_SUFFIX = ".json";

  private static final String ENRICHED_NAME_SUFFIX = "-enriched.json";

  private static final LogWrapper LOGGER = new LogWrapper(LoggerFactory.getLogger(JsonDiffSidecar.class));

  private JsonDiffSidecar() {
    throw new AssertionError("No instances");
  }

  public static JsonArray normalizeReplacements(final JsonArray diffs, final JsonNodeReadOnlyTrx previousRevision,
      final JsonNodeReadOnlyTrx newRevision) {
    requireNonNull(diffs);
    requireNonNull(previousRevision);
    requireNonNull(newRevision);
    boolean hasReplacements = false;
    for (final var operation : diffs) {
      if (operation.getAsJsonObject().has("replace")) {
        hasReplacements = true;
        break;
      }
    }
    if (!hasReplacements) {
      return coalesceDeletes(diffs, previousRevision, newRevision);
    }
    final var normalized = new JsonArray(diffs.size());
    for (final var operation : diffs) {
      final JsonObject object = operation.getAsJsonObject();
      if (!object.has("replace")) {
        normalized.add(object);
        continue;
      }
      final JsonObject replace = object.getAsJsonObject("replace");
      final long oldKey = replace.get("oldNodeKey").getAsLong();
      final long newKey = replace.get("newNodeKey").getAsLong();
      if (!newRevision.moveTo(newKey)) {
        throw new IllegalStateException("Cannot resolve replacement node " + newKey);
      }
      final JsonObject insert = replace.deepCopy();
      insert.remove("oldNodeKey");
      insert.remove("newNodeKey");
      insert.addProperty("nodeKey", newKey);
      insert.addProperty("insertPositionNodeKey", newRevision.hasLeftSibling()
          ? newRevision.getLeftSiblingKey()
          : newRevision.getParentKey());
      insert.addProperty("insertPosition", newRevision.hasLeftSibling()
          ? "asRightSibling"
          : "asFirstChild");
      final var inserted = new JsonObject();
      inserted.add("insert", insert);
      normalized.add(inserted);
      final var delete = new JsonObject();
      delete.addProperty("nodeKey", oldKey);
      final var deleted = new JsonObject();
      deleted.add("delete", delete);
      normalized.add(deleted);
    }
    return coalesceDeletes(normalized, previousRevision, newRevision);
  }

  static JsonArray coalesceDeletes(final JsonArray diffs, final JsonNodeReadOnlyTrx previousRevision,
      final JsonNodeReadOnlyTrx newRevision) {
    Long2IntOpenHashMap roots = null;
    int deletionCount = 0;
    for (int index = 0; index < diffs.size(); index++) {
      final JsonObject operation = diffs.get(index).getAsJsonObject();
      final boolean delete = operation.has("delete");
      if (delete || operation.has("replace")) {
        if (roots == null) {
          roots = new Long2IntOpenHashMap();
          roots.defaultReturnValue(-1);
        }
        if (delete) {
          roots.putIfAbsent(operation.getAsJsonObject("delete").get("nodeKey").getAsLong(), index);
        } else {
          roots.put(operation.getAsJsonObject("replace").get("oldNodeKey").getAsLong(), index);
        }
        deletionCount++;
      }
    }
    if (roots == null || deletionCount < 2) {
      return diffs;
    }
    final var normalized = new JsonArray(diffs.size());
    final var cache = new Long2BooleanOpenHashMap();
    final var path = new LongArrayList(0);
    for (int index = 0; index < diffs.size(); index++) {
      final JsonObject operation = diffs.get(index).getAsJsonObject();
      if (operation.has("delete")) {
        final long nodeKey = operation.getAsJsonObject("delete").get("nodeKey").getAsLong();
        if (roots.get(nodeKey) != index || (previousRevision.moveTo(nodeKey)
            && hasRemovedAncestor(previousRevision, newRevision, roots, cache, path))) {
          continue;
        }
      }
      normalized.add(operation);
    }
    return normalized;
  }

  private static boolean hasRemovedAncestor(final JsonNodeReadOnlyTrx previousRevision,
      final JsonNodeReadOnlyTrx newRevision, final Long2IntOpenHashMap roots, final Long2BooleanOpenHashMap cache,
      final LongArrayList path) {
    boolean deleted = false;
    while (previousRevision.moveToParent()) {
      final long key = previousRevision.getNodeKey();
      if (cache.containsKey(key)) {
        deleted = cache.get(key);
        break;
      }
      final boolean retained = newRevision.moveTo(key);
      if (retained && newRevision.getParentKey() != previousRevision.getParentKey()) {
        break;
      }
      if (roots.containsKey(key)) {
        deleted = !retained;
        break;
      }
      path.add(key);
    }
    for (int index = 0; index < path.size(); index++) {
      cache.put(path.getLong(index), deleted);
    }
    path.clear();
    return deleted;
  }

  public static LongSet retainedNodeKeys(final JsonArray diffs, final JsonNodeReadOnlyTrx previousRevision) {
    requireNonNull(diffs);
    requireNonNull(previousRevision);
    final long previousMaxNodeKey = previousRevision.getMaxNodeKey();
    LongOpenHashSet retainedKeys = null;
    for (final var operation : diffs) {
      final JsonObject object = operation.getAsJsonObject();
      if (object.has("insert")) {
        final long nodeKey = object.getAsJsonObject("insert").get("nodeKey").getAsLong();
        if (nodeKey <= previousMaxNodeKey && previousRevision.moveTo(nodeKey)) {
          if (retainedKeys == null) {
            retainedKeys = new LongOpenHashSet();
          }
          retainedKeys.add(nodeKey);
        }
      }
    }
    return retainedKeys == null
        ? LongSets.EMPTY_SET
        : retainedKeys;
  }

  /**
   * Read and validate one immutable per-revision sidecar.
   *
   * @param path sidecar path
   * @param expectedResource resource name encoded in the sidecar
   * @param expectedIncarnationId the resource's live FMT-209 incarnation id; a sidecar naming another
   *        one belongs to a timeline this resource no longer has (FMT-218)
   * @param expectedOldRevision old revision encoded in the sidecar
   * @param expectedNewRevision new revision encoded in the sidecar
   * @param requireDeweyMetadata whether every operation must carry a Dewey ID and matching depth
   * @return the validated diff document
   * @throws IOException if the sidecar cannot be read
   * @throws IllegalStateException if strict JSON, identity, integrity, Unicode, or operation schema
   *         validation fails
   */
  public static JsonObject read(final Path path, final String expectedResource, final long expectedIncarnationId,
      final int expectedOldRevision, final int expectedNewRevision, final boolean requireDeweyMetadata)
      throws IOException {
    ReplayWorkDiagnostics.sidecarRead();
    final JsonObject document = readDocument(path);
    validateUnicodeScalarValues(document);
    validateIdentity(document, expectedResource, expectedIncarnationId, expectedOldRevision, expectedNewRevision);
    JsonDiffIntegrity.validate(document);
    for (final JsonElement operation : document.getAsJsonArray("diffs")) {
      validateOperation(operation, requireDeweyMetadata);
    }
    return document;
  }

  private static JsonObject readDocument(final Path path) throws IOException {
    final JsonElement root;
    try (final var bufferedReader = Files.newBufferedReader(path, StandardCharsets.UTF_8);
        final var reader = new JsonReader(bufferedReader)) {
      reader.setStrictness(Strictness.STRICT);
      if (reader.peek() == JsonToken.END_DOCUMENT) {
        throw new IllegalStateException("JSON diff sidecar is empty");
      }
      root = JsonParser.parseReader(reader);
      if (reader.peek() != JsonToken.END_DOCUMENT) {
        throw new IllegalStateException("JSON diff sidecar has trailing content");
      }
    } catch (final JsonParseException e) {
      throw new IllegalStateException("JSON diff sidecar is not strict JSON", e);
    }

    if (!root.isJsonObject()) {
      throw new IllegalStateException("JSON diff sidecar root is not an object");
    }
    return root.getAsJsonObject();
  }

  private static void validateIdentity(final JsonObject document, final String expectedResource,
      final long expectedIncarnationId, final int expectedOldRevision, final int expectedNewRevision) {
    if (!hasString(document, "database") || !hasStringValue(document, "resource", expectedResource)
        || !hasIntValue(document, "old-revision", expectedOldRevision)
        || !hasIntValue(document, "new-revision", expectedNewRevision)) {
      throw new IllegalStateException("JSON diff sidecar identity does not match its resource/revisions");
    }
    // FMT-218: the file name and these three members name a revision pair of a resource, and
    // truncate (TXN-404) reissues revision numbers over different content. Only the incarnation id
    // says which timeline the operations below describe.
    if (!hasIncarnationId(document, expectedIncarnationId)) {
      ReplayWorkDiagnostics.sidecarIdentityRefused();
      throw new IllegalStateException(
          "JSON diff sidecar belongs to another incarnation of this resource; expected incarnation id "
              + ResourceConfiguration.formatIncarnationId(expectedIncarnationId));
    }
  }

  /**
   * Whether the sidecar names {@code expected} in the CONF-102 encoding: exactly 16 lowercase
   * hexadecimal digits. Decoded in place rather than compared against a formatted expectation, so the
   * check an accepted sidecar pays on every diff read allocates nothing.
   */
  public static boolean hasIncarnationId(final JsonObject document, final long expected) {
    if (!hasString(document, INCARNATION_ID_FIELD)) {
      return false;
    }
    final String encoded = document.get(INCARNATION_ID_FIELD).getAsString();
    if (encoded.length() != INCARNATION_ID_DIGITS) {
      return false;
    }
    long value = 0L;
    for (int index = 0; index < INCARNATION_ID_DIGITS; index++) {
      final char digit = encoded.charAt(index);
      final int nibble;
      if (digit >= '0' && digit <= '9') {
        nibble = digit - '0';
      } else if (digit >= 'a' && digit <= 'f') {
        nibble = digit - 'a' + 10;
      } else {
        return false;
      }
      value = value << 4 | nibble;
    }
    return value == expected;
  }

  public static void removeAbove(final Path resourceDirectory, final int frontierRevision) {
    removeAbove(resourceDirectory, frontierRevision, 0L, 0L);
  }

  public static void removeAbove(final Path resourceDirectory, final int frontierRevision,
      final long endingIncarnationId, final long currentIncarnationId) {
    requireNonNull(resourceDirectory);
    if (frontierRevision < 0) {
      throw new IllegalArgumentException("Frontier revision must not be negative, but was " + frontierRevision);
    }
    final Path updateOperations =
        resourceDirectory.resolve(ResourceConfiguration.ResourcePaths.UPDATE_OPERATIONS.getPath());
    try (final DirectoryStream<Path> entries = Files.newDirectoryStream(updateOperations)) {
      for (final Path entry : entries) {
        final OptionalInt newRevision = sidecarNewRevision(entry.getFileName().toString());
        if (newRevision.isEmpty()) {
          // Not a cache of this resource's update diffs: never read, rewritten or deleted.
          continue;
        }
        try {
          if (newRevision.getAsInt() > frontierRevision) {
            Files.deleteIfExists(entry);
          } else if (endingIncarnationId != currentIncarnationId) {
            final JsonObject document = readDocument(entry);
            if (hasIncarnationId(document, endingIncarnationId)) {
              document.addProperty(INCARNATION_ID_FIELD,
                  ResourceConfiguration.formatIncarnationId(currentIncarnationId));
              writeAtomically(entry, document.toString());
            }
          }
        } catch (final IOException | JsonParseException | IllegalStateException e) {
          LOGGER.error("Could not maintain update-diff cache {}.", entry, e);
        }
      }
    } catch (final NoSuchFileException | NotDirectoryException absent) {
    } catch (final DirectoryIteratorException e) {
      LOGGER.error("Could not list update-diff caches in {}.", updateOperations, e.getCause());
    } catch (final IOException e) {
      LOGGER.error("Could not maintain update-diff caches in {}.", updateOperations, e);
    }
  }

  /**
   * The new revision of a name that is a cache of this resource's update diffs, empty for every other
   * name. A present value answers both of the removal's questions, so the caller needs no sentinel:
   * an earlier form returned {@code -1} and compared it against the frontier, which made "not a
   * sidecar" and "revision 0" indistinguishable.
   *
   * <p>
   * Not a hot path: this runs once per directory entry when a truncate, a restore or a replacement
   * publishes a new frontier, so the {@link OptionalInt} costs nothing that matters.
   *
   * @param fileName one entry of {@code update-operations/}
   * @return the new revision the name encodes, or empty if the name is not this resource's cache
   */
  private static OptionalInt sidecarNewRevision(final String fileName) {
    if (!fileName.startsWith(NAME_PREFIX) || !fileName.endsWith(NAME_SUFFIX)) {
      return OptionalInt.empty();
    }
    final int infix = fileName.indexOf(NAME_INFIX, NAME_PREFIX.length());
    if (infix == -1) {
      return OptionalInt.empty();
    }
    final int revisionStart = infix + NAME_INFIX.length();
    final int revisionEnd = fileName.length() - (fileName.endsWith(ENRICHED_NAME_SUFFIX)
        ? ENRICHED_NAME_SUFFIX.length()
        : NAME_SUFFIX.length());
    if (!isDecimalRun(fileName, NAME_PREFIX.length(), infix) || !isDecimalRun(fileName, revisionStart, revisionEnd)) {
      return OptionalInt.empty();
    }
    try {
      return OptionalInt.of(Integer.parseInt(fileName, revisionStart, revisionEnd, 10));
    } catch (final NumberFormatException outOfRange) {
      // A decimal run too long for an int cannot be a revision this resource ever published.
      return OptionalInt.empty();
    }
  }

  /** Whether {@code fileName}, an entry of {@code update-operations/}, describes a later revision. */
  public static boolean isAbove(final String fileName, final int frontierRevision) {
    final OptionalInt newRevision = sidecarNewRevision(requireNonNull(fileName));
    return newRevision.isPresent() && newRevision.getAsInt() > frontierRevision;
  }

  /**
   * Whether {@code [from, to)} is a non-empty run of decimal digits.
   */
  private static boolean isDecimalRun(final String fileName, final int from, final int to) {
    if (from >= to) {
      return false;
    }
    for (int index = from; index < to; index++) {
      final char digit = fileName.charAt(index);
      if (digit < '0' || digit > '9') {
        return false;
      }
    }
    return true;
  }

  public static void writeAtomically(final Path target, final String content) throws IOException {
    writeAtomically(target, content, null);
  }

  public static void writeAtomically(final Path target, final String content, final long incarnationId)
      throws IOException {
    requireNonNull(content);
    if (content.length() < 2 || content.charAt(0) != '{' || content.charAt(content.length() - 1) != '}') {
      throw new IllegalArgumentException("An enriched diff must be a JSON object");
    }
    writeAtomically(target, content, ResourceConfiguration.formatIncarnationId(incarnationId));
  }

  private static void writeAtomically(final Path target, final String content, final @Nullable String incarnationId)
      throws IOException {
    requireNonNull(target);
    requireNonNull(content);
    final Path temporary = target.resolveSibling(
        target.getFileName() + ".tmp" + Long.toUnsignedString(ThreadLocalRandom.current().nextLong()));
    try {
      try (final var writer = Files.newBufferedWriter(temporary, StandardCharsets.UTF_8, CREATE_NEW)) {
        if (incarnationId == null) {
          writer.write(content);
        } else {
          writer.write(content, 0, content.length() - 1);
          if (content.length() > 2) {
            writer.write(',');
          }
          writer.write('"');
          writer.write(INCARNATION_ID_FIELD);
          writer.write("\":\"");
          writer.write(incarnationId);
          writer.write("\"}");
        }
      }
      try {
        Files.move(temporary, target, ATOMIC_MOVE, REPLACE_EXISTING);
      } catch (final AtomicMoveNotSupportedException e) {
        Files.move(temporary, target, REPLACE_EXISTING);
      }
    } catch (final IOException e) {
      try {
        Files.deleteIfExists(temporary);
      } catch (final IOException cleanupFailure) {
        e.addSuppressed(cleanupFailure);
      }
      throw e;
    }
  }

  private static void validateOperation(final JsonElement operation, final boolean requireDeweyMetadata) {
    if (!operation.isJsonObject() || operation.getAsJsonObject().size() != 1) {
      throw new IllegalStateException("JSON diff sidecar operation must have exactly one kind");
    }

    final var entry = operation.getAsJsonObject().entrySet().iterator().next();
    if (!entry.getValue().isJsonObject()) {
      throw new IllegalStateException("JSON diff sidecar operation payload is not an object");
    }
    final JsonObject payload = entry.getValue().getAsJsonObject();
    if (requireDeweyMetadata) {
      validateDeweyMetadata(payload);
    }

    final boolean valid = switch (entry.getKey()) {
      case "insert" -> hasNodeKey(payload, "nodeKey") && hasNodeKey(payload, "insertPositionNodeKey")
          && hasAllowedString(payload, "insertPosition", "asFirstChild", "asRightSibling")
          && hasTypedValue(payload, "data", true);
      case "delete" -> hasNodeKey(payload, "nodeKey");
      case "update" -> hasNodeKey(payload, "nodeKey") && hasValidUpdatePayload(payload);
      case "replace" ->
        hasNodeKey(payload, "oldNodeKey") && hasNodeKey(payload, "newNodeKey") && hasTypedValue(payload, "data", true);
      default -> false;
    };
    if (!valid) {
      throw new IllegalStateException("JSON diff sidecar has an incomplete or unknown operation");
    }
  }

  private static boolean hasValidUpdatePayload(final JsonObject payload) {
    final boolean hasName = payload.has("name");
    final boolean hasTypedValue = payload.has("type") || payload.has("value");
    return (hasName || hasTypedValue) && (!hasName || hasString(payload, "name"))
        && (!hasTypedValue || hasTypedValue(payload, "value", false));
  }

  private static void validateDeweyMetadata(final JsonObject payload) {
    if (!hasString(payload, "deweyID") || !hasInt(payload, "depth")) {
      throw new IllegalStateException("JSON diff sidecar operation has no Dewey metadata");
    }
    try {
      final var deweyId = new SirixDeweyID(payload.get("deweyID").getAsString());
      final int depth = Integer.parseInt(payload.get("depth").getAsString());
      if (depth < 0 || depth != deweyId.getLevel()) {
        throw new IllegalStateException("JSON diff sidecar Dewey depth does not match its ID");
      }
    } catch (final IllegalArgumentException e) {
      throw new IllegalStateException("JSON diff sidecar Dewey metadata is malformed", e);
    }
  }

  private static boolean hasTypedValue(final JsonObject payload, final String valueName,
      final boolean allowUnmaterializedFragment) {
    if (!hasString(payload, "type")) {
      return false;
    }
    final String type = payload.get("type").getAsString();
    final JsonElement value = payload.get(valueName);
    return switch (type) {
      case "jsonFragment" -> allowUnmaterializedFragment
          && (value == null || value.isJsonPrimitive() && value.getAsJsonPrimitive().isString());
      case "boolean" -> value != null && value.isJsonPrimitive() && value.getAsJsonPrimitive().isBoolean();
      case "string" -> value != null && value.isJsonPrimitive() && value.getAsJsonPrimitive().isString();
      case "number" -> value != null && value.isJsonPrimitive() && value.getAsJsonPrimitive().isNumber();
      case "null" -> value != null && value.isJsonNull();
      default -> false;
    };
  }

  private static boolean hasAllowedString(final JsonObject object, final String name, final String firstAllowed,
      final String secondAllowed) {
    if (!hasString(object, name)) {
      return false;
    }
    final String value = object.get(name).getAsString();
    return firstAllowed.equals(value) || secondAllowed.equals(value);
  }

  private static boolean hasStringValue(final JsonObject object, final String name, final String expected) {
    return hasString(object, name) && expected.equals(object.get(name).getAsString());
  }

  private static boolean hasIntValue(final JsonObject object, final String name, final int expected) {
    if (!hasInt(object, name)) {
      return false;
    }
    return Integer.parseInt(object.get(name).getAsString()) == expected;
  }

  private static boolean hasNodeKey(final JsonObject object, final String name) {
    final JsonElement value = object.get(name);
    if (value == null || !value.isJsonPrimitive() || !value.getAsJsonPrimitive().isNumber()) {
      return false;
    }
    try {
      return Long.parseLong(value.getAsString()) >= 0;
    } catch (final NumberFormatException e) {
      return false;
    }
  }

  private static boolean hasInt(final JsonObject object, final String name) {
    final JsonElement value = object.get(name);
    if (value == null || !value.isJsonPrimitive() || !value.getAsJsonPrimitive().isNumber()) {
      return false;
    }
    try {
      Integer.parseInt(value.getAsString());
      return true;
    } catch (final NumberFormatException e) {
      return false;
    }
  }

  private static boolean hasString(final JsonObject object, final String name) {
    final JsonElement value = object.get(name);
    return value != null && value.isJsonPrimitive() && value.getAsJsonPrimitive().isString();
  }

  private static void validateUnicodeScalarValues(final JsonElement element) {
    if (element.isJsonObject()) {
      for (final var entry : element.getAsJsonObject().entrySet()) {
        validateUnicodeScalarValue(entry.getKey());
        validateUnicodeScalarValues(entry.getValue());
      }
    } else if (element.isJsonArray()) {
      for (final JsonElement value : element.getAsJsonArray()) {
        validateUnicodeScalarValues(value);
      }
    } else if (element.isJsonPrimitive() && element.getAsJsonPrimitive().isString()) {
      validateUnicodeScalarValue(element.getAsString());
    }
  }

  private static void validateUnicodeScalarValue(final String value) {
    for (int index = 0; index < value.length(); index++) {
      final char current = value.charAt(index);
      if (Character.isHighSurrogate(current)) {
        if (++index >= value.length() || !Character.isLowSurrogate(value.charAt(index))) {
          throw new IllegalStateException("JSON diff sidecar contains an unpaired UTF-16 surrogate");
        }
      } else if (Character.isLowSurrogate(current)) {
        throw new IllegalStateException("JSON diff sidecar contains an unpaired UTF-16 surrogate");
      }
    }
  }
}
