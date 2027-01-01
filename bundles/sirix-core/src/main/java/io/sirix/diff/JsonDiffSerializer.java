package io.sirix.diff;

import com.google.gson.JsonArray;
import com.google.gson.JsonObject;
import io.brackit.query.atomic.QNm;
import io.brackit.query.util.path.Path;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.exception.SirixCorruptionException;
import io.sirix.index.path.summary.PathSummaryReader;
import io.sirix.node.NodeKind;
import io.sirix.node.SirixDeweyID;
import io.sirix.service.json.JsonNumber;
import io.sirix.service.json.serialize.JsonSerializer;
import io.sirix.service.json.serialize.DiffReadWork;
import io.sirix.settings.Fixed;
import it.unimi.dsi.fastutil.ints.IntArrayList;
import it.unimi.dsi.fastutil.longs.Long2IntOpenHashMap;
import it.unimi.dsi.fastutil.longs.Long2IntMap;
import it.unimi.dsi.fastutil.longs.Long2LongOpenHashMap;
import it.unimi.dsi.fastutil.longs.Long2ObjectOpenHashMap;
import it.unimi.dsi.fastutil.longs.LongArrayList;
import it.unimi.dsi.fastutil.longs.LongOpenHashSet;
import it.unimi.dsi.fastutil.longs.LongSet;
import org.jspecify.annotations.Nullable;

import java.io.IOException;
import java.io.StringWriter;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.List;
import java.util.Objects;
import java.util.function.BiConsumer;

public final class JsonDiffSerializer {

  /** Observes the actual backing storage once per revision cache, outside the traversal loop. */
  private static volatile @Nullable BiConsumer<@Nullable Long2IntOpenHashMap, LongArrayList> arrayPositionCacheObserver;

  static @Nullable BiConsumer<@Nullable Long2IntOpenHashMap, LongArrayList> setArrayPositionCacheObserverForTesting(
      final @Nullable BiConsumer<@Nullable Long2IntOpenHashMap, LongArrayList> observer) {
    final var previous = arrayPositionCacheObserver;
    arrayPositionCacheObserver = observer;
    return previous;
  }

  private final String databaseName;
  private final JsonResourceSession resourceSession;
  private final int oldRevisionNumber;
  private final int newRevisionNumber;
  private final Collection<DiffTuple> diffs;
  private final DiffReadWork requestWork;

  public JsonDiffSerializer(final String databaseName, JsonResourceSession resourceSession, int oldRevisionNumber,
      int newRevisionNumber, Collection<DiffTuple> diffs) {
    this(databaseName, resourceSession, oldRevisionNumber, newRevisionNumber, diffs, null);
  }

  public JsonDiffSerializer(final String databaseName, final JsonResourceSession resourceSession,
      final int oldRevisionNumber, final int newRevisionNumber, final Collection<DiffTuple> diffs,
      final DiffReadWork requestWork) {
    this.requestWork = requestWork;
    this.databaseName = databaseName;
    this.resourceSession = resourceSession;
    this.oldRevisionNumber = oldRevisionNumber;
    this.newRevisionNumber = newRevisionNumber;
    this.diffs = diffs;
  }

  private JsonNodeReadOnlyTrx beginRead(final int revision) {
    final JsonNodeReadOnlyTrx reader = resourceSession.beginNodeReadOnlyTrx(revision);
    return requestWork == null
        ? reader
        : requestWork.track(reader);
  }

  public String serialize(boolean emitFromDiffAlgorithm) {
    return serialize(emitFromDiffAlgorithm, false, null);
  }

  /** Serialize the compact internal per-revision sidecar, including integrity metadata. */
  public String serializeSidecar() {
    return serialize(false, true, null);
  }

  /**
   * Serializes with transient ordinals captured while ingesting the new revision. The caller must
   * discard hints after any edit that can shift them. They must describe {@code newRevisionNumber},
   * remain unchanged during this call, and are never used for the old revision or retained here.
   */
  public String serializeSidecar(final Long2IntMap knownNewArrayPositions) {
    return serialize(false, true, Objects.requireNonNull(knownNewArrayPositions));
  }

  /**
   * Serialize a frozen pipelined epoch before it becomes visible to public revision readers. The
   * caller owns the commit lock and must keep this writer immutable until return. Both its document
   * and path cursors are borrowed, restored and never closed; no unpublished reader is registered.
   */
  public String serializeSidecarFromFrozenEpoch(final JsonNodeTrx frozen,
      final @Nullable Long2IntMap knownNewArrayPositions) {
    Objects.requireNonNull(frozen);
    @SuppressWarnings("ReferenceEquality")
    final boolean foreignSession = frozen.getResourceSession() != resourceSession;
    if (foreignSession || frozen.getRevisionNumber() != newRevisionNumber
        || !frozen.getStorageEngineReader().hasTrxIntentLog()) {
      throw new IllegalArgumentException("Sidecar writer must own the exact frozen revision");
    }
    final long saved = frozen.getNodeKey();
    try {
      return serialize(false, true, knownNewArrayPositions, frozen);
    } finally {
      frozen.moveTo(saved);
    }
  }

  private String serialize(final boolean emitFromDiffAlgorithm, final boolean includeIntegrityMetadata,
      final @Nullable Long2IntMap knownNewArrayPositions) {
    return serialize(emitFromDiffAlgorithm, includeIntegrityMetadata, knownNewArrayPositions, null);
  }

  private String serialize(final boolean emitFromDiffAlgorithm, final boolean includeIntegrityMetadata,
      final @Nullable Long2IntMap knownNewArrayPositions, final @Nullable JsonNodeTrx frozen) {
    final var resourceName = resourceSession.getResourceConfig().getName();

    final JsonObject json = createMetaInfo(databaseName, resourceName, oldRevisionNumber, newRevisionNumber);

    if (diffs.size() == 1) {
      final var tuple = diffs.iterator().next();
      if (tuple.getDiff() == DiffFactory.DiffType.SAME || tuple.getDiff() == DiffFactory.DiffType.SAMEHASH) {
        return finish(json, includeIntegrityMetadata);
      }
    }

    if (emitFromDiffAlgorithm) {
      diffs.removeIf(diffTuple -> diffTuple.getDiff() == DiffFactory.DiffType.SAME
          || diffTuple.getDiff() == DiffFactory.DiffType.SAMEHASH
          || diffTuple.getDiff() == DiffFactory.DiffType.REPLACEDOLD);
    }

    if (diffs.isEmpty()) {
      return finish(json, includeIntegrityMetadata);
    }

    final var jsonDiffs = json.getAsJsonArray("diffs");

    try (final var oldRtx = beginRead(oldRevisionNumber);
        final var ownedNewRtx = frozen == null
            ? beginRead(newRevisionNumber)
            : null;
        final var oldArrayPositions = new ArrayPositionCache(null);
        final var newArrayPositions = new ArrayPositionCache(knownNewArrayPositions)) {
      final JsonNodeReadOnlyTrx newRtx = frozen == null
          ? Objects.requireNonNull(ownedNewRtx)
          : frozen;

      jsonDiffs.addAll(
          serializeDiffs(diffs, emitFromDiffAlgorithm, oldRtx, newRtx, oldArrayPositions, newArrayPositions));

      json.add("diffs", JsonDiffSidecar.coalesceDeletes(jsonDiffs, oldRtx, newRtx));
      final var observer = arrayPositionCacheObserver;
      if (observer != null) {
        observer.accept(oldArrayPositions.positionsByNodeKey, oldArrayPositions.walkedNodeKeys);
        observer.accept(newArrayPositions.positionsByNodeKey, newArrayPositions.walkedNodeKeys);
      }
    }

    return finish(json, includeIntegrityMetadata);
  }

  /**
   * The net effect of the operations a commit recorded for this revision pair (JAPI-306).
   *
   * @param recorded the operations of a validated sidecar; this call may change them
   * @return the operations that lead from the old to the new revision, in recorded order
   * @throws IllegalStateException if they name a node its revision does not hold; the caller then
   *         computes the diff
   */
  public JsonArray netOperations(final JsonArray recorded) {
    Objects.requireNonNull(recorded);
    if (recorded.isEmpty()) {
      return recorded;
    }
    try (final var oldRtx = beginRead(oldRevisionNumber);
        final var newRtx = beginRead(newRevisionNumber);
        final var oldArrayPositions = new ArrayPositionCache(null);
        final var newArrayPositions = new ArrayPositionCache(null)) {
      return netOperations(oldRtx, newRtx, oldArrayPositions, newArrayPositions).of(recorded);
    }
  }

  private JsonNetOperations netOperations(final JsonNodeReadOnlyTrx oldRtx, final JsonNodeReadOnlyTrx newRtx,
      final ArrayPositionCache oldArrayPositions, final ArrayPositionCache newArrayPositions) {
    return new JsonNetOperations(oldRtx, newRtx,
        tuple -> serializeDiffs(List.of(tuple), false, oldRtx, newRtx, oldArrayPositions, newArrayPositions));
  }

  /**
   * The net effect of recorded operations inside one subtree, in document order (JAPI-306, REST-208).
   * The operations must carry DeweyIDs.
   *
   * @param recorded the operations of a validated sidecar; this call may change them
   * @param startNodeKey the root of the subtree, 0 for the document
   * @param maxDepth the greatest number of levels below the start node
   * @param includeData whether fragments carry their content
   * @return the selected operations
   * @throws IllegalStateException if the recorded operations cannot answer the selection; the caller
   *         then computes the diff
   */
  public JsonArray netOperations(final JsonArray recorded, final long startNodeKey, final long maxDepth,
      final boolean includeData) {
    Objects.requireNonNull(recorded);
    try (final var oldRtx = beginRead(oldRevisionNumber);
        final var newRtx = beginRead(newRevisionNumber);
        final var oldArrayPositions = new ArrayPositionCache(null);
        final var newArrayPositions = new ArrayPositionCache(null)) {
      final var operations = netOperations(oldRtx, newRtx, oldArrayPositions, newArrayPositions);
      final JsonArray net = operations.of(recorded);
      final boolean inOld = oldRtx.moveTo(startNodeKey);
      final boolean inNew = newRtx.moveTo(startNodeKey);
      final var selected = new ArrayList<SelectedOperation>(net.size());
      if (inOld && inNew) {
        final SirixDeweyID root = newRtx.getDeweyID();
        if (!root.equals(oldRtx.getDeweyID()) || operations.moves(startNodeKey)) {
          // A delete carries the DeweyID of the old revision, so no single ID selects a subtree that moved.
          // One that got its ID back is told by the operations, which leave out the changes inside it.
          throw unanswered(startNodeKey);
        }
        select(net, root, maxDepth, selected);
      } else {
        selected.add(ownOperation(net, startNodeKey, inOld));
      }
      selected.sort(Comparator.comparing(SelectedOperation::id));
      final var result = new JsonArray(selected.size());
      for (final var selection : selected) {
        final JsonObject operation = selection.operation();
        if (includeData) {
          addFragmentData(operation, newRtx);
        }
        result.add(operation);
      }
      return result;
    }
  }

  private record SelectedOperation(SirixDeweyID id, JsonObject operation) {
  }

  private static JsonObject payload(final JsonObject operation) {
    return operation.entrySet().iterator().next().getValue().getAsJsonObject();
  }

  private static SirixDeweyID deweyId(final JsonObject operation) {
    return new SirixDeweyID(payload(operation).get("deweyID").getAsString());
  }

  private void select(final JsonArray operations, final SirixDeweyID root, final long maxDepth,
      final List<SelectedOperation> selected) {
    for (final var element : operations) {
      final JsonObject operation = element.getAsJsonObject();
      final SirixDeweyID id = deweyId(operation);
      if (id.isDescendantOrSelfOf(root) && id.getLevel() - root.getLevel() <= maxDepth) {
        selected.add(new SelectedOperation(id, operation));
      }
    }
  }

  /**
   * A start node of one revision only contributes its own insert or delete (REST-208). The log holds
   * that operation only if the node is the root of what was inserted or deleted.
   */
  private static SelectedOperation ownOperation(final JsonArray operations, final long startNodeKey,
      final boolean deleted) {
    final String kind = deleted
        ? "delete"
        : "insert";
    for (final var element : operations) {
      final JsonObject operation = element.getAsJsonObject();
      if (operation.has(kind) && payload(operation).get("nodeKey").getAsLong() == startNodeKey) {
        return new SelectedOperation(deweyId(operation), operation);
      }
    }
    throw unanswered(startNodeKey);
  }

  private static IllegalStateException unanswered(final long startNodeKey) {
    return new IllegalStateException("The recorded operations do not answer for the subtree of node " + startNodeKey);
  }

  private void addFragmentData(final JsonObject operation, final JsonNodeReadOnlyTrx newRtx) {
    final JsonObject payload = payload(operation);
    if (!payload.has("type") || !"jsonFragment".equals(payload.get("type").getAsString())) {
      return;
    }
    newRtx.moveTo(payload.get(operation.has("replace")
        ? "newNodeKey"
        : "nodeKey").getAsLong());
    addTypeAndDataProperties(newRtx, payload, newRevisionNumber, true);
  }

  public OperationSerializer operations() {
    return new OperationSerializer();
  }

  public final class OperationSerializer implements AutoCloseable {
    private final JsonNodeReadOnlyTrx oldRtx;
    private final JsonNodeReadOnlyTrx newRtx;
    private final ArrayPositionCache oldArrayPositions = new ArrayPositionCache(null);
    private final ArrayPositionCache newArrayPositions = new ArrayPositionCache(null);

    private OperationSerializer() {
      oldRtx = beginRead(oldRevisionNumber);
      try {
        newRtx = beginRead(newRevisionNumber);
      } catch (final RuntimeException | Error exception) {
        oldRtx.close();
        throw exception;
      }
    }

    public JsonArray serialize(final DiffTuple tuple) {
      return serializeDiffs(List.of(Objects.requireNonNull(tuple)), false, oldRtx, newRtx, oldArrayPositions,
          newArrayPositions);
    }

    @Override
    public void close() {
      try (oldRtx; newRtx; oldArrayPositions; newArrayPositions) {
      }
    }
  }

  private JsonArray serializeDiffs(final Collection<DiffTuple> tuples, final boolean emitFromDiffAlgorithm,
      final JsonNodeReadOnlyTrx oldRtx, final JsonNodeReadOnlyTrx newRtx, final ArrayPositionCache oldArrayPositions,
      final ArrayPositionCache newArrayPositions) {
    final var jsonDiffs = new JsonArray();
    for (final var diffTuple : tuples) {
      final var diffType = diffTuple.getDiff();

      // A tuple whose node key does not resolve in its revision is stale (e.g. recorded for a
      // node that was later removed, or inserted and removed within the same transaction).
      // Serializing it would read from an unpositioned cursor — skip it instead.
      if (diffType == DiffFactory.DiffType.INSERTED) {
        if (!newRtx.moveTo(diffTuple.getNewNodeKey())) {
          continue;
        }
      } else if (diffType == DiffFactory.DiffType.DELETED) {
        if (!oldRtx.moveTo(diffTuple.getOldNodeKey())) {
          continue;
        }
      } else {
        if (!newRtx.moveTo(diffTuple.getNewNodeKey()) || !oldRtx.moveTo(diffTuple.getOldNodeKey())) {
          continue;
        }
      }

      switch (diffType) {
        case INSERTED:
          final var insertedJson = new JsonObject();
          final var jsonInsertDiff = new JsonObject();

          insertBasedOnNewRtx(newRtx, jsonInsertDiff);

          // Add path using PathSummary (always available by default)
          // Pass true to include parent path for value nodes (STRING_VALUE, etc.)
          addPathIfAvailable(jsonInsertDiff, newRtx, newRevisionNumber, true, newArrayPositions);

          if (resourceSession.getResourceConfig().areDeweyIDsStored) {
            final var deweyId = newRtx.getDeweyID();
            jsonInsertDiff.addProperty("deweyID", deweyId.toString());
            jsonInsertDiff.addProperty("depth", deweyId.getLevel());
          }

          addTypeAndDataProperties(newRtx, jsonInsertDiff, newRevisionNumber, emitFromDiffAlgorithm);

          insertedJson.add("insert", jsonInsertDiff);
          jsonDiffs.add(insertedJson);

          break;
        case DELETED:
          final var deletedJson = new JsonObject();
          final var jsonDeletedDiff = new JsonObject();

          jsonDeletedDiff.addProperty("nodeKey", diffTuple.getOldNodeKey());

          // Add path using PathSummary (always available by default)
          // Pass true to include parent path for value nodes (STRING_VALUE, etc.)
          addPathIfAvailable(jsonDeletedDiff, oldRtx, oldRevisionNumber, true, oldArrayPositions);

          if (resourceSession.getResourceConfig().areDeweyIDsStored) {
            final var deweyId = oldRtx.getDeweyID();
            jsonDeletedDiff.addProperty("deweyID", deweyId.toString());
            jsonDeletedDiff.addProperty("depth", deweyId.getLevel());
          }

          deletedJson.add("delete", jsonDeletedDiff);
          jsonDiffs.add(deletedJson);
          break;
        case REPLACEDNEW:
          final var replaceJson = new JsonObject();
          final var jsonReplaceDiff = new JsonObject();

          replaceJson.add("replace", jsonReplaceDiff);

          jsonReplaceDiff.addProperty("oldNodeKey", diffTuple.getOldNodeKey());
          jsonReplaceDiff.addProperty("newNodeKey", diffTuple.getNewNodeKey());

          // Add path using PathSummary (always available by default)
          // For REPLACE, include parent path for values under OBJECT_KEY
          addPathIfAvailable(jsonReplaceDiff, newRtx, newRevisionNumber, true, newArrayPositions);

          if (resourceSession.getResourceConfig().areDeweyIDsStored) {
            final var deweyId = newRtx.getDeweyID();
            jsonReplaceDiff.addProperty("deweyID", deweyId.toString());
            jsonReplaceDiff.addProperty("depth", deweyId.getLevel());
          }

          addTypeAndDataProperties(newRtx, jsonReplaceDiff, newRevisionNumber, emitFromDiffAlgorithm);

          jsonDiffs.add(replaceJson);
          break;
        case UPDATED:
          final var updateJson = new JsonObject();
          final var jsonUpdateDiff = new JsonObject();

          jsonUpdateDiff.addProperty("nodeKey", diffTuple.getOldNodeKey());

          // Add path using PathSummary (always available by default)
          // Include parent path for value nodes under OBJECT_KEY
          addPathIfAvailable(jsonUpdateDiff, newRtx, newRevisionNumber, true, newArrayPositions);

          if (resourceSession.getResourceConfig().areDeweyIDsStored) {
            final var deweyId = newRtx.getDeweyID();
            jsonUpdateDiff.addProperty("deweyID", deweyId.toString());
            jsonUpdateDiff.addProperty("depth", deweyId.getLevel());
          }

          final QNm oldName = oldRtx.getName();
          final QNm newName = newRtx.getName();
          if (!Objects.equals(oldName, newName) && newName != null) {
            jsonUpdateDiff.addProperty("name", newName.toString());
          }
          if (!sameValue(oldRtx, newRtx)) {
            if (newRtx.getKind() == NodeKind.BOOLEAN_VALUE || newRtx.getKind() == NodeKind.OBJECT_NAMED_BOOLEAN) {
              jsonUpdateDiff.addProperty("type", "boolean");
              jsonUpdateDiff.addProperty("value", newRtx.getBooleanValue());
            } else if (newRtx.getKind() == NodeKind.STRING_VALUE || newRtx.getKind() == NodeKind.OBJECT_NAMED_STRING) {
              jsonUpdateDiff.addProperty("type", "string");
              jsonUpdateDiff.addProperty("value", newRtx.getValue());
            } else if (newRtx.getKind() == NodeKind.NULL_VALUE || newRtx.getKind() == NodeKind.OBJECT_NAMED_NULL) {
              jsonUpdateDiff.addProperty("type", "null");
              jsonUpdateDiff.add("value", null);
            } else if (newRtx.getKind() == NodeKind.NUMBER_VALUE || newRtx.getKind() == NodeKind.OBJECT_NAMED_NUMBER) {
              jsonUpdateDiff.addProperty("type", "number");
              jsonUpdateDiff.addProperty("value", newRtx.getNumberValue());
            }
          }

          // Setters may be called with the value they already hold. Such a tuple carries only
          // routing metadata and is not an operation a reader can replay. Conversely a fused
          // named primitive may change BOTH its field name and inline value in one transaction;
          // the independent tests above deliberately retain both changes in one update payload.
          if (jsonUpdateDiff.has("name") || jsonUpdateDiff.has("type")) {
            updateJson.add("update", jsonUpdateDiff);
            jsonDiffs.add(updateJson);
          }
          break;

        // $CASES-OMITTED$
        default:
          // Do nothing.
      }
    }
    return jsonDiffs;
  }

  /** Whether two records hold the same primitive value; numbers by JAPI-307, not by their text. */
  static boolean sameValue(final JsonNodeReadOnlyTrx oldRtx, final JsonNodeReadOnlyTrx newRtx) {
    return isNumber(oldRtx.getKind()) && isNumber(newRtx.getKind())
        ? JsonNumber.sameValue(oldRtx.getNumberValue(), newRtx.getNumberValue())
        : Objects.equals(oldRtx.getValue(), newRtx.getValue());
  }

  private static boolean isNumber(final NodeKind kind) {
    return kind == NodeKind.NUMBER_VALUE || kind == NodeKind.OBJECT_NAMED_NUMBER;
  }

  public static void orderMoves(final List<JsonObject> operations, final JsonNodeReadOnlyTrx newRevision) {
    Objects.requireNonNull(operations);
    Objects.requireNonNull(newRevision);
    if (operations.size() < 2) {
      return;
    }
    final var moves = new Long2ObjectOpenHashMap<JsonObject>(operations.size());
    for (final var operation : operations) {
      moves.put(operation.getAsJsonObject("insert").get("nodeKey").getAsLong(), operation);
    }
    final var dependencies = new ArrayList<JsonObject>(operations.size());
    final var ordered = new ArrayList<JsonObject>(operations.size());
    final var ancestorMoves = new Long2LongOpenHashMap(operations.size());
    ancestorMoves.defaultReturnValue(Long.MIN_VALUE);
    final var ancestorPath = new LongArrayList();
    final var allMovedKeys = new LongOpenHashSet(moves.keySet());
    for (final var operation : operations) {
      JsonObject move = moves.remove(operation.getAsJsonObject("insert").get("nodeKey").getAsLong());
      while (move != null) {
        dependencies.add(move);
        final long anchor = move.getAsJsonObject("insert").get("insertPositionNodeKey").getAsLong();
        move = moves.remove(enclosingMove(anchor, newRevision, allMovedKeys, ancestorMoves, ancestorPath));
      }
      for (int index = dependencies.size() - 1; index >= 0; index--) {
        ordered.add(dependencies.get(index));
      }
      dependencies.clear();
    }
    operations.clear();
    operations.addAll(ordered);
  }

  private static long enclosingMove(long anchor, final JsonNodeReadOnlyTrx newRevision, final LongSet retainedKeys,
      final Long2LongOpenHashMap ancestorMoves, final LongArrayList ancestorPath) {
    while (anchor != Fixed.NULL_NODE_KEY.getStandardProperty() && !retainedKeys.contains(anchor)) {
      final long cached = ancestorMoves.get(anchor);
      if (cached != Long.MIN_VALUE) {
        anchor = cached;
        break;
      }
      ancestorPath.add(anchor);
      if (!newRevision.moveTo(anchor)) {
        throw new IllegalStateException("Cannot resolve move anchor " + anchor);
      }
      anchor = newRevision.getParentKey();
    }
    for (int index = 0; index < ancestorPath.size(); index++) {
      ancestorMoves.put(ancestorPath.getLong(index), anchor);
    }
    ancestorPath.clear();
    return anchor;
  }

  private String finish(final JsonObject document, final boolean includeIntegrityMetadata) {
    if (includeIntegrityMetadata) {
      // FMT-218: a sidecar's name identifies only a revision pair of this resource, and truncate
      // reissues those numbers in a new incarnation. Stamp the incarnation these operations belong
      // to. One 16-character string per published sidecar, so per commit that stores diffs, beside a
      // document this method is about to serialize in full; nothing per operation.
      document.addProperty(JsonDiffSidecar.INCARNATION_ID_FIELD,
          ResourceConfiguration.formatIncarnationId(resourceSession.getResourceConfig().getIncarnationId()));
      JsonDiffIntegrity.add(document);
    }
    return document.toString();
  }

  private void insertBasedOnNewRtx(JsonNodeReadOnlyTrx newRtx, JsonObject jsonInsertDiff) {
    jsonInsertDiff.addProperty("nodeKey", newRtx.getNodeKey());
    final var insertPosition = newRtx.hasLeftSibling()
        ? "asRightSibling"
        : "asFirstChild";

    jsonInsertDiff.addProperty("insertPositionNodeKey", newRtx.hasLeftSibling()
        ? newRtx.getLeftSiblingKey()
        : newRtx.getParentKey());
    jsonInsertDiff.addProperty("insertPosition", insertPosition);
  }

  private JsonObject createMetaInfo(final String databaseName, final String resourceName, final int oldRevision,
      final int newRevision) {
    final var json = new JsonObject();
    json.addProperty("database", databaseName);
    json.addProperty("resource", resourceName);
    json.addProperty("old-revision", oldRevision);
    json.addProperty("new-revision", newRevision);
    final var diffsArray = new JsonArray();
    json.add("diffs", diffsArray);
    return json;
  }

  private void addTypeAndDataProperties(JsonNodeReadOnlyTrx newRtx, JsonObject json, int newRevisionNumber,
      boolean emitFromDiffAlgorithm) {
    final NodeKind kind = newRtx.getKind();
    // Fused OBJECT_NAMED_* records carry BOTH the key-name role AND the primitive value.
    // Serialize them as a small jsonFragment "{"name":value}" so insert/replace diffs expose
    // the same external shape as a legacy OBJECT_KEY + primitive-child pair.
    if (newRtx.isArray() || newRtx.isObject() || newRtx.isObjectKey() || kind.isFusedAnyNamed()) {
      json.addProperty("type", "jsonFragment");
      if (emitFromDiffAlgorithm) {
        if (requestWork == null) {
          serialize(newRevisionNumber, resourceSession, newRtx, json);
        } else {
          // Borrow the request's tracked cursor. The normal serializer
          // does not need to know about diff cancellation.
          try (final var writer = new StringWriter()) {
            new JsonSerializer.Builder(newRtx, writer).startNodeKey(newRtx.getNodeKey()).build().call();
            json.addProperty("data", writer.toString());
          } catch (final IOException e) {
            throw new UncheckedIOException(e);
          }
        }
      }
    } else if (kind == NodeKind.BOOLEAN_VALUE) {
      json.addProperty("type", "boolean");
      json.addProperty("data", newRtx.getBooleanValue());
    } else if (kind == NodeKind.STRING_VALUE) {
      json.addProperty("type", "string");
      json.addProperty("data", newRtx.getValue());
    } else if (kind == NodeKind.NULL_VALUE) {
      json.addProperty("type", "null");
      json.add("data", null);
    } else if (kind == NodeKind.NUMBER_VALUE) {
      json.addProperty("type", "number");
      json.addProperty("data", newRtx.getNumberValue());
    }
  }

  public static void serialize(int newRevision, JsonResourceSession resourceSession, JsonNodeReadOnlyTrx newRtx,
      JsonObject jsonObject) {
    try (final var writer = new StringWriter()) {
      final var serializer =
          JsonSerializer.newBuilder(resourceSession, writer, newRevision).startNodeKey(newRtx.getNodeKey()).build();
      serializer.call();
      jsonObject.addProperty("data", writer.toString());
    } catch (final IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  /**
   * Get the path for a node using PathSummary. Returns null if PathSummary is not enabled or if the
   * path cannot be retrieved.
   * 
   * For value nodes (STRING_VALUE, BOOLEAN_VALUE, NUMBER_VALUE, NULL_VALUE), the path is obtained
   * from the parent OBJECT_KEY node since value nodes don't have their own path.
   *
   * @param rtx the read-only transaction positioned at the node
   * @param revisionNumber the revision number
   * @return the path string, or null if unavailable
   */
  private @Nullable String getNodePath(JsonNodeReadOnlyTrx rtx, int revisionNumber, boolean includeParentPathForValues,
      ArrayPositionCache arrayPositions) {
    if (!resourceSession.getResourceConfig().withPathSummary) {
      return null;
    }

    final long originalNodeKey = rtx.getNodeKey();
    final long nullNodeKey = Fixed.NULL_NODE_KEY.getStandardProperty();
    long pathNodeKey = rtx.getPathNodeKey();

    // OBJECT_KEY and ARRAY nodes have pathNodeKeys
    // OBJECT nodes and value nodes (STRING_VALUE, BOOLEAN_VALUE, etc.) have pathNodeKey ==
    // NULL_NODE_KEY (-1)
    if (pathNodeKey == nullNodeKey && rtx.hasParent()) {
      final NodeKind kind = rtx.getKind();
      final NodeKind parentKind = rtx.getParentKind();
      // iter#32 P2: OBJECT_NAMED_ARRAY plays the OBJECT_KEY+ARRAY role under fusion; every
      // child path resolution that previously bottomed out on ARRAY must accept the fused kind
      // too. OBJECT_NAMED_OBJECT plays the OBJECT_KEY role for the OBJECT_KEY-parent fallback.
      final boolean parentIsArrayLike = parentKind == NodeKind.ARRAY || parentKind == NodeKind.OBJECT_NAMED_ARRAY;
      final boolean parentIsObjectKeyLike = parentKind == NodeKind.OBJECT_NAMED_OBJECT;

      // For structural nodes (OBJECT, ARRAY) in arrays, get path from parent array
      // This gives paths like /foo/[0], /foo/[1] for array elements
      if ((kind == NodeKind.OBJECT || kind == NodeKind.ARRAY) && parentIsArrayLike) {
        rtx.moveToParent();
        pathNodeKey = rtx.getPathNodeKey();
        rtx.moveTo(originalNodeKey);
      }
      // For value nodes in arrays, get path from parent array
      else if (parentIsArrayLike) {
        rtx.moveToParent();
        pathNodeKey = rtx.getPathNodeKey();
        rtx.moveTo(originalNodeKey);
      }
      // For value nodes under OBJECT_KEY, include parent path
      else if (includeParentPathForValues && parentIsObjectKeyLike) {
        rtx.moveToParent();
        pathNodeKey = rtx.getPathNodeKey();
        rtx.moveTo(originalNodeKey);
      }
    }

    // iter#32 P2: OBJECT_NAMED_ARRAY's own pathNodeKey points at the synthetic
    // `__array__/ARRAY` layer added so child paths nest correctly. The field-level path of the
    // record itself (the value for diff `path` reporting) is the OBJECT_KEY parent — walk one
    // level up the path summary so the reported path stops at the field name.
    final boolean cursorOnFusedNamedArray = rtx.getKind() == NodeKind.OBJECT_NAMED_ARRAY;

    // If still no pathNodeKey, return null (no path)
    if (pathNodeKey == nullNodeKey) {
      return null;
    }

    if (rtx instanceof final JsonNodeTrx writer) {
      final PathSummaryReader pathReader = writer.getPathSummary();
      final long savedPathKey = pathReader.getNodeKey();
      try {
        return pathFromSummary(rtx, pathReader, pathNodeKey, cursorOnFusedNamedArray, arrayPositions);
      } finally {
        pathReader.moveTo(savedPathKey);
      }
    }
    try {
      return pathFromSummary(rtx, arrayPositions.pathSummary(resourceSession, revisionNumber), pathNodeKey,
          cursorOnFusedNamedArray, arrayPositions);
    } catch (final IllegalStateException e) {
      if (SirixCorruptionException.causeOf(e) != null) {
        throw e; // an unreadable path is not an absent one (FMT-248)
      }
      // Resource may have been closed during concurrent operations or cleanup.
      return null;
    }
  }

  private @Nullable String pathFromSummary(final JsonNodeReadOnlyTrx rtx, final PathSummaryReader pathReader,
      final long pathNodeKey, final boolean cursorOnFusedNamedArray, final ArrayPositionCache arrayPositions) {
    long effectivePathNodeKey = pathNodeKey;
    if (cursorOnFusedNamedArray) {
      if (pathReader.moveTo(pathNodeKey)) {
        final var arrayPathNode = pathReader.getPathNode();
        if (arrayPathNode != null) {
          final long parentKey = arrayPathNode.getParentKey();
          if (parentKey >= 0 && parentKey != Fixed.DOCUMENT_NODE_KEY.getStandardProperty()) {
            effectivePathNodeKey = parentKey;
          }
        }
      }
    }
    if (!pathReader.moveTo(effectivePathNodeKey)) {
      return null;
    }

    final var pathNode = pathReader.getPathNode();
    if (pathNode == null) {
      return null;
    }

    final Path<QNm> path = pathReader.getPath();
    if (path == null) {
      return null;
    }

    // Resolve array positions like sdb:path() does
    return resolveArrayPositions(rtx, path, arrayPositions);
  }

  /**
   * Resolve array indices in the path to concrete positions. Converts "/arr/[]" to "/arr/[3]" based
   * on actual sibling position.
   *
   * @param rtx the transaction positioned at the node
   * @param path the path with unresolved array indices
   * @return the path with resolved array indices
   */
  private String resolveArrayPositions(JsonNodeReadOnlyTrx rtx, Path<QNm> path, ArrayPositionCache arrayPositions) {
    final String pathString = path.toString();

    if (!pathString.contains("[]")) {
      return pathString;
    }

    // We need to walk up the tree to resolve array positions
    final var steps = path.steps();
    final var positions = new IntArrayList();

    // Save current position
    final long originalNodeKey = rtx.getNodeKey();

    try {
      int step = steps.size() - 1;
      for (; step >= 0; step--) {
        final boolean arrayStep = steps.get(step).getAxis() == Path.Axis.CHILD_ARRAY;
        final long childNodeKey = rtx.getNodeKey();
        // A level the revision names but does not hold leaves the cursor where it is. Counting
        // there would take the number from the level the cursor never left.
        if (!rtx.moveToParent()) {
          break;
        }
        if (!arrayStep) {
          continue;
        }
        // For CHILD_ARRAY steps, we need to get the position of the node within the array.
        // If the node we reached is the array, we came from the array element itself.
        // If not, we were deeper inside the structure and the node we reached is the element.
        // iter#32 P2: OBJECT_NAMED_ARRAY is the fused OBJECT_KEY+ARRAY — treat it identically.
        final NodeKind pKind = rtx.getKind();
        if (pKind == NodeKind.ARRAY || pKind == NodeKind.OBJECT_NAMED_ARRAY) {
          rtx.moveTo(childNodeKey);
          positions.add(arrayPositions.positionOf(rtx));
          rtx.moveToParent();
        } else {
          positions.add(arrayPositions.positionOf(rtx));
        }
      }
      for (; step >= 0; step--) {
        if (steps.get(step).getAxis() == Path.Axis.CHILD_ARRAY) {
          positions.add(ArrayPositionCache.UNCOUNTABLE_POSITION);
        }
      }

      var result = pathString;
      for (int index = positions.size() - 1; index >= 0; index--) {
        final int pos = positions.getInt(index);
        if (pos == -1) {
          // Keep as [] for arrays that are direct children of object keys
          continue;
        }
        result = result.replaceFirst("/\\[]", "/[" + pos + "]");
      }

      // A position that could not be counted holds its place until the steps behind it are resolved.
      result = result.replace("/[" + ArrayPositionCache.UNCOUNTABLE_POSITION + "]", "/[]");

      return result;
    } finally {
      // Restore original position
      rtx.moveTo(originalNodeKey);
    }
  }

  /**
   * Add path to a diff JSON object if PathSummary is available.
   *
   * @param json the JSON object to add the path to
   * @param rtx the transaction positioned at the node
   * @param revisionNumber the revision number
   * @param includeParentPath whether to include parent path for value nodes (used for REPLACE
   *        operations)
   */
  private void addPathIfAvailable(JsonObject json, JsonNodeReadOnlyTrx rtx, int revisionNumber,
      boolean includeParentPath, ArrayPositionCache arrayPositions) {
    final String path = getNodePath(rtx, revisionNumber, includeParentPath, arrayPositions);
    if (path != null) {
      json.addProperty("path", path);
    }
  }

  /**
   * Memoizes the sibling ordinals a single read-only revision hands out, so the left walk that
   * determines one of them never repeats a step another tuple already paid for.
   *
   * <p>
   * A lookup walks left from the node until it reaches an already-known sibling or the array's first
   * child, then unwinds and assigns every ordinal it passed. A single lookup therefore costs at most
   * the steps its own index needs, and the total over all tuples of one array is bounded by the
   * number of distinct siblings walked plus one step per lookup - linear, not quadratic. Nothing is
   * pre-sized, nothing is allocated until a position is actually resolved, and nothing beyond the
   * walked prefix is stored, so both time and memory follow the largest index actually asked for
   * rather than the array's length.
   *
   * <p>
   * Node keys are unique within a revision, so one key has one ordinal; each fallback cache belongs
   * to one serialization call or {@link OperationSerializer} and is shared across its tuples. The new
   * revision may also borrow valid ingest positions for a sidecar call, avoiding the walk and
   * fallback allocation entirely.
   */
  private static final class ArrayPositionCache implements AutoCloseable {

    /** Lazily opened once for this revision and closed at the serialization boundary. */
    private @Nullable PathSummaryReader pathSummary;

    private PathSummaryReader pathSummary(final JsonResourceSession session, final int revision) {
      PathSummaryReader reader = pathSummary;
      if (reader == null) {
        reader = session.openPathSummary(revision);
        pathSummary = reader;
      }
      return reader;
    }

    @Override
    public void close() {
      if (pathSummary != null) {
        pathSummary.close();
        pathSummary = null;
      }
    }

    /** Neither a valid ordinal nor a cached one: {@code Long2IntOpenHashMap}'s miss value. */
    private static final int UNKNOWN_POSITION = -1;

    /**
     * An element behind one that the revision names but does not hold, so that it cannot be counted.
     */
    private static final int UNCOUNTABLE_POSITION = -2;

    /**
     * Allocated by the first lookup that reaches the walk. A serialization that resolves no array
     * position - no path summary, or no emitted path with an array step - allocates no backing storage
     * at all.
     */
    private @Nullable Long2IntOpenHashMap positionsByNodeKey;

    /** Read-only, commit-scoped hints; the fallback cache never modifies the ingest map. */
    private final @Nullable Long2IntMap knownPositions;

    private ArrayPositionCache(final @Nullable Long2IntMap knownPositions) {
      this.knownPositions = knownPositions;
    }

    /** Reused across lookups; holds the keys of one walk, nearest sibling last. */
    private final LongArrayList walkedNodeKeys = new LongArrayList();

    private int positionOf(final JsonNodeReadOnlyTrx rtx) {
      // iter#32 P2: OBJECT_NAMED_OBJECT plays the OBJECT_KEY role under fusion. An ARRAY whose
      // parent is the fused OBJECT_KEY-equivalent has no sibling index either.
      final NodeKind parentKind = rtx.getParentKind();
      if (parentKind == NodeKind.OBJECT_NAMED_OBJECT && rtx.isArray()) {
        return -1;
      }

      final long originalNodeKey = rtx.getNodeKey();
      Long2IntOpenHashMap positions = positionsByNodeKey;
      if (knownPositions != null) {
        final int knownPosition = knownPositions.getOrDefault(originalNodeKey, UNKNOWN_POSITION);
        if (knownPosition >= 0) {
          return knownPosition;
        }
      }
      if (positions == null) {
        positions = new Long2IntOpenHashMap();
        positions.defaultReturnValue(UNKNOWN_POSITION);
        positionsByNodeKey = positions;
      } else {
        final int cachedPosition = positions.get(originalNodeKey);
        if (cachedPosition != UNKNOWN_POSITION) {
          return cachedPosition;
        }
      }

      walkedNodeKeys.clear();
      try {
        long anchorNodeKey = originalNodeKey;
        int anchorPosition = UNKNOWN_POSITION;
        while (rtx.hasLeftSibling()) {
          walkedNodeKeys.add(anchorNodeKey);
          if (!rtx.moveToLeftSibling()) {
            return markUncountable(positions);
          }
          anchorNodeKey = rtx.getNodeKey();
          anchorPosition = positions.get(anchorNodeKey);
          if (anchorPosition == UNKNOWN_POSITION && knownPositions != null) {
            anchorPosition = knownPositions.getOrDefault(anchorNodeKey, UNKNOWN_POSITION);
          }
          if (anchorPosition == UNCOUNTABLE_POSITION) {
            return markUncountable(positions);
          }
          if (anchorPosition >= 0) {
            break;
          }
        }

        if (anchorPosition == UNKNOWN_POSITION) {
          anchorPosition = 0;
          positions.put(anchorNodeKey, anchorPosition);
        }

        int position = anchorPosition;
        for (int index = walkedNodeKeys.size() - 1; index >= 0; index--) {
          positions.put(walkedNodeKeys.getLong(index), ++position);
        }
        return position;
      } finally {
        rtx.moveTo(originalNodeKey);
      }
    }

    /** Remember the outcome for the whole walk, so that a later lookup does not repeat it. */
    private int markUncountable(final Long2IntOpenHashMap positions) {
      for (int index = walkedNodeKeys.size() - 1; index >= 0; index--) {
        positions.put(walkedNodeKeys.getLong(index), UNCOUNTABLE_POSITION);
      }
      return UNCOUNTABLE_POSITION;
    }
  }
}
