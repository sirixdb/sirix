/*
 * Copyright (c) 2011, University of Konstanz, Distributed Systems Group All rights reserved.
 * <p>
 * Redistribution and use in source and binary forms, with or without modification, are permitted
 * provided that the following conditions are met: * Redistributions of source code must retain the
 * above copyright notice, this list of conditions and the following disclaimer. * Redistributions
 * in binary form must reproduce the above copyright notice, this list of conditions and the
 * following disclaimer in the documentation and/or other materials provided with the distribution.
 * * Neither the name of the University of Konstanz nor the names of its contributors may be used to
 * endorse or promote products derived from this software without specific prior written permission.
 * <p>
 * THIS SOFTWARE IS PROVIDED BY THE COPYRIGHT HOLDERS AND CONTRIBUTORS "AS IS" AND ANY EXPRESS OR
 * IMPLIED WARRANTIES, INCLUDING, BUT NOT LIMITED TO, THE IMPLIED WARRANTIES OF MERCHANTABILITY AND
 * FITNESS FOR A PARTICULAR PURPOSE ARE DISCLAIMED. IN NO EVENT SHALL <COPYRIGHT HOLDER> BE LIABLE
 * FOR ANY DIRECT, INDIRECT, INCIDENTAL, SPECIAL, EXEMPLARY, OR CONSEQUENTIAL DAMAGES (INCLUDING,
 * BUT NOT LIMITED TO, PROCUREMENT OF SUBSTITUTE GOODS OR SERVICES; LOSS OF USE, DATA, OR PROFITS;
 * OR BUSINESS INTERRUPTION) HOWEVER CAUSED AND ON ANY THEORY OF LIABILITY, WHETHER IN CONTRACT,
 * STRICT LIABILITY, OR TORT (INCLUDING NEGLIGENCE OR OTHERWISE) ARISING IN ANY WAY OUT OF THE USE
 * OF THIS SOFTWARE, EVEN IF ADVISED OF THE POSSIBILITY OF SUCH DAMAGE.
 */

package io.sirix.access.trx.node.json;

import io.sirix.access.trx.node.NodeRevisions;
import io.sirix.cache.PageGuard;
import io.sirix.service.FailedLoad;
import io.sirix.service.json.JsonText;
import io.sirix.utils.ReplayWorkDiagnostics;
import io.sirix.utils.Utf8;
import com.fasterxml.jackson.core.JsonParser;
import com.google.gson.stream.JsonReader;
import com.google.gson.stream.JsonToken;
import io.brackit.query.atomic.QNm;
import io.brackit.query.atomic.Str;
import io.brackit.query.jdm.Item;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.AbstractNodeHashing;
import io.sirix.access.trx.node.AbstractNodeReadOnlyTrx;
import io.sirix.access.trx.node.AbstractNodeTrxImpl;
import io.sirix.access.trx.node.AfterCommitState;
import io.sirix.access.trx.node.ImportedCommit;
import io.sirix.access.trx.node.IndexController;
import io.sirix.access.trx.node.InternalResourceSession;
import io.sirix.access.trx.node.RecordToRevisionsIndex;
import io.sirix.access.trx.node.json.objectvalue.ArrayValue;
import io.sirix.access.trx.node.json.objectvalue.BooleanValue;
import io.sirix.access.trx.node.json.objectvalue.ByteStringValue;
import io.sirix.access.trx.node.json.objectvalue.NullValue;
import io.sirix.access.trx.node.json.objectvalue.NumberValue;
import io.sirix.access.trx.node.json.objectvalue.ObjectRecordValue;
import io.sirix.access.trx.node.json.objectvalue.ObjectValue;
import io.sirix.access.trx.node.json.objectvalue.PrimitiveNumberValue;
import io.sirix.access.trx.node.json.objectvalue.StringValue;
import io.sirix.api.StorageEngineWriter;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.api.Axis;
import io.sirix.axis.DescendantAxis;
import io.sirix.axis.IncludeSelf;
import io.sirix.axis.PostOrderAxis;
import io.sirix.diff.DiffDepth;
import io.sirix.diff.DiffFactory;
import io.sirix.diff.DiffTuple;
import io.sirix.diff.JsonDiffSerializer;
import io.sirix.diff.JsonDiffSidecar;
import io.sirix.exception.SirixException;
import io.sirix.exception.SirixIOException;
import io.sirix.exception.SirixUsageException;
import io.sirix.index.IndexDef;
import io.sirix.index.IndexType;
import io.sirix.index.name.NameHash;
import io.sirix.index.path.summary.PathStatsAccumulator;
import io.sirix.index.path.summary.PathSummaryWriter;
import io.sirix.index.path.summary.PathSummaryWriter.OPType;
import io.sirix.node.Bytes;
import io.sirix.node.BytesOut;
import io.sirix.node.NodeKind;
import io.sirix.node.SirixDeweyID;
import io.sirix.node.immutable.json.ImmutableNumberNode;
import io.sirix.node.interfaces.BooleanValueNode;
import io.sirix.node.interfaces.DataRecord;
import io.sirix.node.interfaces.NameNode;
import io.sirix.node.interfaces.Node;
import io.sirix.node.interfaces.NumericValueNode;
import io.sirix.node.interfaces.StructNode;
import io.sirix.node.interfaces.ValueNode;
import io.sirix.node.interfaces.immutable.ImmutableJsonNode;
import io.sirix.node.interfaces.immutable.ImmutableNameNode;
import io.sirix.node.interfaces.immutable.ImmutableNode;
import io.sirix.node.json.ArrayNode;
import io.sirix.node.json.BooleanNode;
import io.sirix.node.json.NumberNode;
import io.sirix.node.json.ObjectNamedArrayNode;
import io.sirix.node.json.ObjectNamedBooleanNode;
import io.sirix.node.json.ObjectNamedNullNode;
import io.sirix.node.json.ObjectNamedNumberNode;
import io.sirix.node.json.ObjectNamedObjectNode;
import io.sirix.node.json.ObjectNamedStringNode;
import io.sirix.node.json.ObjectNode;
import io.sirix.page.NamePage;
import io.sirix.service.InsertPosition;
import io.sirix.service.json.shredder.JacksonJsonShredder;
import io.sirix.service.json.shredder.JsonItemShredder;
import io.sirix.service.json.shredder.JsonResourceCopy;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.service.json.shredder.WaitingJsonReader;
import io.sirix.settings.Constants;
import io.sirix.settings.Fixed;
import it.unimi.dsi.fastutil.ints.Int2ObjectRBTreeMap;
import it.unimi.dsi.fastutil.ints.Int2ObjectSortedMap;
import it.unimi.dsi.fastutil.longs.Long2IntOpenHashMap;
import it.unimi.dsi.fastutil.longs.LongOpenHashSet;
import it.unimi.dsi.fastutil.longs.LongSet;
import it.unimi.dsi.fastutil.longs.LongSets;
import it.unimi.dsi.fastutil.objects.Object2ObjectOpenHashMap;
import net.openhft.hashing.LongHashFunction;
import org.jspecify.annotations.Nullable;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.math.BigInteger;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.Objects;
import java.util.function.BiConsumer;
import java.util.function.Supplier;
import io.sirix.service.json.replay.JsonIdentityDelta;
import io.sirix.service.json.replay.JsonReplayPaths;
import io.sirix.service.json.replay.JsonDetachedSideState;
import io.sirix.service.json.replay.JsonReplayManifest;
import io.sirix.service.json.replay.JsonReplayRecord;
import io.sirix.service.json.replay.JsonReplaySideState;
import io.sirix.service.json.replay.JsonRevisionStream;
import io.sirix.service.json.replay.JsonSourceSideState;
import io.sirix.index.projection.ProjectionIndexChangeListener;
import io.sirix.index.path.summary.MemberLookup;
import io.sirix.index.path.summary.PathNode;
import io.sirix.index.interval.json.JsonValidTimeIndexListener;
import io.sirix.service.json.replay.JsonReplayTransitionValidator;
import java.util.concurrent.ThreadFactory;
import io.sirix.access.trx.node.TransactionExecutionLock;
import io.sirix.service.json.JsonNumber;

import static java.util.Objects.requireNonNull;

/**
 * <p>
 * Single-threaded instance of only read/write-transaction per resource, thus it is not thread-safe.
 * </p>
 *
 * <p>
 * If auto-commit is enabled, that is a scheduled commit(), all access to public methods is
 * synchronized, such that a commit() and another method doesn't interfere, which could produce
 * severe inconsistencies.
 * </p>
 *
 * <p>
 * All methods throw {@link NullPointerException}s in case of null values for reference parameters.
 * </p>
 *
 * @author Johannes Lichtenberger, University of Konstanz
 */
// java:S6539: the write transaction is the one place where the JSON editing API meets the hashing,
// counting,
// index and diff collaborators, and splitting it is a refactoring of its own, not part of a hashing
// change
@SuppressWarnings({"resource", "java:S6539"})
final class JsonNodeTrxImpl extends
    AbstractNodeTrxImpl<JsonNodeReadOnlyTrx, JsonNodeTrx, JsonNodeFactory, ImmutableNode, InternalJsonNodeReadOnlyTrx>
    implements InternalJsonNodeTrx, ForwardingJsonNodeReadOnlyTrx {

  private final BytesOut<?> bytes = Bytes.elasticOffHeapByteBuffer();

  /**
   * A factory that creates new {@link StorageEngineWriter} instances.
   */
  private final String databaseName;

  /**
   * Ordinals learned inline while a shredder appends. Never persisted: structural edits discard the
   * whole map in O(1), and commit/rollback/revert release its backing storage.
   */
  private @Nullable Long2IntOpenHashMap ingestArrayPositions;

  /** Whether the resource configuration can produce and consume ingest ordinals at all. */
  private final boolean ingestArrayPositionsConfigured;

  /**
   * Whether the configuration and write revision permit collecting ingest ordinals. The bootstrap
   * write revision is excluded; later epochs may collect hints even when a bulk baseline or revert
   * suppresses sidecar publication. Serialization and writer replacement release those hints.
   */
  private boolean captureIngestArrayPositions;

  /**
   * Json DeweyID manager.
   */
  private final JsonDeweyIDManager deweyIDManager;

  /**
   * Determines if text values should be compressed or not.
   */
  private final boolean useTextCompression;

  /**
   * The hash function to use to hash node contents.
   */
  private final LongHashFunction hashFunction;

  /**
   * Flag to decide whether to store child count.
   */
  private final boolean storeChildCount;

  /**
   * Flag to decide if to store the full node history or not.
   */
  private final boolean storeNodeHistory;

  /**
   * Determines if a value can be replaced, used for replacing an object record.
   */
  private boolean canRemoveValue;

  /** What the caller of the running insert knows about the new member's name. */
  private MemberLookup memberLookup = MemberLookup.NONE;

  /**
   * @return {@code true} when the cursor is positioned on the synthetic primitive-value child of a
   *         fused {@code OBJECT_NAMED_*} record. The concrete class is probed because the narrower
   *         read-only interface does not expose the flag.
   */
  private boolean isFusedSyntheticChildCursor() {
    return nodeReadOnlyTrx instanceof AbstractNodeReadOnlyTrx<?, ?, ?> anrt && anrt.isFusedSyntheticChild();
  }

  /**
   * The revision number before bulk-inserting nodes.
   */
  private int beforeBulkInsertionRevisionNumber = -1;

  private boolean suppressUpdateDiffs;

  /**
   * Insert not allowed exception because of absance of parent in array.
   */
  private static final String INSERT_NOT_ALLOWED_SINCE_PARENT_NOT_IN_AN_ARRAY_NODE =
      "Insert is not allowed if parent node is not an array node!";

  private static final QNm ARRAY_PATH_QNM = new QNm("__array__");
  // A sibling array resolves the SAME __array__ path step as a first-child array: an array's
  // path class is a property of WHERE it sits, not of which insert position created it —
  // [[1],[2]] must put both inner arrays in ONE path class or every path-addressed consumer
  // (summary counts, projections, CAS indexes) silently sees only the first element.

  private static final long UNKNOWN_NOTIFICATION_PATH_NODE_KEY = Long.MIN_VALUE;
  private static final Str STR_TRUE = new Str("true");
  private static final Str STR_FALSE = new Str("false");

  /** Interns object-key names without the per-entry nodes used by {@link java.util.HashMap}. */
  private final ObjectNameQNmCache nameToQNm = new ObjectNameQNmCache();

  /**
   * Transaction-local, bounded cache of validated immutable {@link QNm}s used by object-key writes
   * and path-summary lookups.
   *
   * <p>
   * The cache deliberately remains valid across commits: a {@code QNm} depends only on the JSON field
   * name, not on a revision. Bounding both entry count and retained key length prevents a
   * long-running transaction over arbitrary-shaped JSON from retaining an unbounded set of names.
   * Clearing at the entry limit also lets the cache adapt when an ingest changes schema.
   * </p>
   */
  static final class ObjectNameQNmCache {
    static final int MAX_CACHED_NAMES = 4_096;
    static final int MAX_CACHED_NAME_LENGTH = 256;
    private static final int EXPECTED_COMMON_NAMES = 128;

    private final Object2ObjectOpenHashMap<String, QNm> names = new Object2ObjectOpenHashMap<>(EXPECTED_COMMON_NAMES);

    QNm qNmFor(final String name) {
      requireNonNull(name);

      if (name.length() > MAX_CACHED_NAME_LENGTH) {
        Utf8.check(name);
        return new QNm(name);
      }

      final QNm cachedName = names.get(name);
      if (cachedName != null) {
        return cachedName;
      }

      Utf8.check(name);
      if (names.size() >= MAX_CACHED_NAMES) {
        names.clear();
      }

      final QNm newName = new QNm(name);
      names.put(name, newName);
      return newName;
    }

    int size() {
      return names.size();
    }
  }

  /**
   * Constructor.
   *
   * @param databaseName The database name where the transaction operates.
   * @param resourceSession the resource session instance this transaction is bound to
   * @param nodeReadTrx the read-only trx delegate
   * @param pathSummaryWriter writes the path summary
   * @param maxNodeCount maximum number of node modifications before auto commit
   * @param nodeHashing hashes node contents
   * @param nodeFactory to create nodes
   * @param afterCommitState state after committing, keep open or close
   * @param nodeToRevisionsIndex the node to revisions index (when a node has changed)
   * @throws SirixIOException if the reading of the props is failing
   * @throws SirixUsageException if {@code pMaxNodeCount < 0} or {@code pMaxTime < 0}
   */
  JsonNodeTrxImpl(final String databaseName,
      final InternalResourceSession<JsonNodeReadOnlyTrx, JsonNodeTrx> resourceSession,
      final InternalJsonNodeReadOnlyTrx nodeReadTrx,
      @Nullable final PathSummaryWriter<JsonNodeReadOnlyTrx> pathSummaryWriter, final int maxNodeCount,
      final TransactionExecutionLock transactionLock, final Duration afterCommitDelay,
      final JsonNodeHashing nodeHashing, final JsonNodeFactory nodeFactory, final AfterCommitState afterCommitState,
      final RecordToRevisionsIndex nodeToRevisionsIndex) {
    super(new JsonNodeTrxThreadFactory(), resourceSession.getResourceConfig().hashType, nodeReadTrx, nodeReadTrx,
        resourceSession, afterCommitState, nodeHashing, pathSummaryWriter, nodeFactory, nodeToRevisionsIndex,
        transactionLock, afterCommitDelay, maxNodeCount);
    this.databaseName = requireNonNull(databaseName);

    hashFunction = resourceSession.getResourceConfig().nodeHashFunction;
    storeChildCount = resourceSession.getResourceConfig().storeChildCount();
    ingestArrayPositionsConfigured =
        storeChildCount && buildPathSummary && resourceSession.getResourceConfig().storeDiffs();
    refreshIngestArrayPositionCapture();

    useTextCompression = resourceSession.getResourceConfig().useTextCompression;

    deweyIDManager = new JsonDeweyIDManager(this);
    storeNodeHistory = resourceSession.getResourceConfig().storeNodeHistory();

    // Register index listeners for any existing indexes.
    // This is critical for subsequent write transactions to update indexes on node modifications.
    // The write-side index controller is cached and reused across transactions, so first drop any
    // listeners bound to a previous (now-closed) transaction before rebinding this one's — else a
    // stale listener fires against a closed storage engine ("Transaction is already closed!").
    indexController.clearChangeListeners();
    final var existingIndexDefs = indexController.getIndexes().getIndexDefs();
    if (!existingIndexDefs.isEmpty()) {
      indexController.createIndexListeners(existingIndexDefs, this);
    }

    // NOTE: valid-time indexing is handled by the store layers (JSONiq jn:store/jn:load and the
    // REST create handler), which create the persistent interval index PLUS the two xs:dateTime
    // CAS indexes over the valid-time fields via the shared io.sirix.query.json.ValidTimeIndexes
    // recipe. A former bootstrap hook here registered two CAS index definitions directly, but they
    // were never serialized at commit (the definitions were added to a controller instance that is
    // not the one persisted) — the hook was replaced by the store-layer creation rather than
    // revived here.

    // Wire write singleton binder for zero-allocation write path.
    if (nodeFactory instanceof JsonNodeFactoryImpl factoryImpl) {
      wireWriteSingletonBinder(factoryImpl, storageEngineWriter);
    }
  }

  @Override
  public JsonNodeTrx insertSubtreeAsFirstChild(final JsonReader reader, Commit commit, CheckParentNode checkParentNode,
      SkipRootToken skipRootToken) {
    return insertSubtree(reader, InsertPosition.AS_FIRST_CHILD, commit, checkParentNode, skipRootToken);
  }

  @Override
  public JsonNodeTrx insertSubtreeAsLastChild(final JsonReader reader, Commit commit, CheckParentNode checkParentNode,
      SkipRootToken skipRootToken) {
    return insertSubtree(reader, InsertPosition.AS_LAST_CHILD, commit, checkParentNode, skipRootToken);
  }

  @Override
  public JsonNodeTrx insertSubtreeAsLeftSibling(final JsonReader reader, Commit commit, CheckParentNode checkParentNode,
      SkipRootToken skipRootToken) {
    return insertSubtree(reader, InsertPosition.AS_LEFT_SIBLING, commit, checkParentNode, skipRootToken);
  }

  @Override
  public JsonNodeTrx insertSubtreeAsRightSibling(final JsonReader reader, Commit commit,
      CheckParentNode checkParentNode, SkipRootToken skipRootToken) {
    return insertSubtree(reader, InsertPosition.AS_RIGHT_SIBLING, commit, checkParentNode, skipRootToken);
  }

  private JsonNodeTrx insertSubtree(final JsonReader reader, final InsertPosition insertionPosition,
      final Commit commit, final CheckParentNode checkParentNode, final SkipRootToken doSkipRootJsonToken) {
    requireNonNull(reader);
    if (reader instanceof final WaitingJsonReader waiting) {
      waiting.loadInto(this);
    }

    return insertSubtreeInternal(insertionPosition, commit, checkParentNode, doSkipRootJsonToken, () -> {
      final var peekedJsonToken = JsonText.strict(reader).peek();
      return switch (peekedJsonToken) {
        case BEGIN_OBJECT -> new InputShape(true, false);
        case BEGIN_ARRAY -> new InputShape(false, true);
        case STRING, NUMBER, BOOLEAN, NULL -> shapeOfSingleValue(insertionPosition, doSkipRootJsonToken);
        default -> throw noValueToInsert();
      };
    }, (skipToken, position) -> {
      final var shredderBuilder = new JsonShredder.Builder(this, reader, position);
      if (skipToken == SkipRootToken.YES) {
        shredderBuilder.skipRootJsonToken();
      }
      shredderBuilder.build().call();
    });
  }

  // ==================== LDJSON Methods ====================

  @Override
  public LdjsonResult insertLdjsonAsFirstChild(final JsonParser parser, final Commit commit) {
    return insertLdjson(parser, InsertPosition.AS_FIRST_CHILD, commit);
  }

  @Override
  public LdjsonResult insertLdjsonAsLastChild(final JsonParser parser, final Commit commit) {
    return insertLdjson(parser, InsertPosition.AS_LAST_CHILD, commit);
  }

  private LdjsonResult insertLdjson(final JsonParser parser, final InsertPosition insertionPosition,
      final Commit commit) {
    requireNonNull(parser);
    final var resultHolder = new LdjsonResult[1];

    insertSubtreeInternal(insertionPosition, commit, CheckParentNode.NO, SkipRootToken.NO, () -> {
      // LDJSON wrapper is an array
      return new InputShape(false, true);
    }, (skipToken, position) -> {
      final var shredderBuilder = new JacksonJsonShredder.Builder(this, parser, position);
      shredderBuilder.ldjsonMode();
      final var shredder = shredderBuilder.build();
      shredder.call();
      resultHolder[0] = new LdjsonResult(shredder.getDocumentCount(), shredder.getLdjsonArrayKey());
    });

    return resultHolder[0];
  }

  // ==================== Jackson JsonParser Methods ====================

  @Override
  public JsonNodeTrx insertSubtreeAsFirstChild(final JsonParser parser, Commit commit, CheckParentNode checkParentNode,
      SkipRootToken skipRootToken) {
    return insertSubtree(parser, InsertPosition.AS_FIRST_CHILD, commit, checkParentNode, skipRootToken);
  }

  @Override
  public JsonNodeTrx insertSubtreeAsLastChild(final JsonParser parser, Commit commit, CheckParentNode checkParentNode,
      SkipRootToken skipRootToken) {
    return insertSubtree(parser, InsertPosition.AS_LAST_CHILD, commit, checkParentNode, skipRootToken);
  }

  @Override
  public JsonNodeTrx insertSubtreeAsLeftSibling(final JsonParser parser, Commit commit, CheckParentNode checkParentNode,
      SkipRootToken skipRootToken) {
    return insertSubtree(parser, InsertPosition.AS_LEFT_SIBLING, commit, checkParentNode, skipRootToken);
  }

  @Override
  public JsonNodeTrx insertSubtreeAsRightSibling(final JsonParser parser, Commit commit,
      CheckParentNode checkParentNode, SkipRootToken skipRootToken) {
    return insertSubtree(parser, InsertPosition.AS_RIGHT_SIBLING, commit, checkParentNode, skipRootToken);
  }

  private JsonNodeTrx insertSubtree(final JsonParser parser, final InsertPosition insertionPosition,
      final Commit commit, final CheckParentNode checkParentNode, final SkipRootToken doSkipRootJsonToken) {
    requireNonNull(parser);
    final var tokenHolder = new com.fasterxml.jackson.core.JsonToken[1];

    return insertSubtreeInternal(insertionPosition, commit, checkParentNode, doSkipRootJsonToken, () -> {
      final com.fasterxml.jackson.core.JsonToken firstToken = parser.nextToken();
      tokenHolder[0] = firstToken;
      return switch (firstToken) {
        case START_OBJECT -> new InputShape(true, false);
        case START_ARRAY -> new InputShape(false, true);
        case VALUE_STRING, VALUE_NUMBER_INT, VALUE_NUMBER_FLOAT, VALUE_TRUE, VALUE_FALSE, VALUE_NULL ->
          shapeOfSingleValue(insertionPosition, doSkipRootJsonToken);
        case null, default -> throw noValueToInsert();
      };
    }, (skipToken, position) -> {
      final var shredderBuilder = new JacksonJsonShredder.Builder(this, parser, position);
      shredderBuilder.firstToken(tokenHolder[0]);
      if (skipToken == SkipRootToken.YES) {
        shredderBuilder.skipRootJsonToken();
      }
      shredderBuilder.build().call();
    });
  }

  @Override
  public JsonNodeTrx insertSubtreeAsFirstChild(final Item item, Commit commit, CheckParentNode checkParentNode,
      SkipRootToken skipRootToken) {
    return insertSubtree(item, InsertPosition.AS_FIRST_CHILD, commit, checkParentNode, skipRootToken);
  }

  @Override
  public JsonNodeTrx insertSubtreeAsLastChild(final Item item, Commit commit, CheckParentNode checkParentNode,
      SkipRootToken skipRootToken) {
    return insertSubtree(item, InsertPosition.AS_LAST_CHILD, commit, checkParentNode, skipRootToken);
  }

  @Override
  public JsonNodeTrx insertSubtreeAsLeftSibling(final Item item, Commit commit, CheckParentNode checkParentNode,
      SkipRootToken skipRootToken) {
    return insertSubtree(item, InsertPosition.AS_LEFT_SIBLING, commit, checkParentNode, skipRootToken);
  }

  @Override
  public JsonNodeTrx insertSubtreeAsRightSibling(final Item item, Commit commit, CheckParentNode checkParentNode,
      SkipRootToken skipRootToken) {
    return insertSubtree(item, InsertPosition.AS_RIGHT_SIBLING, commit, checkParentNode, skipRootToken);
  }

  private JsonNodeTrx insertSubtree(final Item item, final InsertPosition insertionPosition, final Commit commit,
      final CheckParentNode checkParentNode, final SkipRootToken doSkipRootToken) {
    requireNonNull(item);

    return insertSubtreeInternal(insertionPosition, commit, checkParentNode, doSkipRootToken, () -> {
      if (!item.itemType().isObject() && !item.itemType().isArray()) {
        throw noValueToInsert();
      }
      return new InputShape(item.itemType().isObject(), item.itemType().isArray());
    }, (skipToken, position) -> {
      final var shredderBuilder = new JsonItemShredder.Builder(this, item, position);
      if (skipToken == SkipRootToken.YES) {
        shredderBuilder.skipRootJsonToken();
      }
      shredderBuilder.build().call();
    });
  }

  /**
   * Immutable holder for the shape of the input being inserted: object, array or a single value.
   *
   * @param isObject {@code true} if the input starts with an object
   * @param isArray {@code true} if the input starts with an array
   */
  private record InputShape(boolean isObject, boolean isArray) {
  }

  /** A single value is a whole document; a fragment inside of one has to be a container (TXN-922). */
  private InputShape shapeOfSingleValue(final InsertPosition insertionPosition, final SkipRootToken skipRootToken) {
    final boolean isChild =
        insertionPosition == InsertPosition.AS_FIRST_CHILD || insertionPosition == InsertPosition.AS_LAST_CHILD;
    if (!isChild || skipRootToken == SkipRootToken.YES || getKind() != NodeKind.JSON_DOCUMENT) {
      throw noValueToInsert();
    }
    return new InputShape(false, false);
  }

  private static SirixUsageException noValueToInsert() {
    return new SirixUsageException("JSON to insert must begin with an array or object.");
  }

  /**
   * Functional interface for validating the input source and determining its shape. May throw checked
   * exceptions (e.g. {@link IOException} from Gson/Jackson peek/nextToken).
   */
  @FunctionalInterface
  private interface InputValidator {
    InputShape validate() throws Exception;
  }

  /**
   * Functional interface for constructing and executing the appropriate shredder. May throw checked
   * exceptions (e.g. {@link IOException} from shredder I/O).
   */
  @FunctionalInterface
  private interface ShredderExecutor {
    void execute(SkipRootToken skipRootToken, InsertPosition insertionPosition) throws Exception;
  }

  /**
   * Common implementation for all {@code insertSubtree} overloads. Validates position constraints,
   * sets up bulk-insert state, delegates to the shredder, then adapts hashes and commits.
   *
   * @param insertionPosition where to insert relative to the current node
   * @param commit whether to commit implicitly after insertion
   * @param checkParentNode whether to validate the parent node type for sibling insertions
   * @param doSkipRootToken whether to skip the root JSON token of the input
   * @param inputValidator validates the input and returns its shape (object vs array)
   * @param shredderExecutor constructs and runs the appropriate shredder
   * @return this transaction for fluent chaining
   */
  private JsonNodeTrx insertSubtreeInternal(final InsertPosition insertionPosition, final Commit commit,
      final CheckParentNode checkParentNode, final SkipRootToken doSkipRootToken, final InputValidator inputValidator,
      final ShredderExecutor shredderExecutor) {
    nodeReadOnlyTrx.assertNotClosed();
    assert insertionPosition != null;

    runLocked(() -> {
      boolean mutationStarted = false;
      try {
        assertRunning();
        requireNodeAtCursor();

        final InputShape inputShape = inputValidator.validate();
        final SkipRootToken skipRootJsonToken =
            validateSubtreePosition(insertionPosition, checkParentNode, doSkipRootToken, inputShape);

        checkAccessAndCommit();
        final boolean storeDiffs = resourceSession.getResourceConfig().storeDiffs();
        recordBulkInsertionBaseRevision(storeDiffs);
        // Maintained per insert where a revision can be published before the deferred repair below
        // would run, even when that repair was explicitly requested (see maintainsPerInsert()).
        final boolean perInsertHashAdaptation = maintainsPerInsert();
        final long oldFrontier = getMaxNodeKey();
        final JsonHashingMutation bulkHashes = ((JsonNodeHashing) nodeHashing).mutation();
        final boolean repairHashes = !perInsertHashAdaptation && bulkHashes.begin();
        // Without hashes the imported records are counted in one pass after the shredder.
        final boolean repairForest = repairHashes || (!perInsertHashAdaptation && countMaintenance.isEnabled());
        if (repairHashes) {
          bulkHashes.capturePath(getNodeKey());
          captureRightNeighbourPath(bulkHashes, insertionPosition);
        }
        mutationStarted = true;
        nodeHashing.setBulkInsert(true);
        if (perInsertHashAdaptation) {
          nodeHashing.setAutoCommit(true);
        }
        final long nodeKey = getNodeKey();
        final long siblingBoundary = (storeDiffs || repairForest) && skipRootJsonToken == SkipRootToken.YES
            ? insertionBoundary(insertionPosition)
            : Fixed.NULL_NODE_KEY.getStandardProperty();

        // The path nodes the import creates report their count deltas together (TXN-901).
        beginCountedOperation();
        try {
          shredderExecutor.execute(skipRootJsonToken, insertionPosition);
        } finally {
          // A close that went first while the input was awaited has freed what the counts are written to
          // (TXN-506).
          if (!isClosed()) {
            endCountedOperation();
          }
        }

        moveToInsertedSubtree(nodeKey, insertionPosition);

        if (storeDiffs) {
          collectBulkInsertDiffs(insertionPosition, skipRootJsonToken, nodeKey, siblingBoundary);
        }

        if (repairForest) {
          repairBulkInsertHashes(bulkHashes, insertionPosition, skipRootJsonToken, oldFrontier, siblingBoundary);
        }

        nodeHashing.setBulkInsert(false);

        if (commit == Commit.IMPLICIT) {
          commit();
        }

      } catch (final IOException e) {
        markBulkInsertFailure(mutationStarted, e);
        throw new UncheckedIOException(e);
      } catch (final RuntimeException | Error e) {
        markBulkInsertFailure(mutationStarted, e);
        throw e;
      } catch (final Exception e) {
        markBulkInsertFailure(mutationStarted, e);
        throw new SirixException(e);
      } finally {
        if (mutationStarted) {
          nodeHashing.setBulkInsert(false);
        }
      }
    });
    return this;
  }

  /**
   * Captures the neighbour an import gives a new left sibling. Only a right neighbour gets one; no
   * own hash covers a right sibling key (TXN-909), so the left neighbour at the other two positions
   * keeps its hash.
   */
  private void captureRightNeighbourPath(final JsonHashingMutation bulkHashes, final InsertPosition insertionPosition) {
    if (insertionPosition == InsertPosition.AS_FIRST_CHILD || insertionPosition == InsertPosition.AS_RIGHT_SIBLING) {
      bulkHashes.capturePath(insertionBoundary(insertionPosition));
    }
  }

  private void recordBulkInsertionBaseRevision(final boolean storeDiffs) {
    if (storeDiffs && beforeBulkInsertionRevisionNumber < 0) {
      beforeBulkInsertionRevisionNumber = nodeReadOnlyTrx.getRevisionNumber() - 1;
    }
  }

  private void moveToInsertedSubtree(final long nodeKey, final InsertPosition insertionPosition) {
    moveTo(nodeKey);
    switch (insertionPosition) {
      case AS_FIRST_CHILD -> moveToFirstChild();
      case AS_LAST_CHILD -> moveToLastChild();
      case AS_LEFT_SIBLING -> moveToLeftSibling();
      case AS_RIGHT_SIBLING -> moveToRightSibling();
    }
  }

  private void markBulkInsertFailure(final boolean mutationStarted, final Throwable cause) {
    if (mutationStarted) {
      markRollbackOnly(cause);
    }
  }

  private long insertionBoundary(final InsertPosition insertionPosition) {
    return switch (insertionPosition) {
      case AS_FIRST_CHILD -> getFirstChildKey();
      case AS_LAST_CHILD -> getLastChildKey();
      case AS_LEFT_SIBLING -> getLeftSiblingKey();
      case AS_RIGHT_SIBLING -> getRightSiblingKey();
    };
  }

  private void repairBulkInsertHashes(final JsonHashingMutation bulkHashes, final InsertPosition insertionPosition,
      final SkipRootToken skipRootJsonToken, final long oldFrontier, final long siblingBoundary) {
    final long selectedRoot = getNodeKey();
    final boolean walkLeft =
        insertionPosition == InsertPosition.AS_LAST_CHILD || insertionPosition == InsertPosition.AS_LEFT_SIBLING;
    if (selectedRoot > oldFrontier) {
      final boolean countsOnly = countMaintenance.isEnabled();
      final long parentKey = getParentKey();
      final Runnable containerStored = this::flushChangedPagesIfDue;
      long counted = 0;
      do {
        if (countsOnly) {
          counted += storeImportedSubtreeCounts();
        } else {
          bulkHashes.addNewSubtree(getNodeKey(), containerStored);
        }
        if (skipRootJsonToken != SkipRootToken.YES) {
          break;
        }
      } while ((walkLeft
          ? moveToLeftSibling()
          : moveToRightSibling()) && getNodeKey() != siblingBoundary);
      if (countsOnly) {
        countMaintenance.add(storageEngineWriter, parentKey, counted);
      } else {
        bulkHashes.finish();
      }
    }
    moveTo(selectedRoot);
  }

  private SkipRootToken validateSubtreePosition(final InsertPosition insertionPosition,
      final CheckParentNode checkParentNode, final SkipRootToken skipRootToken, final InputShape inputShape) {
    final NodeKind nodeKind = getKind();
    return switch (insertionPosition) {
      case AS_FIRST_CHILD, AS_LAST_CHILD -> validateSubtreeChildPosition(nodeKind, skipRootToken, inputShape);
      case AS_LEFT_SIBLING, AS_RIGHT_SIBLING -> {
        if (checkParentNode == CheckParentNode.YES) {
          final NodeKind parentKind = getParentKind();
          if (parentKind != NodeKind.ARRAY && parentKind != NodeKind.OBJECT_NAMED_ARRAY) {
            throw new SirixUsageException("The node has no siblings in an array.");
          }
        }
        yield skipRootToken;
      }
      default -> throw new UnsupportedOperationException();
    };
  }

  private static SkipRootToken validateSubtreeChildPosition(final NodeKind nodeKind, final SkipRootToken skipRootToken,
      final InputShape inputShape) {
    if (nodeKind != NodeKind.JSON_DOCUMENT && nodeKind != NodeKind.ARRAY && nodeKind != NodeKind.OBJECT
        && nodeKind != NodeKind.OBJECT_NAMED_OBJECT && nodeKind != NodeKind.OBJECT_NAMED_ARRAY) {
      throw new SirixUsageException("Inserting a child requires the document root, an array or an object.");
    }
    if (inputShape.isObject()) {
      if (nodeKind == NodeKind.OBJECT || nodeKind == NodeKind.OBJECT_NAMED_OBJECT) {
        return SkipRootToken.YES;
      }
    } else if (inputShape.isArray()) {
      if (nodeKind != NodeKind.ARRAY && nodeKind != NodeKind.JSON_DOCUMENT && nodeKind != NodeKind.OBJECT_NAMED_ARRAY) {
        throw new SirixUsageException("An object takes the members of an object only.");
      }
    }
    return skipRootToken;
  }

  private void collectBulkInsertDiffs(final InsertPosition insertionPosition, final SkipRootToken skipRootToken,
      final long nodeKey, final long siblingBoundary) {
    if (skipRootToken == SkipRootToken.YES) {
      // A skipped input root has no single inserted subtree representing all its children.
      // Record only the new sibling roots, stopping at the pre-existing neighbor.
      final long insertedRoot = getNodeKey();
      final boolean walkLeft =
          insertionPosition == InsertPosition.AS_LAST_CHILD || insertionPosition == InsertPosition.AS_LEFT_SIBLING;
      if (insertedRoot != nodeKey && insertedRoot != siblingBoundary) {
        do {
          adaptUpdateOperationsForInsert(getDeweyID(), getNodeKey());
        } while ((walkLeft
            ? moveToLeftSibling()
            : moveToRightSibling()) && getNodeKey() != siblingBoundary);
        moveTo(insertedRoot);
      }
    } else {
      adaptUpdateOperationsForInsert(getDeweyID(), getNodeKey());
    }
  }

  /**
   * A bare (nameless) object/array can only be inserted under the document root, an array, or a fused
   * OBJECT_NAMED_ARRAY (array role). Under fusion an OBJECT_NAMED_OBJECT's children are its inner
   * object's NAMED fields, so a nameless child is invalid — and the legacy OBJECT_KEY special-casing
   * either force-NULLed both sibling keys (ORPHANING the existing fields — silent data loss +
   * childCount divergence) or chained the fields after the new node (a malformed object). Reject it,
   * like the insertObjectRecordWith* and insertPrimitiveAsChild variants already do.
   */
  private static void rejectBareChildUnderObjectField(final NodeKind kind, final String what) {
    if (kind == NodeKind.OBJECT_NAMED_OBJECT) {
      throw new SirixUsageException("Inserting a bare " + what + " as the child of an object field is not supported. "
          + "Use insertObjectRecordAs*/insertObjectRecordWith* to emit a named (fused) record.");
    }
  }

  @Override
  public JsonNodeTrx insertObjectAsFirstChild() {
    if (lock != null) {
      lock.lock();
    }

    try {
      checkMutationAccessForInsert();
      final NodeKind kind = getKind();

      rejectBareChildUnderObjectField(kind, "object");
      if (kind != NodeKind.JSON_DOCUMENT && kind != NodeKind.ARRAY && kind != NodeKind.OBJECT_NAMED_ARRAY)
        throw new SirixUsageException(
            "Insert is not allowed if current node is not the document-, an object key- or a json array node!");

      accountMutation();

      final StructNode structNode = nodeReadOnlyTrx.getStructuralNodeView();
      final long parentPathNodeKey = indexController.hasAnyPrimitiveIndex()
          ? getPathNodeKey(structNode)
          : -1;

      final long parentKey = structNode.getNodeKey();
      final long leftSibKey = Fixed.NULL_NODE_KEY.getStandardProperty();
      final long rightSibKey = kind == NodeKind.OBJECT_NAMED_OBJECT
          ? Fixed.NULL_NODE_KEY.getStandardProperty()
          : structNode.getFirstChildKey();

      final SirixDeweyID id = structNode.getKind() == NodeKind.OBJECT_NAMED_OBJECT
          ? deweyIDManager.newRecordValueID()
          : deweyIDManager.newFirstChildID();

      final ObjectNode node = nodeFactory.createJsonObjectNode(parentKey, leftSibKey, rightSibKey, id);
      final long nodeKey = node.getNodeKey();

      adaptNodesAndHashesForInsertAsChild(nodeKey, parentKey, leftSibKey, rightSibKey);

      // Plain OBJECT records fire no name/value events of their own — an
      // empty {} element would otherwise be invisible to listener-maintained
      // indexes. Entry-level listeners filter the kind out; the projection
      // listener attributes it via the parent's path-class key.
      if (indexController.hasAnyPrimitiveIndex()) {
        notifyPrimitiveIndexChange(IndexController.ChangeType.INSERT,
            (ImmutableNode) nodeReadOnlyTrx.getStructuralNodeView(), parentPathNodeKey);
      }

      if (kind != NodeKind.OBJECT_NAMED_OBJECT && !nodeHashing.isBulkInsert()) {
        adaptUpdateOperationsForInsert(id, nodeKey);
      }

      if (storeNodeHistory) {
        nodeToRevisionsIndex.addToRecordToRevisionsIndex(nodeKey);
      }

      return this;
    } finally {
      if (lock != null) {
        lock.unlock();
      }
    }
  }

  @Override
  public JsonNodeTrx insertObjectAsLastChild() {
    if (lock != null) {
      lock.lock();
    }

    try {
      checkMutationAccessForInsert();
      final NodeKind kind = getKind();

      rejectBareChildUnderObjectField(kind, "object");
      if (kind != NodeKind.JSON_DOCUMENT && kind != NodeKind.ARRAY && kind != NodeKind.OBJECT_NAMED_ARRAY)
        throw new SirixUsageException(
            "Insert is not allowed if current node is not the document-, an object key- or a json array node!");

      accountMutation();

      final StructNode structNode = nodeReadOnlyTrx.getStructuralNodeView();
      final long parentPathNodeKey = indexController.hasAnyPrimitiveIndex()
          ? getPathNodeKey(structNode)
          : -1;

      final long parentKey = structNode.getNodeKey();
      final long leftSibKey = kind == NodeKind.OBJECT_NAMED_OBJECT
          ? Fixed.NULL_NODE_KEY.getStandardProperty()
          : structNode.getLastChildKey();
      final long rightSibKey = Fixed.NULL_NODE_KEY.getStandardProperty();
      final long firstChildKey = structNode.getFirstChildKey();

      final SirixDeweyID id = structNode.getKind() == NodeKind.OBJECT_NAMED_OBJECT
          ? deweyIDManager.newRecordValueID()
          : (firstChildKey == Fixed.NULL_NODE_KEY.getStandardProperty()
              ? deweyIDManager.newFirstChildID()
              : deweyIDManager.newLastChildID());

      final ObjectNode node = nodeFactory.createJsonObjectNode(parentKey, leftSibKey, rightSibKey, id);
      final long nodeKey = node.getNodeKey();

      adaptNodesAndHashesForInsertAsChild(nodeKey, parentKey, leftSibKey, rightSibKey);

      // See insertObjectAsFirstChild — {} records are otherwise invisible.
      if (indexController.hasAnyPrimitiveIndex()) {
        notifyPrimitiveIndexChange(IndexController.ChangeType.INSERT,
            (ImmutableNode) nodeReadOnlyTrx.getStructuralNodeView(), parentPathNodeKey);
      }

      if (kind != NodeKind.OBJECT_NAMED_OBJECT && !nodeHashing.isBulkInsert()) {
        adaptUpdateOperationsForInsert(id, nodeKey);
      }

      if (storeNodeHistory) {
        nodeToRevisionsIndex.addToRecordToRevisionsIndex(nodeKey);
      }

      return this;
    } finally {
      if (lock != null) {
        lock.unlock();
      }
    }
  }

  @Override
  public JsonNodeTrx insertObjectAsLeftSibling() {
    if (lock != null) {
      lock.lock();
    }

    try {
      if (nodeHashing.isBulkInsert()) {
        checkAccessAndCommitBulk();
      } else {
        checkMutationAccess();
        checkPrecondition();
        accountMutation();
      }

      final StructNode currentNode = nodeReadOnlyTrx.getStructuralNodeView();

      final long parentKey = currentNode.getParentKey();
      final long leftSibKey = currentNode.getLeftSiblingKey();
      final long rightSibKey = currentNode.getNodeKey();

      final SirixDeweyID id = deweyIDManager.newLeftSiblingID();

      final ObjectNode node = nodeFactory.createJsonObjectNode(parentKey, leftSibKey, rightSibKey, id);
      final long nodeKey = node.getNodeKey();

      insertAsSibling(nodeKey, parentKey, leftSibKey, rightSibKey);

      // See insertObjectAsFirstChild — {} records are otherwise invisible.
      if (indexController.hasAnyPrimitiveIndex()) {
        nodeReadOnlyTrx.moveTo(parentKey);
        final long parentPathNodeKey = getPathNodeKey(nodeReadOnlyTrx.getStructuralNodeView());
        nodeReadOnlyTrx.moveTo(nodeKey);
        notifyPrimitiveIndexChange(IndexController.ChangeType.INSERT,
            (ImmutableNode) nodeReadOnlyTrx.getStructuralNodeView(), parentPathNodeKey);
      }

      if (!nodeHashing.isBulkInsert()) {
        adaptUpdateOperationsForInsert(id, nodeKey);
      }

      if (storeNodeHistory) {
        nodeToRevisionsIndex.addToRecordToRevisionsIndex(nodeKey);
      }

      return this;
    } finally {
      if (lock != null) {
        lock.unlock();
      }
    }
  }

  @Override
  public JsonNodeTrx insertObjectAsRightSibling() {
    if (lock != null) {
      lock.lock();
    }

    try {
      if (nodeHashing.isBulkInsert()) {
        checkAccessAndCommitBulk();
      } else {
        checkMutationAccess();
        checkPrecondition();
        accountMutation();
      }

      final StructNode currentNode = nodeReadOnlyTrx.getStructuralNodeView();

      final long parentKey = currentNode.getParentKey();
      final long leftSibKey = currentNode.getNodeKey();
      final long rightSibKey = currentNode.getRightSiblingKey();

      final SirixDeweyID id = deweyIDManager.newRightSiblingID();

      final ObjectNode node = nodeFactory.createJsonObjectNode(parentKey, leftSibKey, rightSibKey, id);
      final long nodeKey = node.getNodeKey();

      insertAsSibling(nodeKey, parentKey, leftSibKey, rightSibKey);

      // See insertObjectAsFirstChild — {} records are otherwise invisible.
      if (indexController.hasAnyPrimitiveIndex()) {
        nodeReadOnlyTrx.moveTo(parentKey);
        final long parentPathNodeKey = getPathNodeKey(nodeReadOnlyTrx.getStructuralNodeView());
        nodeReadOnlyTrx.moveTo(nodeKey);
        notifyPrimitiveIndexChange(IndexController.ChangeType.INSERT,
            (ImmutableNode) nodeReadOnlyTrx.getStructuralNodeView(), parentPathNodeKey);
      }

      if (!nodeHashing.isBulkInsert()) {
        adaptUpdateOperationsForInsert(id, nodeKey);
      }

      if (storeNodeHistory) {
        nodeToRevisionsIndex.addToRecordToRevisionsIndex(nodeKey);
      }

      return this;
    } finally {
      if (lock != null) {
        lock.unlock();
      }
    }
  }

  @Override
  public JsonNodeTrx insertObjectRecordAsFirstChild(final String key, final ObjectRecordValue<?> value) {
    requireNonNull(key);
    // Primitive-valued fields are emitted as a single fused OBJECT_NAMED_* record. Legacy
    // OBJECT_*_VALUE child kinds were removed in iter#32, so the OBJECT_KEY + primitive-child
    // emission is no longer reachable on disk — route to the fused entry point instead.
    if (isPrimitiveValueKind(value.getKind())) {
      return insertObjectRecordWithPrimitiveAsFirstChild(key, value);
    }
    // P2: Object/Array-valued fields emit a single fused OBJECT_NAMED_OBJECT/ARRAY record
    // (kindIds 52/53). The fused record IS the OBJECT_KEY+OBJECT (or +ARRAY) pair. After this
    // returns, the cursor is positioned ON the fused parent — its inner fields will be inserted
    // as its first child via subsequent shredder calls.
    if (value.getKind() == NodeKind.OBJECT) {
      return insertObjectRecordStructuralAsFirstChild(key, NodeKind.OBJECT);
    }
    if (value.getKind() == NodeKind.ARRAY) {
      return insertObjectRecordStructuralAsFirstChild(key, NodeKind.ARRAY);
    }
    throw new IllegalArgumentException("Unexpected ObjectRecordValue kind: " + value.getKind());
  }

  @Override
  public JsonNodeTrx insertObjectRecordAsLastChild(final String key, final ObjectRecordValue<?> value) {
    requireNonNull(key);
    if (isPrimitiveValueKind(value.getKind())) {
      return insertObjectRecordWithPrimitiveAsLastChild(key, value);
    }
    if (value.getKind() == NodeKind.OBJECT) {
      return insertObjectRecordStructuralAsLastChild(key, NodeKind.OBJECT);
    }
    if (value.getKind() == NodeKind.ARRAY) {
      return insertObjectRecordStructuralAsLastChild(key, NodeKind.ARRAY);
    }
    throw new IllegalArgumentException("Unexpected ObjectRecordValue kind: " + value.getKind());
  }

  @Override
  public JsonNodeTrx insertAbsentMemberAsLastChild(final String key, final ObjectRecordValue<?> value,
      final int lookedUpIn) {
    if (lock != null) {
      lock.lock();
    }
    try {
      memberLookup = lookedUpIn == getRevisionNumber()
          ? MemberLookup.ABSENT_NOW
          : lookedUpIn == storageEngineWriter.getRevisionToRepresent()
              ? MemberLookup.ABSENT_BEFORE
              : MemberLookup.NONE;
      return insertObjectRecordAsLastChild(key, value);
    } finally {
      memberLookup = MemberLookup.NONE;
      if (lock != null) {
        lock.unlock();
      }
    }
  }

  /**
   * P2 fused-structural emission: insert a single OBJECT_NAMED_OBJECT (kindId 52) or
   * OBJECT_NAMED_ARRAY (kindId 53) record as the first child of the current OBJECT cursor.
   *
   * <p>
   * The fused record IS the legacy OBJECT_KEY + OBJECT/ARRAY pair collapsed into one slot. After
   * return the cursor is positioned ON the fused parent so subsequent inner-field inserts land as its
   * first child.
   *
   * @param key the field name
   * @param valueKind {@link NodeKind#OBJECT} or {@link NodeKind#ARRAY} — selects 52 vs 53
   */
  private JsonNodeTrx insertObjectRecordStructuralAsFirstChild(final String key, final NodeKind valueKind) {
    if (lock != null) {
      lock.lock();
    }
    try {
      checkMutationAccessForInsert();
      final NodeKind kind = getKind();
      // OBJECT_NAMED_OBJECT IS the parent OBJECT under fusion — accept it as valid cursor.
      if (kind != NodeKind.OBJECT && kind != NodeKind.OBJECT_NAMED_OBJECT) {
        throw new SirixUsageException("Insert is not allowed if current node is not an object node!");
      }
      final QNm name = nameToQNm.qNmFor(key);
      accountMutation();

      final StructNode structNode = nodeReadOnlyTrx.getStructuralNodeView();
      final long parentKey = structNode.getNodeKey();
      final long leftSibKey = Fixed.NULL_NODE_KEY.getStandardProperty();
      final long rightSibKey = structNode.getFirstChildKey();

      final long objectKeyPathNodeKey = getPathNodeKey(parentKey, name, NodeKind.OBJECT_NAMED_OBJECT);
      // OBJECT_NAMED_ARRAY plays both OBJECT_KEY and ARRAY roles.
      // The path summary still needs the anonymous-array (`__array__/ARRAY`) layer so user paths
      // like `/features/[]/...` resolve. Anchor the fused node's pathNodeKey at the ARRAY layer
      // so child fields nest below it correctly.
      final long pathNodeKey = (valueKind == NodeKind.ARRAY && buildPathSummary)
          ? pathSummaryWriter.getArrayChildPathNodeKey(objectKeyPathNodeKey)
          : objectKeyPathNodeKey;
      final SirixDeweyID id = deweyIDManager.newFirstChildID();

      final long nodeKey;
      if (valueKind == NodeKind.OBJECT) {
        final ObjectNamedObjectNode node =
            nodeFactory.createJsonObjectNamedObjectNode(parentKey, leftSibKey, rightSibKey, pathNodeKey, key, id);
        nodeKey = node.getNodeKey();
      } else {
        final ObjectNamedArrayNode node =
            nodeFactory.createJsonObjectNamedArrayNode(parentKey, leftSibKey, rightSibKey, pathNodeKey, key, id);
        nodeKey = node.getNodeKey();
      }

      adaptNodesAndHashesForInsertAsChild(nodeKey, parentKey, leftSibKey, rightSibKey);
      noteMemberAdded(pathNodeKey, parentKey, nodeKey);

      moveTo(nodeKey);

      if (indexController.hasAnyPrimitiveIndex()) {
        notifyPrimitiveIndexChange(IndexController.ChangeType.INSERT,
            (ImmutableNode) nodeReadOnlyTrx.getStructuralNodeView(), pathNodeKey);
      }

      if (!nodeHashing.isBulkInsert()) {
        adaptUpdateOperationsForInsert(id, nodeKey);
      }

      if (storeNodeHistory) {
        nodeToRevisionsIndex.addToRecordToRevisionsIndex(nodeKey);
      }

      return this;
    } finally {
      if (lock != null) {
        lock.unlock();
      }
    }
  }

  /**
   * A member was linked into an object: its path class gets the flag if it repeats a name (TXN-915).
   */
  private void noteMemberAdded(final long pathNodeKey, final long objectKey, final long memberKey) {
    if (buildPathSummary) {
      pathSummaryWriter.memberAdded(pathNodeKey, objectKey, memberKey, memberLookup);
    }
  }

  /**
   * P2 fused-structural emission: insert as last child. Walks to existing last child (when present)
   * and emits the fused structural as its right sibling; falls back to first-child insertion when the
   * object is empty.
   */
  private JsonNodeTrx insertObjectRecordStructuralAsLastChild(final String key, final NodeKind valueKind) {
    if (lock != null) {
      lock.lock();
    }
    try {
      checkMutationAccessForInsert();
      final NodeKind kind = getKind();
      if (kind != NodeKind.OBJECT && kind != NodeKind.OBJECT_NAMED_OBJECT) {
        throw new SirixUsageException("Insert is not allowed if current node is not an object node!");
      }
      final StructNode obj = nodeReadOnlyTrx.getStructuralNodeView();
      final long lastChildKey = obj.getLastChildKey();
      if (lastChildKey == Fixed.NULL_NODE_KEY.getStandardProperty()) {
        return insertObjectRecordStructuralAsFirstChild(key, valueKind);
      }
      final long objectKey = obj.getNodeKey();
      moveTo(lastChildKey);
      try {
        return insertObjectRecordStructuralAsRightSibling(key, valueKind);
      } catch (final RuntimeException refusal) {
        moveTo(objectKey);
        throw refusal;
      }
    } finally {
      if (lock != null) {
        lock.unlock();
      }
    }
  }

  private void adaptUpdateOperationsForInsert(final SirixDeweyID id, final long newNodeKey) {
    if (!resourceSession.getResourceConfig().storeDiffs()) {
      return;
    }
    // HFT: one lookup per insertion. Only a replacement has registered the key before, and its tuple
    // stays.
    final DiffTuple pending = updateOperationsUnordered.put(newNodeKey,
        new DiffTuple(DiffFactory.DiffType.INSERTED, newNodeKey, 0, id == null
            ? null
            : new DiffDepth(id.getLevel(), 0)));
    if (pending != null && pending.getDiff() == DiffFactory.DiffType.REPLACEDNEW) {
      updateOperationsUnordered.put(newNodeKey, pending);
    }
  }

  private void adaptUpdateOperationsForReplace(final SirixDeweyID id, final long oldNodeKey, final long newNodeKey) {
    if (!resourceSession.getResourceConfig().storeDiffs()) {
      return;
    }
    updateOperationsUnordered.remove(-oldNodeKey);
    if (!wasPresentInDiffBase(oldNodeKey)) {
      adaptUpdateOperationsForInsert(id, newNodeKey);
      return;
    }
    updateOperationsUnordered.put(newNodeKey,
        new DiffTuple(DiffFactory.DiffType.REPLACEDNEW, newNodeKey, oldNodeKey, id == null
            ? null
            : new DiffDepth(id.getLevel(), id.getLevel())));
  }

  private boolean wasPresentInDiffBase(final long nodeKey) {
    final int revision = diffStartingRevision(getRevisionNumber());
    if (revision == 0 || nodeKey > storageEngineWriter.loadRevRoot(revision).getMaxNodeKeyInDocumentIndex()) {
      return false;
    }
    awaitPendingAsyncCommit();
    try (final var previousRevision = resourceSession.beginNodeReadOnlyTrx(revision)) {
      return previousRevision.moveTo(nodeKey);
    }
  }

  private void adaptUpdateOperationsForMove(final SirixDeweyID oldDeweyID, final SirixDeweyID newDeweyID,
      final long nodeKey) {
    if (!resourceSession.getResourceConfig().storeDiffs()) {
      return;
    }
    updateOperationsUnordered.put(-nodeKey, new DiffTuple(DiffFactory.DiffType.DELETED, 0, nodeKey, oldDeweyID == null
        ? null
        : new DiffDepth(0, oldDeweyID.getLevel())));
    adaptUpdateOperationsForInsert(newDeweyID, nodeKey);
  }

  /**
   * Get the path node key by restoring the cursor position via moveTo instead of setCurrentNode. This
   * avoids retaining a reference to the singleton structural node across cursor moves.
   *
   * @param restoreNodeKey the node key to restore the cursor to after path summary lookup
   * @param name the name for the path summary
   * @param kind the node kind
   * @return the path node key, or 0 if path summary is not built
   */
  private long getPathNodeKey(final long restoreNodeKey, final QNm name, final NodeKind kind) {
    if (buildPathSummary) {
      moveToParentObjectKeyArrayOrDocumentRoot();
      try {
        return pathSummaryWriter.getPathNodeKey(name, kind);
      } finally {
        // A failed lookup must leave the cursor where it was.
        nodeReadOnlyTrx.moveTo(restoreNodeKey);
      }
    }
    return 0;
  }

  /**
   * Resolve a new named sibling's path class from the existing sibling's path class, without moving
   * the document cursor. The fallback retains legacy-record support for a sibling without a usable
   * path node key.
   */
  private long getPathNodeKeyForNamedSibling(final long restoreNodeKey, final QNm name, final NodeKind siblingKind,
      final long siblingPathNodeKey, final NodeKind pathKind) {
    if (!buildPathSummary) {
      return 0;
    }

    long siblingEntryPathNodeKey = siblingPathNodeKey;
    if (siblingKind == NodeKind.OBJECT_NAMED_ARRAY) {
      // A fused named array stores the synthetic __array__/ARRAY PCR. Its field-name PCR is one
      // level above that, so a sibling field is anchored two levels above the stored PCR.
      siblingEntryPathNodeKey = pathSummaryWriter.getParentPathNodeKey(siblingEntryPathNodeKey);
    }
    final long parentPathNodeKey = pathSummaryWriter.getParentPathNodeKey(siblingEntryPathNodeKey);
    if (parentPathNodeKey >= Fixed.DOCUMENT_NODE_KEY.getStandardProperty()) {
      return pathSummaryWriter.getPathNodeKey(parentPathNodeKey, name, pathKind);
    }

    // Preserve the established fallback for old resources whose sibling does not expose a usable
    // PCR. Start from the structural parent: starting the walk on an OBJECT_NAMED_OBJECT/ARRAY would
    // stop on the sibling itself and incorrectly nest the new sibling's path below it.
    if (!nodeReadOnlyTrx.moveToParent()) {
      throw new IllegalStateException(
          "Unable to move from named sibling " + restoreNodeKey + " to its structural parent");
    }
    final NodeKind parentKind = nodeReadOnlyTrx.getKind();
    if (parentKind != NodeKind.OBJECT && parentKind != NodeKind.OBJECT_NAMED_OBJECT) {
      throw new IllegalStateException(
          "Expected named sibling " + restoreNodeKey + " to have an object parent, but found " + parentKind);
    }
    return getPathNodeKey(restoreNodeKey, name, pathKind);
  }

  private void moveToParentObjectKeyArrayOrDocumentRoot() {
    var nodeKind = nodeReadOnlyTrx.getKind();
    // play the
    // OBJECT_KEY+OBJECT (or ARRAY) role under fusion — stop walking up at them so the
    // path-summary writer anchors child path nodes at the correct ancestor.
    while (nodeKind != NodeKind.OBJECT_NAMED_OBJECT && nodeKind != NodeKind.OBJECT_NAMED_ARRAY
        && nodeKind != NodeKind.ARRAY && nodeKind != NodeKind.JSON_DOCUMENT) {
      nodeReadOnlyTrx.moveToParent();
      nodeKind = nodeReadOnlyTrx.getKind();
    }
  }

  // ==== bulk-assembly seam (package-private) ==================================================
  // The BulkJsonTreeAssembler drives the SAME factory / path-summary / notification machinery as
  // the cursor inserts, but computes every structural pointer from its own stack before a record
  // is first written — so it needs the collaborators, not the cursor choreography. Nothing here
  // widens the public API, and nothing here may be called while ordinary cursor edits are in
  // flight on this transaction.

  JsonNodeFactory bulkNodeFactory() {
    return nodeFactory;
  }

  @Nullable
  PathSummaryWriter<JsonNodeReadOnlyTrx> bulkPathSummaryWriter() {
    return pathSummaryWriter;
  }

  boolean bulkBuildPathSummary() {
    return buildPathSummary;
  }

  boolean bulkStoreChildCount() {
    return storeChildCount;
  }

  boolean bulkUseTextCompression() {
    return useTextCompression;
  }

  boolean bulkHasPrimitiveIndexes() {
    return indexController.hasAnyPrimitiveIndex();
  }

  /**
   * The one index family the parallel importer cannot maintain: valid-time intervals are resolved by
   * a configured-path visitor over whole records, which has no chunk-local equivalent yet. PATH, CAS
   * and NAME are fed by the importer's own worker-collected tuples, and PROJECTION by the
   * coordinator's record attribution.
   */
  boolean bulkHasValidTimeIndex() {
    // Def-based rather than the controller's cached listener flag: the flag is set when listeners
    // bind, but a VALIDTIME definition catalogued WITHOUT its listener would serialize on commit as
    // an index nothing maintained — exactly the silent outcome the refusal exists to prevent.
    return indexController.hasValidTimeIndex() || !bulkIndexDefsOfType(IndexType.VALIDTIME).isEmpty();
  }

  /** Catalogued definitions of {@code indexType}, for the parallel importer's index maintenance. */
  Set<IndexDef> bulkIndexDefsOfType(final IndexType indexType) {
    final Set<IndexDef> defs = new HashSet<>();
    for (final IndexDef indexDef : indexController.getIndexes().getIndexDefs()) {
      if (indexDef.getType() == indexType) {
        defs.add(indexDef);
      }
    }
    return defs;
  }

  /** Catalogued PROJECTION definitions, for the parallel importer's arm check. */
  Set<IndexDef> bulkProjectionIndexDefs() {
    final Set<IndexDef> projectionDefs = new HashSet<>();
    for (final IndexDef indexDef : indexController.getIndexes().getIndexDefs()) {
      if (indexDef.isProjectionIndex()) {
        projectionDefs.add(indexDef);
      }
    }
    return projectionDefs;
  }

  void bulkNotifyInsert(final ImmutableNode node, final long pathNodeKey) {
    notifyPrimitiveIndexChange(IndexController.ChangeType.INSERT, node, pathNodeKey);
  }

  void bulkNotifyInsert(final ImmutableNode node, final long pathNodeKey, final int numericValue) {
    notifyPrimitiveNumberIndexChange(node, pathNodeKey, numericValue, true);
  }

  void bulkNotifyInsert(final ImmutableNode node, final long pathNodeKey, final long numericValue) {
    notifyPrimitiveNumberIndexChange(node, pathNodeKey, numericValue, false);
  }

  /** The part of a bulk load that writes. */
  @FunctionalInterface
  interface BulkLoad<A> {
    void run(A admitted) throws IOException;
  }

  /**
   * Runs a bulk load as the one mutation it is. The loader holds this transaction's page writer, and
   * what it has written is no document until it returns: neither the node count nor the timer of the
   * transaction commits in between, and after a failure only a rollback is left.
   * {@code spec: TXN-309}
   *
   * @param admission refuses the load by an exception, which leaves the transaction usable, or
   *        returns what the load needs
   * @param load the load
   * @throws IOException if the input fails
   */
  <A> void runBulkLoad(final Supplier<A> admission, final BulkLoad<A> load) throws IOException {
    beginAtomicOperation();
    try {
      final A admitted = admission.get();
      try {
        load.run(admitted);
        recordLoadedDocument();
      } catch (final IOException | RuntimeException | Error failure) {
        markRollbackOnly(failure);
        throw failure;
      }
    } finally {
      endAtomicOperation();
    }
  }

  /**
   * The loader writes its records without the operations of this class, so the document it has built
   * enters the log of the commit here, as the one insertion it is (FMT-218).
   */
  private void recordLoadedDocument() {
    if (!resourceSession.getResourceConfig().storeDiffs()) {
      return;
    }
    final long cursor = getNodeKey();
    if (moveToDocumentRoot() && moveToFirstChild()) {
      adaptUpdateOperationsForInsert(getDeweyID(), getNodeKey());
    }
    moveTo(cursor);
  }

  void bulkAccountRecord(final int mutations) {
    bulkAccountMutations(mutations);
  }

  @Override
  public JsonNodeTrx insertObjectRecordAsLeftSibling(final String key, final ObjectRecordValue<?> value) {
    requireNonNull(key);
    if (isPrimitiveValueKind(value.getKind())) {
      return insertObjectRecordWithPrimitiveAsLeftSibling(key, value);
    }
    if (value.getKind() == NodeKind.OBJECT) {
      return insertObjectRecordStructuralAsLeftSibling(key, NodeKind.OBJECT);
    }
    if (value.getKind() == NodeKind.ARRAY) {
      return insertObjectRecordStructuralAsLeftSibling(key, NodeKind.ARRAY);
    }
    throw new IllegalArgumentException("Unexpected ObjectRecordValue kind: " + value.getKind());
  }

  @Override
  public JsonNodeTrx insertObjectRecordAsRightSibling(final String key, final ObjectRecordValue<?> value) {
    requireNonNull(key);
    if (isPrimitiveValueKind(value.getKind())) {
      return insertObjectRecordWithPrimitiveAsRightSibling(key, value);
    }
    if (value.getKind() == NodeKind.OBJECT) {
      return insertObjectRecordStructuralAsRightSibling(key, NodeKind.OBJECT);
    }
    if (value.getKind() == NodeKind.ARRAY) {
      return insertObjectRecordStructuralAsRightSibling(key, NodeKind.ARRAY);
    }
    throw new IllegalArgumentException("Unexpected ObjectRecordValue kind: " + value.getKind());
  }

  /**
   * P2 fused-structural left-sibling emission. Cursor must currently be on an OBJECT_KEY or any
   * OBJECT_NAMED_* (primitive or structural) record.
   */
  private JsonNodeTrx insertObjectRecordStructuralAsLeftSibling(final String key, final NodeKind valueKind) {
    if (lock != null) {
      lock.lock();
    }
    try {
      checkMutationAccessForInsert();
      final NodeKind kind = getKind();
      if (!kind.playsObjectKeyRole()) {
        throw new SirixUsageException("Insert is not allowed if current node is not an object key node!");
      }
      final QNm name = nameToQNm.qNmFor(key);
      accountMutation();

      final StructNode currentNode = nodeReadOnlyTrx.getStructuralNodeView();
      final long parentKey = currentNode.getParentKey();
      final long rightSibKey = currentNode.getNodeKey();
      final long leftSibKey = currentNode.getLeftSiblingKey();
      final long siblingPathNodeKey = nodeReadOnlyTrx.getPathNodeKey();

      final long objectKeyPathNodeKey =
          getPathNodeKeyForNamedSibling(rightSibKey, name, kind, siblingPathNodeKey, NodeKind.OBJECT_NAMED_OBJECT);
      // array-valued field needs the `__array__/ARRAY` path-summary layer
      // anchored under the OBJECT_KEY layer the field name created. Anchor the fused node's
      // pathNodeKey at the ARRAY layer so child fields (`/foo/[]/bar`) resolve correctly.
      final long pathNodeKey = (valueKind == NodeKind.ARRAY && buildPathSummary)
          ? pathSummaryWriter.getArrayChildPathNodeKey(objectKeyPathNodeKey)
          : objectKeyPathNodeKey;

      final SirixDeweyID id = deweyIDManager.newLeftSiblingID();

      final long nodeKey;
      if (valueKind == NodeKind.OBJECT) {
        final ObjectNamedObjectNode node =
            nodeFactory.createJsonObjectNamedObjectNode(parentKey, leftSibKey, rightSibKey, pathNodeKey, key, id);
        nodeKey = node.getNodeKey();
      } else {
        final ObjectNamedArrayNode node =
            nodeFactory.createJsonObjectNamedArrayNode(parentKey, leftSibKey, rightSibKey, pathNodeKey, key, id);
        nodeKey = node.getNodeKey();
      }

      insertAsSibling(nodeKey, parentKey, leftSibKey, rightSibKey, pathNodeKey);
      noteMemberAdded(pathNodeKey, parentKey, nodeKey);

      if (!nodeHashing.isBulkInsert()) {
        adaptUpdateOperationsForInsert(id, nodeKey);
      }

      if (storeNodeHistory) {
        nodeToRevisionsIndex.addToRecordToRevisionsIndex(nodeKey);
      }

      return this;
    } finally {
      if (lock != null) {
        lock.unlock();
      }
    }
  }

  /**
   * Fold a JSON number into the path statistics without losing its fractional part.
   *
   * <p>
   * Integral types keep the exact long accumulator; anything else goes through the double entry
   * point, which splits the value and carries the remainder. The previous code called
   * {@code Number.longValue()} for every number, so {@code 17.125} was recorded as {@code 17} and a
   * sum answered from the summary disagreed with the same sum answered by a scan.
   *
   * <p>
   * A {@link BigInteger} is integral but not necessarily long-representable —
   * {@code JsonNumber.stringToNumber} produces one PRECISELY when the literal does not fit in a long
   * — and {@code longValue()} on those wraps modulo 2^64. That wrap is worse than the truncation
   * above rather than better: it leaves the column looking purely integral, so nothing marks it
   * untrustworthy and the wrapped value is SERVED. One that fits is recorded exactly; one that does
   * not routes through the double path, whose {@code doubleTyped} flag makes value aggregates decline
   * to the scan.
   */
  private void recordNumericPathStat(final long pathNodeKey, final Number number, final long valueNodeKey) {
    if (isExactLong(number)) {
      pathSummaryWriter.recordValue(pathNodeKey, number.longValue(), valueNodeKey);
    } else {
      pathSummaryWriter.recordValue(pathNodeKey, number.doubleValue(), valueNodeKey);
    }
  }

  /**
   * Inverse of {@link #recordNumericPathStat}; must classify the number IDENTICALLY. Recording a
   * value one way and removing it the other leaves the accumulator permanently off, surviving the
   * delete that should have cancelled it.
   */
  private void removeNumericPathStat(final long pathNodeKey, final Number number) {
    if (isExactLong(number)) {
      pathSummaryWriter.removeValue(pathNodeKey, number.longValue());
    } else {
      pathSummaryWriter.removeValue(pathNodeKey, number.doubleValue());
    }
  }

  /**
   * Whether {@code number} is integral AND representable as a {@code long} without loss. Delegates to
   * the single shared classifier so the cursor path and the bulk loaders can never disagree on which
   * lane a number takes.
   */
  private static boolean isExactLong(final Number number) {
    return PathStatsAccumulator.isExactLong(number);
  }


  /**
   * Re-attribute a moved subtree's value observations from the paths they were counted under to the
   * paths they now have.
   *
   * <p>
   * Hooked on the move itself rather than on {@code adaptPathForChangedNode}, which only runs when
   * the moved node's NAME changes. Moving an array element between two arrays changes no name at all,
   * so the name-triggered hook never fired and the source path went on counting the records that had
   * left it — a count answered from the summary came back one too many.
   *
   * <p>
   * A move keeps every value and changes only where it hangs, so both ends are repairable rather than
   * merely invalidatable. Call this once BEFORE the move with {@code reAttach} false to subtract the
   * subtree from the paths it currently sits under, and once AFTER the path summary has been adapted
   * with {@code reAttach} true to add it back under the new ones. Each pass reads the
   * {@code pathNodeKey} the records carry AT THAT MOMENT, so no old-to-new mapping has to be threaded
   * through the move — and a move that leaves the path unchanged (the summary node travelling with
   * its records, rather than the records being re-pointed at a path class the destination already
   * had) subtracts and re-adds the same numbers, which is the correct no-op.
   *
   * <p>
   * What this recovers is {@code count}, and with it every aggregate: the previous behaviour marked
   * both path subtrees stale, nothing ever cleared {@code countDirty}, and the reader disqualifies
   * EVERYTHING on a stale count — so one move anywhere permanently switched summary-served aggregates
   * off for two whole path subtrees. What it cannot recover is what a delete cannot either: the
   * source's min/max go dirty when the value that left WAS the bound, and its HLL keeps counting
   * distinct values that are gone. Both follow the policy
   * {@link io.sirix.index.path.summary.PathNode#removeLongValue} already sets for deletions. The
   * destination stays exact, because adding is monotone in every aggregate.
   */
  private void transferPathStatsForMovedSubtree(final Node subtreeRoot, final boolean reAttach) {
    if (pathSummaryWriter == null || !pathSummaryWriter.isPathStatisticsEnabled()) {
      return;
    }
    final long beforeNodeKey = getNodeKey();
    moveTo(subtreeRoot.getNodeKey());
    final Axis axis = new DescendantAxis(this, IncludeSelf.YES);
    while (axis.hasNext()) {
      axis.nextLong();
      transferPathStatForRecord(nodeReadOnlyTrx.getNode(), reAttach);
    }
    moveTo(beforeNodeKey);
  }

  /**
   * Subtract or re-add one record's value observation, under whichever path the record carries right
   * now.
   *
   * <p>
   * One method for both directions on purpose. The insert and delete sides of these statistics have
   * to classify a value IDENTICALLY — recording an exact {@code 17.125} and removing a truncated
   * {@code 17} leaves the accumulator permanently off by the fraction, and it survives the operation
   * that should have cancelled it — and a single dispatch makes that structural instead of a
   * convention two switches have to keep agreeing on.
   */
  private void transferPathStatForRecord(final ImmutableNode node, final boolean reAttach) {
    final NodeKind kind = node.getKind();
    final long pathNodeKey;
    switch (kind) {
      case STRING_VALUE, NUMBER_VALUE, BOOLEAN_VALUE, NULL_VALUE -> {
        // A plain value record is counted under its PARENT's path — the OBJECT_KEY or the array —
        // which is the attribution recordPrimitiveStat and removeValue both use.
        if (node.getParentKey() == Fixed.DOCUMENT_NODE_KEY.getStandardProperty()) {
          return;
        }
        final long nodeKey = node.getNodeKey();
        moveToParent();
        pathNodeKey = getPathNodeKey();
        moveTo(nodeKey);
      }
      // A fused OBJECT_NAMED_* record carries the name and the value on one slot, so it is counted
      // under its own path.
      case OBJECT_NAMED_STRING, OBJECT_NAMED_NUMBER, OBJECT_NAMED_BOOLEAN, OBJECT_NAMED_NULL ->
        pathNodeKey = ((NameNode) node).getPathNodeKey();
      default -> {
        return; // containers and named structural records hold no value observation
      }
    }
    if (pathNodeKey <= 0) {
      return;
    }
    final long valueNodeKey = node.getNodeKey();
    switch (kind) {
      case STRING_VALUE, OBJECT_NAMED_STRING ->
        transferBytesStat(pathNodeKey, nodeReadOnlyTrx.getValueBytes(), valueNodeKey, reAttach);
      case NUMBER_VALUE, OBJECT_NAMED_NUMBER ->
        transferNumberStat(pathNodeKey, nodeReadOnlyTrx.getNumberValue(), valueNodeKey, reAttach);
      case BOOLEAN_VALUE, OBJECT_NAMED_BOOLEAN ->
        transferBooleanStat(pathNodeKey, nodeReadOnlyTrx.getBooleanValue(), valueNodeKey, reAttach);
      case NULL_VALUE, OBJECT_NAMED_NULL -> {
        if (reAttach) {
          pathSummaryWriter.recordNullValue(pathNodeKey, valueNodeKey);
        } else {
          pathSummaryWriter.removeNullValue(pathNodeKey);
        }
      }
      default -> {
        /* unreachable: the first switch already returned for every other kind */ }
    }
  }

  private void transferBytesStat(final long pathNodeKey, final byte @Nullable [] value, final long valueNodeKey,
      final boolean reAttach) {
    if (value == null) {
      return;
    }
    if (reAttach) {
      pathSummaryWriter.recordValue(pathNodeKey, value, valueNodeKey);
    } else {
      pathSummaryWriter.removeValue(pathNodeKey, value);
    }
  }

  /** Routed through the shared numeric classifiers so both directions agree by construction. */
  private void transferNumberStat(final long pathNodeKey, final @Nullable Number value, final long valueNodeKey,
      final boolean reAttach) {
    if (value == null) {
      return;
    }
    if (reAttach) {
      recordNumericPathStat(pathNodeKey, value, valueNodeKey);
    } else {
      removeNumericPathStat(pathNodeKey, value);
    }
  }

  private void transferBooleanStat(final long pathNodeKey, final boolean value, final long valueNodeKey,
      final boolean reAttach) {
    if (reAttach) {
      pathSummaryWriter.recordBooleanValue(pathNodeKey, value, valueNodeKey);
    } else {
      pathSummaryWriter.removeBooleanValue(pathNodeKey, value);
    }
  }

  /**
   * P2 fused-structural right-sibling emission. Cursor must currently be on an OBJECT_KEY or any
   * OBJECT_NAMED_* (primitive or structural) record.
   */
  private JsonNodeTrx insertObjectRecordStructuralAsRightSibling(final String key, final NodeKind valueKind) {
    if (lock != null) {
      lock.lock();
    }
    try {
      checkMutationAccessForInsert();
      final NodeKind kind = getKind();
      if (!kind.playsObjectKeyRole()) {
        throw new SirixUsageException("Insert is not allowed if current node is not an object key node!");
      }
      final QNm name = nameToQNm.qNmFor(key);
      accountMutation();

      final StructNode currentNode = nodeReadOnlyTrx.getStructuralNodeView();
      final long parentKey = currentNode.getParentKey();
      final long leftSibKey = currentNode.getNodeKey();
      final long rightSibKey = currentNode.getRightSiblingKey();
      final long siblingPathNodeKey = nodeReadOnlyTrx.getPathNodeKey();

      final long objectKeyPathNodeKey =
          getPathNodeKeyForNamedSibling(leftSibKey, name, kind, siblingPathNodeKey, NodeKind.OBJECT_NAMED_OBJECT);
      // array-valued field needs the `__array__/ARRAY` path-summary layer
      // anchored under the OBJECT_KEY layer the field name created.
      final long pathNodeKey = (valueKind == NodeKind.ARRAY && buildPathSummary)
          ? pathSummaryWriter.getArrayChildPathNodeKey(objectKeyPathNodeKey)
          : objectKeyPathNodeKey;

      final SirixDeweyID id = deweyIDManager.newRightSiblingID();

      final long nodeKey;
      if (valueKind == NodeKind.OBJECT) {
        final ObjectNamedObjectNode node =
            nodeFactory.createJsonObjectNamedObjectNode(parentKey, leftSibKey, rightSibKey, pathNodeKey, key, id);
        nodeKey = node.getNodeKey();
      } else {
        final ObjectNamedArrayNode node =
            nodeFactory.createJsonObjectNamedArrayNode(parentKey, leftSibKey, rightSibKey, pathNodeKey, key, id);
        nodeKey = node.getNodeKey();
      }

      insertAsSibling(nodeKey, parentKey, leftSibKey, rightSibKey, pathNodeKey);
      noteMemberAdded(pathNodeKey, parentKey, nodeKey);

      if (!nodeHashing.isBulkInsert()) {
        adaptUpdateOperationsForInsert(id, nodeKey);
      }

      if (storeNodeHistory) {
        nodeToRevisionsIndex.addToRecordToRevisionsIndex(nodeKey);
      }

      return this;
    } finally {
      if (lock != null) {
        lock.unlock();
      }
    }
  }

  @Override
  public JsonNodeTrx insertObjectRecordWithPrimitiveAsFirstChild(final String key, final ObjectRecordValue<?> value) {
    requireNonNull(key);
    requireNonNull(value);
    if (lock != null) {
      lock.lock();
    }

    try {
      checkMutationAccessForInsert();
      final NodeKind kind = getKind();

      // P2: OBJECT_NAMED_OBJECT (fused structural) acts as an object for child-insertion. The
      // legacy two-record (OBJECT_KEY+OBJECT) shape is collapsed into a single record; that
      // single record IS the parent object for inner fields.
      if (kind != NodeKind.OBJECT && kind != NodeKind.OBJECT_NAMED_OBJECT) {
        throw new SirixUsageException("Insert is not allowed if current node is not an object node!");
      }

      final byte[] text = preparePrimitiveText(value);
      final QNm name = nameToQNm.qNmFor(key);
      accountMutation();

      final StructNode structNode = nodeReadOnlyTrx.getStructuralNodeView();

      final long parentKey = structNode.getNodeKey();
      final long leftSibKey = Fixed.NULL_NODE_KEY.getStandardProperty();
      final long rightSibKey = structNode.getFirstChildKey();

      final long pathNodeKey = getPathNodeKey(parentKey, name, NodeKind.OBJECT_NAMED_OBJECT);

      final SirixDeweyID id = deweyIDManager.newFirstChildID();

      final long nodeKey =
          createFusedObjectNamedNode(key, value, text, parentKey, leftSibKey, rightSibKey, pathNodeKey, id);

      adaptNodesAndHashesForInsertAsChild(nodeKey, parentKey, leftSibKey, rightSibKey);
      noteMemberAdded(pathNodeKey, parentKey, nodeKey);

      if (indexController.hasAnyPrimitiveIndex()) {
        notifyPrimitiveIndexChange(IndexController.ChangeType.INSERT,
            (ImmutableNode) nodeReadOnlyTrx.getStructuralNodeView(), pathNodeKey);
      }

      // Fused records carry the inline primitive on the same slot; path-statistics must observe
      // the value exactly like the non-fused insertPrimitiveAsChild path does.
      recordFusedPrimitiveStat(pathNodeKey, value, text, nodeKey);

      if (!nodeHashing.isBulkInsert()) {
        adaptUpdateOperationsForInsert(id, nodeKey);
      }

      if (storeNodeHistory) {
        nodeToRevisionsIndex.addToRecordToRevisionsIndex(nodeKey);
      }

      return this;
    } finally {
      if (lock != null) {
        lock.unlock();
      }
    }
  }

  @Override
  public JsonNodeTrx insertObjectRecordWithPrimitiveAsRightSibling(final String key, final ObjectRecordValue<?> value) {
    requireNonNull(key);
    requireNonNull(value);
    if (lock != null) {
      lock.lock();
    }

    try {
      checkMutationAccessForInsert();
      final NodeKind kind = getKind();

      // Accept any record that plays the OBJECT_KEY role (legacy OBJECT_KEY OR any fused
      // OBJECT_NAMED_* — primitive 48-51 OR structural 52/53). Sibling-insertion semantics
      // are identical because all of these are physically a single record under one OBJECT.
      if (!kind.playsObjectKeyRole()) {
        throw new SirixUsageException(
            "Insert is not allowed if current node is not an object-key or named object-primitive node!");
      }

      final byte[] text = preparePrimitiveText(value);
      final QNm name = nameToQNm.qNmFor(key);
      accountMutation();

      final StructNode currentNode = nodeReadOnlyTrx.getStructuralNodeView();

      final long parentKey = currentNode.getParentKey();
      final long leftSibKey = currentNode.getNodeKey();
      final long rightSibKey = currentNode.getRightSiblingKey();
      final long siblingPathNodeKey = nodeReadOnlyTrx.getPathNodeKey();

      final long pathNodeKey =
          getPathNodeKeyForNamedSibling(leftSibKey, name, kind, siblingPathNodeKey, NodeKind.OBJECT_NAMED_OBJECT);

      final SirixDeweyID id = deweyIDManager.newRightSiblingID();

      final long nodeKey =
          createFusedObjectNamedNode(key, value, text, parentKey, leftSibKey, rightSibKey, pathNodeKey, id);

      insertAsSibling(nodeKey, parentKey, leftSibKey, rightSibKey, pathNodeKey);
      noteMemberAdded(pathNodeKey, parentKey, nodeKey);

      // Fused records carry the inline primitive on the same slot; path-statistics must observe
      // the value exactly like the non-fused insertPrimitiveAsSibling path does.
      recordFusedPrimitiveStat(pathNodeKey, value, text, nodeKey);

      if (!nodeHashing.isBulkInsert()) {
        adaptUpdateOperationsForInsert(id, nodeKey);
      }

      if (storeNodeHistory) {
        nodeToRevisionsIndex.addToRecordToRevisionsIndex(nodeKey);
      }

      return this;
    } finally {
      if (lock != null) {
        lock.unlock();
      }
    }
  }

  /**
   * Record a path-statistics observation for the inline primitive payload of a freshly inserted fused
   * {@code OBJECT_NAMED_*} record. No-op when stats are disabled, the path node key is non-positive,
   * or the {@link PathSummaryWriter} is null.
   *
   * <p>
   * Mirrors {@link #recordPrimitiveStat} for the non-fused path: fusion keeps the same logical
   * value-observation semantics, only the physical node count is halved.
   * </p>
   */
  // Sonar S3776: runs for every value that is written and is kept as one compiled unit.
  // Splitting it changes what the compiler inlines there.
  @SuppressWarnings("java:S3776")
  private void recordFusedPrimitiveStat(final long pathNodeKey, final ObjectRecordValue<?> value,
      final byte @Nullable [] text, final long valueNodeKey) {
    if (pathSummaryWriter == null || !pathSummaryWriter.isPathStatisticsEnabled() || pathNodeKey <= 0) {
      return;
    }
    final NodeKind valueKind = value.getKind();
    switch (valueKind) {
      case STRING_VALUE -> {
        final byte[] rawValue;
        if (text != null) {
          rawValue = text;
        } else if (value instanceof ByteStringValue bsv) {
          // Slice exactly the [off, off+len) window of the (possibly reusable) buffer
          // so that path-stats observes the actual UTF-8 payload, never a stale tail.
          final int off = bsv.getOffset();
          final int len = bsv.getLength();
          if (off == 0 && len == bsv.getValue().length) {
            rawValue = bsv.getValue();
          } else {
            rawValue = new byte[len];
            System.arraycopy(bsv.getValue(), off, rawValue, 0, len);
          }
        } else {
          if (!(value.getValue() instanceof byte[] utf8)) {
            return;
          }
          rawValue = utf8;
        }
        pathSummaryWriter.recordValue(pathNodeKey, rawValue, valueNodeKey);
      }
      case NUMBER_VALUE -> {
        if (value instanceof PrimitiveNumberValue primitiveNumber) {
          switch (primitiveNumber.primitiveType()) {
            case PrimitiveNumberValue.INT, PrimitiveNumberValue.LONG ->
              pathSummaryWriter.recordValue(pathNodeKey, primitiveNumber.primitiveValue(), valueNodeKey);
            case PrimitiveNumberValue.NONE ->
              recordNumericPathStat(pathNodeKey, primitiveNumber.getValue(), valueNodeKey);
            default ->
              throw new IllegalArgumentException("Unknown primitive number type: " + primitiveNumber.primitiveType());
          }
        } else if (value.getValue() instanceof Number n) {
          // doubleValue(), not longValue(): the latter truncated every fractional number BEFORE
          // the statistics could see it, so a summary-served sum over a decimal column was
          // silently short by the discarded fractions.
          recordNumericPathStat(pathNodeKey, n, valueNodeKey);
        }
      }
      case BOOLEAN_VALUE -> {
        final Object raw = value.getValue();
        if (raw instanceof Boolean b) {
          pathSummaryWriter.recordBooleanValue(pathNodeKey, b, valueNodeKey);
        }
      }
      case NULL_VALUE -> pathSummaryWriter.recordNullValue(pathNodeKey, valueNodeKey);
      default -> {
        /* non-primitive payload: shouldn't reach the fused path */ }
    }
  }

  /**
   * True for object-record values whose payload is a primitive ({@link NodeKind#STRING_VALUE},
   * {@link NodeKind#NUMBER_VALUE}, {@link NodeKind#BOOLEAN_VALUE}, {@link NodeKind#NULL_VALUE}).
   * Drives fused OBJECT_NAMED_* dispatch in the public {@code insertObjectRecordAs*} entry points.
   */
  private static boolean isPrimitiveValueKind(final NodeKind valueKind) {
    return valueKind == NodeKind.STRING_VALUE || valueKind == NodeKind.NUMBER_VALUE
        || valueKind == NodeKind.BOOLEAN_VALUE || valueKind == NodeKind.NULL_VALUE;
  }

  /**
   * Fused {@code OBJECT_NAMED_*} variant of
   * {@link #insertObjectRecordAsLastChild(String, ObjectRecordValue)}. Walks to the existing last
   * child (when present) and emits the fused record as its right sibling; falls back to
   * {@link #insertObjectRecordWithPrimitiveAsFirstChild} when the object is empty.
   */
  private JsonNodeTrx insertObjectRecordWithPrimitiveAsLastChild(final String key, final ObjectRecordValue<?> value) {
    if (lock != null) {
      lock.lock();
    }
    try {
      checkMutationAccessForInsert();
      final NodeKind kind = getKind();
      if (kind != NodeKind.OBJECT && kind != NodeKind.OBJECT_NAMED_OBJECT) {
        throw new SirixUsageException("Insert is not allowed if current node is not an object node!");
      }
      final StructNode obj = nodeReadOnlyTrx.getStructuralNodeView();
      final long lastChildKey = obj.getLastChildKey();
      if (lastChildKey == Fixed.NULL_NODE_KEY.getStandardProperty()) {
        return insertObjectRecordWithPrimitiveAsFirstChild(key, value);
      }
      final long objectKey = obj.getNodeKey();
      moveTo(lastChildKey);
      try {
        return insertObjectRecordWithPrimitiveAsRightSibling(key, value);
      } catch (final RuntimeException refusal) {
        moveTo(objectKey);
        throw refusal;
      }
    } finally {
      if (lock != null) {
        lock.unlock();
      }
    }
  }

  /**
   * Fused {@code OBJECT_NAMED_*} variant of
   * {@link #insertObjectRecordAsLeftSibling(String, ObjectRecordValue)}. Mirrors
   * {@link #insertObjectRecordWithPrimitiveAsRightSibling} but places the new record to the LEFT of
   * the current cursor.
   */
  private JsonNodeTrx insertObjectRecordWithPrimitiveAsLeftSibling(final String key, final ObjectRecordValue<?> value) {
    if (lock != null) {
      lock.lock();
    }
    try {
      checkMutationAccessForInsert();
      final NodeKind kind = getKind();
      if (!kind.playsObjectKeyRole()) {
        throw new SirixUsageException(
            "Insert is not allowed if current node is not an object-key or named object-primitive node!");
      }

      final byte[] text = preparePrimitiveText(value);
      final QNm name = nameToQNm.qNmFor(key);
      accountMutation();

      final StructNode currentNode = nodeReadOnlyTrx.getStructuralNodeView();
      final long parentKey = currentNode.getParentKey();
      final long rightSibKey = currentNode.getNodeKey();
      final long leftSibKey = currentNode.getLeftSiblingKey();
      final long siblingPathNodeKey = nodeReadOnlyTrx.getPathNodeKey();

      final long pathNodeKey =
          getPathNodeKeyForNamedSibling(rightSibKey, name, kind, siblingPathNodeKey, NodeKind.OBJECT_NAMED_OBJECT);

      final SirixDeweyID id = deweyIDManager.newLeftSiblingID();
      final long nodeKey =
          createFusedObjectNamedNode(key, value, text, parentKey, leftSibKey, rightSibKey, pathNodeKey, id);

      insertAsSibling(nodeKey, parentKey, leftSibKey, rightSibKey, pathNodeKey);
      noteMemberAdded(pathNodeKey, parentKey, nodeKey);

      recordFusedPrimitiveStat(pathNodeKey, value, text, nodeKey);

      if (!nodeHashing.isBulkInsert()) {
        adaptUpdateOperationsForInsert(id, nodeKey);
      }

      if (storeNodeHistory) {
        nodeToRevisionsIndex.addToRecordToRevisionsIndex(nodeKey);
      }

      return this;
    } finally {
      if (lock != null) {
        lock.unlock();
      }
    }
  }

  /**
   * Create a fused OBJECT_NAMED_* node based on the primitive value kind.
   *
   * @param text the bytes of a value given as a {@code String}, from {@link #preparePrimitiveText}
   * @return the new node's key
   * @throws IllegalArgumentException if the value wraps a non-primitive (object / array)
   */
  // Sonar S107: called for every record; an object that carries the parameters would be allocated
  // each time.
  @SuppressWarnings("java:S107")
  private long createFusedObjectNamedNode(final String key, final ObjectRecordValue<?> value,
      final byte @Nullable [] text, final long parentKey, final long leftSibKey, final long rightSibKey,
      final long pathNodeKey, final SirixDeweyID id) {
    final NodeKind valueKind = value.getKind();
    return switch (valueKind) {
      case BOOLEAN_VALUE -> nodeFactory
                                       .createJsonObjectNamedBooleanNode(parentKey, leftSibKey, rightSibKey,
                                           pathNodeKey, key, (Boolean) value.getValue(), id)
                                       .getNodeKey();
      case NUMBER_VALUE -> {
        if (value instanceof PrimitiveNumberValue primitiveNumber) {
          final long primitiveValue = primitiveNumber.primitiveValue();
          yield switch (primitiveNumber.primitiveType()) {
            case PrimitiveNumberValue.INT -> {
              final int intValue = (int) primitiveValue;
              yield nodeFactory.createJsonObjectNamedNumberNode(parentKey, leftSibKey, rightSibKey, pathNodeKey, key,
                  intValue, id).getNodeKey();
            }
            case PrimitiveNumberValue.LONG -> nodeFactory
                                                         .createJsonObjectNamedNumberNode(parentKey, leftSibKey,
                                                             rightSibKey, pathNodeKey, key, primitiveValue, id)
                                                         .getNodeKey();
            case PrimitiveNumberValue.NONE -> nodeFactory.createJsonObjectNamedNumberNode(parentKey, leftSibKey,
                rightSibKey, pathNodeKey, key, primitiveNumber.getValue(), id).getNodeKey();
            default ->
              throw new IllegalArgumentException("Unknown primitive number type: " + primitiveNumber.primitiveType());
          };
        }
        yield nodeFactory.createJsonObjectNamedNumberNode(parentKey, leftSibKey, rightSibKey, pathNodeKey, key,
            (Number) value.getValue(), id).getNodeKey();
      }
      case STRING_VALUE -> {
        // Honour ByteStringValue's (buffer, off, len) slice — the underlying buffer may be a
        // larger reusable scratch shared across records.
        if (value instanceof ByteStringValue bsv) {
          yield nodeFactory.createJsonObjectNamedStringNode(parentKey, leftSibKey, rightSibKey, pathNodeKey, key,
              bsv.getValue(), bsv.getOffset(), bsv.getLength(), id).getNodeKey();
        }
        final byte[] rawValue;
        final Object raw = value.getValue();
        if (text != null) {
          rawValue = text;
        } else if (raw instanceof byte[] utf8) {
          rawValue = utf8;
        } else {
          throw new IllegalStateException("STRING_VALUE payload must be String or byte[], got: " + (raw == null
              ? "null"
              : raw.getClass().getName()));
        }
        yield nodeFactory.createJsonObjectNamedStringNode(parentKey, leftSibKey, rightSibKey, pathNodeKey, key,
            rawValue, id).getNodeKey();
      }
      case NULL_VALUE ->
        nodeFactory.createJsonObjectNamedNullNode(parentKey, leftSibKey, rightSibKey, pathNodeKey, key, id)
                   .getNodeKey();
      default -> throw new IllegalArgumentException(
          "Fused OBJECT_NAMED_* insert requires a primitive value kind, got: " + valueKind);
    };
  }

  @Override
  public JsonNodeTrx insertArrayAsFirstChild() {
    if (lock != null) {
      lock.lock();
    }

    try {
      checkMutationAccessForInsert();
      final NodeKind kind = getKind();
      // OBJECT_NAMED_ARRAY plays the ARRAY role under fusion — its
      // first/last-child slot is the array body, exactly like ARRAY. Accept it.
      rejectBareChildUnderObjectField(kind, "array");
      if (kind != NodeKind.JSON_DOCUMENT && kind != NodeKind.ARRAY && kind != NodeKind.OBJECT_NAMED_ARRAY)
        throw new SirixUsageException(
            "Insert is not allowed if current node is not the document node or an object key node!");

      accountMutation();

      final StructNode currentNode = nodeReadOnlyTrx.getStructuralNodeView();

      final long parentKey = currentNode.getNodeKey();
      final long leftSibKey = Fixed.NULL_NODE_KEY.getStandardProperty();
      final long rightSibKey = currentNode.getFirstChildKey();
      final NodeKind currentKind = currentNode.getKind();

      final long pathNodeKey = getPathNodeKey(parentKey, ARRAY_PATH_QNM, NodeKind.ARRAY);

      final SirixDeweyID id = currentKind == NodeKind.OBJECT_NAMED_OBJECT
          ? deweyIDManager.newRecordValueID()
          : deweyIDManager.newFirstChildID();

      final ArrayNode node = nodeFactory.createJsonArrayNode(parentKey, leftSibKey, rightSibKey, pathNodeKey, id);
      final long nodeKey = node.getNodeKey();

      adaptNodesAndHashesForInsertAsChild(nodeKey, parentKey, leftSibKey, rightSibKey);

      if (indexController.hasAnyPrimitiveIndex()) {
        notifyPrimitiveIndexChange(IndexController.ChangeType.INSERT,
            (ImmutableNode) nodeReadOnlyTrx.getStructuralNodeView(), pathNodeKey);
      }

      if (kind != NodeKind.OBJECT_NAMED_OBJECT && !nodeHashing.isBulkInsert()) {
        adaptUpdateOperationsForInsert(id, nodeKey);
      }

      if (storeNodeHistory) {
        nodeToRevisionsIndex.addToRecordToRevisionsIndex(nodeKey);
      }

      return this;
    } finally {
      if (lock != null) {
        lock.unlock();
      }
    }
  }

  @Override
  public JsonNodeTrx insertArrayAsLastChild() {
    if (lock != null) {
      lock.lock();
    }

    try {
      checkMutationAccessForInsert();
      final NodeKind kind = getKind();
      // OBJECT_NAMED_ARRAY plays the ARRAY role under fusion — its
      // first/last-child slot is the array body, exactly like ARRAY. Accept it.
      rejectBareChildUnderObjectField(kind, "array");
      if (kind != NodeKind.JSON_DOCUMENT && kind != NodeKind.ARRAY && kind != NodeKind.OBJECT_NAMED_ARRAY)
        throw new SirixUsageException(
            "Insert is not allowed if current node is not the document node or an object key node!");

      accountMutation();

      final StructNode currentNode = nodeReadOnlyTrx.getStructuralNodeView();

      final long parentKey = currentNode.getNodeKey();
      final long leftSibKey = currentNode.getLastChildKey();
      final long rightSibKey = Fixed.NULL_NODE_KEY.getStandardProperty();
      final NodeKind currentKind = currentNode.getKind();
      final long firstChildKey = currentNode.getFirstChildKey();

      final long pathNodeKey = getPathNodeKey(parentKey, ARRAY_PATH_QNM, NodeKind.ARRAY);

      final SirixDeweyID id = currentKind == NodeKind.OBJECT_NAMED_OBJECT
          ? deweyIDManager.newRecordValueID()
          : firstChildKey == Fixed.NULL_NODE_KEY.getStandardProperty()
              ? deweyIDManager.newFirstChildID()
              : deweyIDManager.newLastChildID();

      final ArrayNode node = nodeFactory.createJsonArrayNode(parentKey, leftSibKey, rightSibKey, pathNodeKey, id);
      final long nodeKey = node.getNodeKey();

      adaptNodesAndHashesForInsertAsChild(nodeKey, parentKey, leftSibKey, rightSibKey);

      if (indexController.hasAnyPrimitiveIndex()) {
        notifyPrimitiveIndexChange(IndexController.ChangeType.INSERT,
            (ImmutableNode) nodeReadOnlyTrx.getStructuralNodeView(), pathNodeKey);
      }

      if (kind != NodeKind.OBJECT_NAMED_OBJECT && !nodeHashing.isBulkInsert()) {
        adaptUpdateOperationsForInsert(id, nodeKey);
      }

      if (storeNodeHistory) {
        nodeToRevisionsIndex.addToRecordToRevisionsIndex(nodeKey);
      }

      return this;
    } finally {
      if (lock != null) {
        lock.unlock();
      }
    }
  }

  @Override
  public JsonNodeTrx insertArrayAsLeftSibling() {
    if (lock != null) {
      lock.lock();
    }

    try {
      if (nodeHashing.isBulkInsert()) {
        checkAccessAndCommitBulk();
      } else {
        checkMutationAccess();
        checkPrecondition();
        accountMutation();
      }

      final StructNode currentNode = nodeReadOnlyTrx.getStructuralNodeView();

      final long parentKey = currentNode.getParentKey();
      final long leftSibKey = currentNode.getLeftSiblingKey();
      final long rightSibKey = currentNode.getNodeKey();

      moveToParent();
      final long pathNodeKey = getPathNodeKey(rightSibKey, ARRAY_PATH_QNM, NodeKind.ARRAY);
      moveTo(rightSibKey);

      final SirixDeweyID id = deweyIDManager.newLeftSiblingID();

      final ArrayNode node = nodeFactory.createJsonArrayNode(parentKey, leftSibKey, rightSibKey, pathNodeKey, id);
      final long nodeKey = node.getNodeKey();

      insertAsSibling(nodeKey, parentKey, leftSibKey, rightSibKey);

      if (!nodeHashing.isBulkInsert()) {
        adaptUpdateOperationsForInsert(id, nodeKey);
      }

      if (storeNodeHistory) {
        nodeToRevisionsIndex.addToRecordToRevisionsIndex(nodeKey);
      }

      return this;
    } finally {
      if (lock != null) {
        lock.unlock();
      }
    }
  }

  @Override
  public JsonNodeTrx insertArrayAsRightSibling() {
    if (lock != null) {
      lock.lock();
    }

    try {
      if (nodeHashing.isBulkInsert()) {
        checkAccessAndCommitBulk();
      } else {
        checkMutationAccess();
        checkPrecondition();
        accountMutation();
      }

      final StructNode currentNode = nodeReadOnlyTrx.getStructuralNodeView();

      final long parentKey = currentNode.getParentKey();
      final long leftSibKey = currentNode.getNodeKey();
      final long rightSibKey = currentNode.getRightSiblingKey();

      moveToParent();
      final long pathNodeKey = getPathNodeKey(leftSibKey, ARRAY_PATH_QNM, NodeKind.ARRAY);
      moveTo(leftSibKey);

      final SirixDeweyID id = deweyIDManager.newRightSiblingID();

      final ArrayNode node = nodeFactory.createJsonArrayNode(parentKey, leftSibKey, rightSibKey, pathNodeKey, id);
      final long nodeKey = node.getNodeKey();

      insertAsSibling(nodeKey, parentKey, leftSibKey, rightSibKey);

      if (!nodeHashing.isBulkInsert()) {
        adaptUpdateOperationsForInsert(id, nodeKey);
      }

      if (storeNodeHistory) {
        nodeToRevisionsIndex.addToRecordToRevisionsIndex(nodeKey);
      }

      return this;
    } finally {
      if (lock != null) {
        lock.unlock();
      }
    }
  }

  @Override
  public JsonNodeTrx replaceObjectRecordValue(ObjectRecordValue<?> value) {
    requireNonNull(value);

    if (lock != null) {
      lock.lock();
    }

    try {
      checkMutationAccess();
      final NodeKind kind = getKind();

      if (!kind.playsObjectKeyRole())
        throw new SirixUsageException("Replacing is only permitted for record object key nodes.");

      // Phase 4: every record reaching this point is a fused OBJECT_NAMED_* (kindIds 48-53).
      // The fused record IS both the field name and the value (primitive leaves carry inline
      // payload; structural variants carry a name + nested subtree). Replacing the value means
      // remove + re-emit at the same anchor with the new value. A same-kind primitive update
      // takes the fast path so the fused record keeps its nodeKey (preserving node identity
      // for sdb:item-history, indexes, and temporal axes — without this, {@code replace json
      // value} on a fused field would mint a new physical node and break "track a single
      // field's history" workflows).
      if (updateObjectRecordValue(kind, value)) {
        return this;
      }

      // The new text can be refused, so it is encoded while the old field is still there (TXN-921).
      final NodeKind valueKind = value.getKind();
      final byte[] text = valueKind == NodeKind.OBJECT || valueKind == NodeKind.ARRAY
          ? null
          : preparePrimitiveText(value);
      final ObjectRecordValue<?> newValue = text == null
          ? value
          : new ByteStringValue(text);
      accountMutation();
      final long nodeKey = getNodeKey();
      final String keyName = getName().getLocalName();
      final DiffTuple pending = updateOperationsUnordered.get(nodeKey);
      final long oldValueNodeKey = pending != null && pending.getDiff() == DiffFactory.DiffType.REPLACEDNEW
          ? pending.getOldNodeKey()
          : nodeKey;
      final boolean hasLeft = hasLeftSibling();
      final long anchorKey = hasLeft
          ? getLeftSiblingKey()
          : getParentKey();
      final InsertPosition insertPos = hasLeft
          ? InsertPosition.AS_RIGHT_SIBLING
          : InsertPosition.AS_FIRST_CHILD;
      // Compound operation: remove + insert must not be split by an auto-commit (#1062) — a
      // mid-replace commit would durably persist a tree with the field removed but not yet
      // re-inserted, and its reInstantiate would wipe the update-operation maps so the
      // REPLACEDNEW tuple recorded below references an unresolvable oldNodeKey.
      beginCompoundOperation();
      try {
        canRemoveValue = true;
        remove();
        moveTo(anchorKey);
        if (insertPos == InsertPosition.AS_FIRST_CHILD) {
          insertObjectRecordAsFirstChild(keyName, newValue);
        } else {
          insertObjectRecordAsRightSibling(keyName, newValue);
        }
        adaptUpdateOperationsForReplace(getDeweyID(), oldValueNodeKey, getNodeKey());
      } finally {
        endCompoundOperation();
      }
      return this;
    } finally {
      if (lock != null) {
        lock.unlock();
      }
    }
  }

  private boolean updateObjectRecordValue(final NodeKind kind, final ObjectRecordValue<?> value) {
    if (kind == NodeKind.OBJECT_NAMED_STRING && value instanceof StringValue sv) {
      setStringValue(sv.getValue());
      return true;
    }
    if (kind == NodeKind.OBJECT_NAMED_NUMBER && value instanceof NumberValue nv) {
      setNumberValue(nv.getValue());
      return true;
    }
    if (kind == NodeKind.OBJECT_NAMED_BOOLEAN && value instanceof BooleanValue bv) {
      setBooleanValue(bv.getValue());
      return true;
    }
    if (kind == NodeKind.OBJECT_NAMED_NULL && value instanceof NullValue) {
      accountMutation();
      return true;
    }
    return false;
  }

  @Override
  public JsonNodeTrx insertStringValueAsFirstChild(final String value) {
    requireNonNull(value);
    return insertPrimitiveAsChild(PrimitiveNodeType.STRING, getBytes(value), null, false, true, true);
  }

  @Override
  public JsonNodeTrx insertStringValueAsLastChild(final String value) {
    requireNonNull(value);
    return insertPrimitiveAsChild(PrimitiveNodeType.STRING, getBytes(value), null, false, true, false);
  }

  @Override
  public JsonNodeTrx insertStringValueAsFirstChild(final byte[] utf8Value) {
    requireNonNull(utf8Value);
    return insertPrimitiveAsChild(PrimitiveNodeType.STRING, utf8Value, null, false, true, true);
  }

  @Override
  public JsonNodeTrx insertStringValueAsLastChild(final byte[] utf8Value) {
    requireNonNull(utf8Value);
    return insertPrimitiveAsChild(PrimitiveNodeType.STRING, utf8Value, null, false, true, false);
  }

  private long getPathNodeKey(StructNode structNode) {
    final long pathNodeKey;
    final NodeKind kind = structNode.getKind();

    if (kind == NodeKind.ARRAY) {
      pathNodeKey = ((ArrayNode) structNode).getPathNodeKey();
    } else if (kind == NodeKind.OBJECT_NAMED_NUMBER) {
      // iter#30 fused leaf — pathNodeKey lives on the fused record itself.
      pathNodeKey = ((ObjectNamedNumberNode) structNode).getPathNodeKey();
    } else if (kind == NodeKind.OBJECT_NAMED_STRING) {
      pathNodeKey = ((ObjectNamedStringNode) structNode).getPathNodeKey();
    } else if (kind == NodeKind.OBJECT_NAMED_BOOLEAN) {
      pathNodeKey = ((ObjectNamedBooleanNode) structNode).getPathNodeKey();
    } else if (kind == NodeKind.OBJECT_NAMED_NULL) {
      pathNodeKey = ((ObjectNamedNullNode) structNode).getPathNodeKey();
    } else if (kind == NodeKind.OBJECT_NAMED_OBJECT) {
      // iter#32 P2 structural fused — pathNodeKey on the fused record.
      pathNodeKey = ((ObjectNamedObjectNode) structNode).getPathNodeKey();
    } else if (kind == NodeKind.OBJECT_NAMED_ARRAY) {
      pathNodeKey = ((ObjectNamedArrayNode) structNode).getPathNodeKey();
    } else if (kind == NodeKind.JSON_DOCUMENT) {
      pathNodeKey = 0;
    } else {
      pathNodeKey = -1;
    }
    return pathNodeKey;
  }

  private void adaptNodesAndHashesForInsertAsChild(final long nodeKey, final long parentKey, final long leftSibKey,
      final long rightSibKey) {
    // Pass structural keys directly — eliminates moveTo before adaptForInsert.
    // Old code did: moveTo(nodeKey) → adaptForInsert(getStructuralNodeView()) → moveTo(nodeKey) → hash.
    // New code: adaptForInsert(keys) → hash(nodeKey) → moveTo(nodeKey).
    // Net: eliminated 1 moveTo (the first one before adaptForInsert).
    final JsonHashingMutation hashes = beginInsertHashes(parentKey, rightSibKey);
    adaptForInsert(nodeKey, parentKey, leftSibKey, rightSibKey, false);
    if (hashes != null) {
      hashes.addNewLeaf(nodeKey);
      hashes.finish();
    } else {
      countInsertedRecord(parentKey);
    }
    // Restore cursor to new node only if hashing did not already do so (HashType.NONE path).
    if (nodeReadOnlyTrx.getNodeKey() != nodeKey) {
      moveToJustInsertedNode(nodeKey);
    }
    markFreshlyInsertedCursor(nodeKey);
  }

  /**
   * Counts without hashes: one counted record (a leaf or an empty container) joined
   * {@code parentKey}'s chain. A streaming import that does not hash per insert counts its records in
   * one pass afterwards instead.
   */
  private void countInsertedRecord(final long parentKey) {
    if (countsPerOperation()) {
      countMaintenance.add(storageEngineWriter, parentKey, 1);
    }
  }

  /**
   * @return {@code true} if this operation maintains counts itself: no hash walk, no deferred pass
   */
  private boolean countsPerOperation() {
    return countMaintenance.isEnabled() && (!nodeHashing.isBulkInsert() || nodeHashing.isAutoCommit());
  }

  /** Counts without hashes: a subtree of {@code size} counted records changed its parent. */
  private void countMovedSubtree(final long oldParentKey, final long newParentKey, final long size) {
    if (oldParentKey == newParentKey || !countsPerOperation()) {
      return;
    }
    // Both chains at once: a common ancestor has a net delta of zero and is not modified.
    beginCountedOperation();
    try {
      countMaintenance.add(storageEngineWriter, oldParentKey, -size);
      countMaintenance.add(storageEngineWriter, newParentKey, size);
    } finally {
      endCountedOperation();
    }
  }

  private @Nullable JsonHashingMutation beginInsertHashes(final long parent, final long right) {
    if (nodeHashing.isBulkInsert() && !nodeHashing.isAutoCommit()) {
      return null;
    }
    final JsonHashingMutation hashes = ((JsonNodeHashing) nodeHashing).mutation();
    if (!hashes.begin()) {
      return null;
    }
    // No own hash covers the right sibling key (TXN-909), so the left neighbour's hash stays as it is.
    hashes.capturePath(parent);
    hashes.capturePath(right);
    return hashes;
  }

  @Override
  public JsonNodeTrx insertStringValueAsLeftSibling(final String value) {
    requireNonNull(value);
    return insertPrimitiveAsSibling(PrimitiveNodeType.STRING, getBytes(value), null, false, true);
  }

  @Override
  public JsonNodeTrx insertStringValueAsRightSibling(final String value) {
    requireNonNull(value);
    return insertPrimitiveAsSibling(PrimitiveNodeType.STRING, getBytes(value), null, false, false);
  }

  @Override
  public JsonNodeTrx insertStringValueAsLeftSibling(final byte[] utf8Value) {
    requireNonNull(utf8Value);
    return insertPrimitiveAsSibling(PrimitiveNodeType.STRING, utf8Value, null, false, true);
  }

  @Override
  public JsonNodeTrx insertStringValueAsRightSibling(final byte[] utf8Value) {
    requireNonNull(utf8Value);
    return insertPrimitiveAsSibling(PrimitiveNodeType.STRING, utf8Value, null, false, false);
  }

  @Override
  public JsonNodeTrx insertStringValueAsFirstChild(final byte[] buf, final int off, final int len) {
    requireNonNull(buf);
    Objects.checkFromIndexSize(off, len, buf.length);
    return insertPrimitiveAsChild(PrimitiveNodeType.STRING, buf, off, len, null, false, true, true);
  }

  @Override
  public JsonNodeTrx insertStringValueAsLastChild(final byte[] buf, final int off, final int len) {
    requireNonNull(buf);
    Objects.checkFromIndexSize(off, len, buf.length);
    return insertPrimitiveAsChild(PrimitiveNodeType.STRING, buf, off, len, null, false, true, false);
  }

  @Override
  public JsonNodeTrx insertStringValueAsLeftSibling(final byte[] buf, final int off, final int len) {
    requireNonNull(buf);
    Objects.checkFromIndexSize(off, len, buf.length);
    return insertPrimitiveAsSibling(PrimitiveNodeType.STRING, buf, off, len, null, false, true);
  }

  @Override
  public JsonNodeTrx insertStringValueAsRightSibling(final byte[] buf, final int off, final int len) {
    requireNonNull(buf);
    Objects.checkFromIndexSize(off, len, buf.length);
    return insertPrimitiveAsSibling(PrimitiveNodeType.STRING, buf, off, len, null, false, false);
  }

  @Override
  public JsonNodeTrx insertBooleanValueAsFirstChild(boolean value) {
    return insertPrimitiveAsChild(PrimitiveNodeType.BOOLEAN, null, null, value, true, true);
  }

  @Override
  public JsonNodeTrx insertBooleanValueAsLastChild(boolean value) {
    return insertPrimitiveAsChild(PrimitiveNodeType.BOOLEAN, null, null, value, true, false);
  }

  @Override
  public JsonNodeTrx insertBooleanValueAsLeftSibling(boolean value) {
    return insertPrimitiveAsSibling(PrimitiveNodeType.BOOLEAN, null, null, value, true);
  }

  @Override
  public JsonNodeTrx insertBooleanValueAsRightSibling(boolean value) {
    return insertPrimitiveAsSibling(PrimitiveNodeType.BOOLEAN, null, null, value, false);
  }

  private void checkPrecondition() {
    if (!nodeHashing.isBulkInsert()) {
      final NodeKind pk = getParentKind();
      if (pk != NodeKind.ARRAY && pk != NodeKind.OBJECT_NAMED_ARRAY) {
        throw new SirixUsageException(INSERT_NOT_ALLOWED_SINCE_PARENT_NOT_IN_AN_ARRAY_NODE);
      }
    }
  }

  private void insertAsSibling(final long nodeKey, final long parentKey, final long leftSibKey,
      final long rightSibKey) {
    insertAsSibling(nodeKey, parentKey, leftSibKey, rightSibKey, false, UNKNOWN_NOTIFICATION_PATH_NODE_KEY);
  }

  private void insertAsSibling(final long nodeKey, final long parentKey, final long leftSibKey, final long rightSibKey,
      final boolean useParentPathNodeKeyIfAvailable) {
    insertAsSibling(nodeKey, parentKey, leftSibKey, rightSibKey, useParentPathNodeKeyIfAvailable,
        UNKNOWN_NOTIFICATION_PATH_NODE_KEY);
  }

  /**
   * Link a named sibling whose exact path node key was already resolved by its caller. Notification
   * is deliberately owned here: one physical fused record produces exactly one INSERT callback, and
   * the caller must not emit a second callback after this method returns.
   */
  private void insertAsSibling(final long nodeKey, final long parentKey, final long leftSibKey, final long rightSibKey,
      final long notificationPathNodeKey) {
    insertAsSibling(nodeKey, parentKey, leftSibKey, rightSibKey, false, notificationPathNodeKey);
  }

  private void insertAsSibling(final long nodeKey, final long parentKey, final long leftSibKey, final long rightSibKey,
      final boolean useParentPathNodeKeyIfAvailable, final long knownNotificationPathNodeKey) {
    final boolean notifyPrimitiveIndexes = indexController.hasAnyPrimitiveIndex();
    final boolean resolveParentPathNodeKey =
        useParentPathNodeKeyIfAvailable && notifyPrimitiveIndexes && buildPathSummary;
    final JsonHashingMutation hashes = beginInsertHashes(parentKey, rightSibKey);
    final long parentPathNodeKey =
        adaptForInsert(nodeKey, parentKey, leftSibKey, rightSibKey, resolveParentPathNodeKey);
    if (hashes != null) {
      hashes.addNewLeaf(nodeKey);
      hashes.finish();
    } else {
      countInsertedRecord(parentKey);
    }
    if (nodeReadOnlyTrx.getNodeKey() != nodeKey) {
      moveToJustInsertedNode(nodeKey);
    }

    if (notifyPrimitiveIndexes) {
      final long pathNodeKey;
      if (knownNotificationPathNodeKey != UNKNOWN_NOTIFICATION_PATH_NODE_KEY) {
        pathNodeKey = knownNotificationPathNodeKey;
      } else if (buildPathSummary) {
        if (resolveParentPathNodeKey && parentPathNodeKey != -1) {
          pathNodeKey = parentPathNodeKey;
        } else {
          moveToParentObjectKeyArrayOrDocumentRoot();
          pathNodeKey = getPathNodeKey(nodeReadOnlyTrx.getStructuralNodeView());
          if (nodeReadOnlyTrx.getNodeKey() != nodeKey) {
            nodeReadOnlyTrx.moveTo(nodeKey);
          }
        }
      } else {
        pathNodeKey = 0;
      }
      notifyPrimitiveIndexChange(IndexController.ChangeType.INSERT,
          (ImmutableNode) nodeReadOnlyTrx.getStructuralNodeView(), pathNodeKey);
    }

    markFreshlyInsertedCursor(nodeKey);
  }

  /**
   * Enumeration of primitive node types to avoid lambda allocation on the insert hot path.
   */
  private enum PrimitiveNodeType {
    STRING, NUMBER, BOOLEAN, NULL
  }

  /**
   * Record a primitive value observation in the PathSummary statistics for the path identified by
   * {@code pathNodeKey}. No-op when stats are disabled, the path node key is non-positive, or the
   * PathSummaryWriter is null (resource without summary).
   *
   * <p>
   * For STRING values, avoids an extra {@code byte[]} allocation when the offset is 0 and the length
   * matches the full array (the common case).
   */
  private void recordPrimitiveStat(final long pathNodeKey, final PrimitiveNodeType type, final byte[] stringValue,
      final int stringOff, final int stringLen, final Number numberValue, final boolean booleanValue,
      final long valueNodeKey) {
    if (pathSummaryWriter == null || pathNodeKey <= 0) {
      return;
    }
    switch (type) {
      case STRING -> {
        if (stringValue == null) {
          return;
        }
        if (stringOff == 0 && stringLen == stringValue.length) {
          pathSummaryWriter.recordValue(pathNodeKey, stringValue, valueNodeKey);
        } else {
          pathSummaryWriter.recordValue(pathNodeKey, Arrays.copyOfRange(stringValue, stringOff, stringOff + stringLen),
              valueNodeKey);
        }
      }
      case NUMBER -> {
        if (numberValue != null) {
          recordNumericPathStat(pathNodeKey, numberValue, valueNodeKey);
        }
      }
      case BOOLEAN -> pathSummaryWriter.recordBooleanValue(pathNodeKey, booleanValue, valueNodeKey);
      case NULL -> pathSummaryWriter.recordNullValue(pathNodeKey, valueNodeKey);
    }
  }


  /**
   * Create a sibling node (child of array) based on primitive type. For STRING type, uses
   * (stringValue, stringOff, stringLen); other types ignore off/len.
   */
  private StructNode createSiblingNode(final PrimitiveNodeType type, final long parentKey, final long leftSibKey,
      final long rightSibKey, final byte[] stringValue, final int stringOff, final int stringLen,
      final Number numberValue, final boolean booleanValue, final SirixDeweyID id) {
    return switch (type) {
      case STRING -> nodeFactory.createJsonStringNode(parentKey, leftSibKey, rightSibKey, stringValue, stringOff,
          stringLen, useTextCompression, id);
      case NUMBER -> nodeFactory.createJsonNumberNode(parentKey, leftSibKey, rightSibKey, numberValue, id);
      case BOOLEAN -> nodeFactory.createJsonBooleanNode(parentKey, leftSibKey, rightSibKey, booleanValue, id);
      case NULL -> nodeFactory.createJsonNullNode(parentKey, leftSibKey, rightSibKey, id);
    };
  }

  private JsonNodeTrx insertPrimitiveAsChild(final PrimitiveNodeType type, final byte[] stringValue,
      final Number numberValue, final boolean booleanValue, final boolean notifyIndex, final boolean isFirstChild) {
    return insertPrimitiveAsChild(type, stringValue, 0, stringValue != null
        ? stringValue.length
        : 0, numberValue, booleanValue, notifyIndex, isFirstChild);
  }

  private JsonNodeTrx insertPrimitiveAsChild(final PrimitiveNodeType type, final byte[] stringValue,
      final int stringOff, final int stringLen, final Number numberValue, final boolean booleanValue,
      final boolean notifyIndex, final boolean isFirstChild) {
    if (lock != null) {
      lock.lock();
    }

    try {
      checkMutationAccessForInsert();
      final NodeKind kind = getKind();

      if (kind == NodeKind.OBJECT_NAMED_OBJECT) {
        throw new SirixUsageException(
            "Inserting a primitive value as the child of an OBJECT_KEY is no longer supported. "
                + "Use insertObjectRecordWithPrimitiveAs* to emit a fused OBJECT_NAMED_* record.");
      }

      if (kind != NodeKind.ARRAY && kind != NodeKind.JSON_DOCUMENT && kind != NodeKind.OBJECT_NAMED_ARRAY) {
        throw new SirixUsageException("Insert is not allowed if current node is not an array-node!");
      }

      accountMutation();

      final StructNode structNode = nodeReadOnlyTrx.getStructuralNodeView();
      final boolean pathStatsEnabled = pathSummaryWriter != null && pathSummaryWriter.isPathStatisticsEnabled();
      final long pathNodeKey = (notifyIndex && indexController.hasAnyPrimitiveIndex()) || pathStatsEnabled
          ? getPathNodeKey(structNode)
          : 0;
      final long parentKey = structNode.getNodeKey();
      final long firstChildKey = structNode.getFirstChildKey();
      final long lastChildKey = structNode.getLastChildKey();

      final SirixDeweyID id;
      final StructNode node;
      final long leftSibKey;
      final long rightSibKey;
      if (isFirstChild) {
        id = deweyIDManager.newFirstChildID();
        leftSibKey = Fixed.NULL_NODE_KEY.getStandardProperty();
        rightSibKey = firstChildKey;
        node = createSiblingNode(type, parentKey, leftSibKey, rightSibKey, stringValue, stringOff, stringLen,
            numberValue, booleanValue, id);
      } else {
        id = firstChildKey == Fixed.NULL_NODE_KEY.getStandardProperty()
            ? deweyIDManager.newFirstChildID()
            : deweyIDManager.newLastChildID();
        leftSibKey = lastChildKey;
        rightSibKey = Fixed.NULL_NODE_KEY.getStandardProperty();
        node = createSiblingNode(type, parentKey, leftSibKey, rightSibKey, stringValue, stringOff, stringLen,
            numberValue, booleanValue, id);
      }

      final long nodeKey = node.getNodeKey();

      adaptNodesAndHashesForInsertAsChild(nodeKey, parentKey, leftSibKey, rightSibKey);

      if (notifyIndex && indexController.hasAnyPrimitiveIndex()) {
        notifyPrimitiveIndexChange(IndexController.ChangeType.INSERT,
            (ImmutableNode) nodeReadOnlyTrx.getStructuralNodeView(), pathNodeKey);
      }

      if (pathStatsEnabled) {
        recordPrimitiveStat(pathNodeKey, type, stringValue, stringOff, stringLen, numberValue, booleanValue, nodeKey);
      }

      if (!nodeHashing.isBulkInsert()) {
        adaptUpdateOperationsForInsert(id, nodeKey);
      }

      if (storeNodeHistory) {
        nodeToRevisionsIndex.addToRecordToRevisionsIndex(nodeKey);
      }

      return this;
    } finally {
      if (lock != null) {
        lock.unlock();
      }
    }
  }

  private JsonNodeTrx insertPrimitiveAsSibling(final PrimitiveNodeType type, final byte[] stringValue,
      final Number numberValue, final boolean booleanValue, final boolean isLeftSibling) {
    return insertPrimitiveAsSibling(type, stringValue, 0, stringValue != null
        ? stringValue.length
        : 0, numberValue, booleanValue, isLeftSibling);
  }

  private JsonNodeTrx insertPrimitiveAsSibling(final PrimitiveNodeType type, final byte[] stringValue,
      final int stringOff, final int stringLen, final Number numberValue, final boolean booleanValue,
      final boolean isLeftSibling) {
    if (lock != null) {
      lock.lock();
    }

    try {
      if (nodeHashing.isBulkInsert()) {
        checkAccessAndCommitBulk();
      } else {
        checkMutationAccess();
        checkPrecondition();
        accountMutation();
      }

      final StructNode currentNode = nodeReadOnlyTrx.getStructuralNodeView();
      final long parentKey = currentNode.getParentKey();

      final long leftSibKey;
      final long rightSibKey;
      final SirixDeweyID id;
      if (isLeftSibling) {
        leftSibKey = currentNode.getLeftSiblingKey();
        rightSibKey = currentNode.getNodeKey();
        id = deweyIDManager.newLeftSiblingID();
      } else {
        leftSibKey = currentNode.getNodeKey();
        rightSibKey = currentNode.getRightSiblingKey();
        id = deweyIDManager.newRightSiblingID();
      }

      final StructNode node = createSiblingNode(type, parentKey, leftSibKey, rightSibKey, stringValue, stringOff,
          stringLen, numberValue, booleanValue, id);
      final long nodeKey = node.getNodeKey();

      insertAsSibling(nodeKey, parentKey, leftSibKey, rightSibKey, true);

      // Sibling-inserted primitives historically fired NO index notification
      // (unlike the as-child path) — value-indexed and listener-maintained
      // indexes silently missed array elements. Notify with the parent
      // container's path-class key, matching the as-child convention.
      if (indexController.hasAnyPrimitiveIndex()) {
        nodeReadOnlyTrx.moveTo(parentKey);
        final long parentPathNodeKey = getPathNodeKey(nodeReadOnlyTrx.getStructuralNodeView());
        nodeReadOnlyTrx.moveTo(nodeKey);
        notifyPrimitiveIndexChange(IndexController.ChangeType.INSERT,
            (ImmutableNode) nodeReadOnlyTrx.getStructuralNodeView(), parentPathNodeKey);
      }

      if (pathSummaryWriter != null && pathSummaryWriter.isPathStatisticsEnabled()) {
        // Stats live on the parent container's path node (OBJECT_KEY / ARRAY); fetch
        // via a short cursor walk so we don't need to teach StructNode about paths.
        nodeReadOnlyTrx.moveTo(parentKey);
        final long parentPathNodeKey = getPathNodeKey(nodeReadOnlyTrx.getStructuralNodeView());
        nodeReadOnlyTrx.moveTo(nodeKey);
        recordPrimitiveStat(parentPathNodeKey, type, stringValue, stringOff, stringLen, numberValue, booleanValue,
            nodeKey);
      }

      if (!nodeHashing.isBulkInsert()) {
        adaptUpdateOperationsForInsert(id, nodeKey);
      }

      if (storeNodeHistory) {
        nodeToRevisionsIndex.addToRecordToRevisionsIndex(nodeKey);
      }

      return this;
    } finally {
      if (lock != null) {
        lock.unlock();
      }
    }
  }

  @Override
  public JsonNodeTrx insertNumberValueAsFirstChild(Number value) {
    JsonNumber.requireStorable(value);
    return insertPrimitiveAsChild(PrimitiveNodeType.NUMBER, null, value, false, true, true);
  }

  @Override
  public JsonNodeTrx insertNumberValueAsLastChild(Number value) {
    JsonNumber.requireStorable(value);
    return insertPrimitiveAsChild(PrimitiveNodeType.NUMBER, null, value, false, true, false);
  }

  @Override
  public JsonNodeTrx insertNumberValueAsLeftSibling(Number value) {
    JsonNumber.requireStorable(value);
    return insertPrimitiveAsSibling(PrimitiveNodeType.NUMBER, null, value, false, true);
  }

  @Override
  public JsonNodeReadOnlyTrx nodeReadOnlyTrxDelegate() {
    return nodeReadOnlyTrx;
  }

  /**
   * Elide the streaming shredder's immediate move back to the node an insert just returned.
   *
   * <p>
   * This is intentionally narrower than a general write-cursor self-move shortcut. The shared marker
   * proves that no mutation or writer replacement occurred since insertion, while the current-key
   * check proves that the physical cursor is presently rebound to the marked node. Forwarded
   * navigation may preserve the marker, including an away-and-back sequence; that is safe because the
   * normal navigation back has already re-established the current binding.
   * </p>
   */
  @Override
  public boolean moveTo(final long key) {
    if (consumeFreshlyInsertedSelfMove(key)) {
      nodeReadOnlyTrx.prepareForApprovedSelfMove();
      return true;
    }
    return nodeReadOnlyTrx.moveTo(key);
  }

  @Override
  public JsonNodeTrx insertNumberValueAsRightSibling(Number value) {
    JsonNumber.requireStorable(value);
    return insertPrimitiveAsSibling(PrimitiveNodeType.NUMBER, null, value, false, false);
  }

  @Override
  public JsonNodeTrx insertNullValueAsFirstChild() {
    // notifyIndex=true: value-indexed listeners filter NULL_VALUE out, but
    // listener-maintained indexes (projection) must see the element — a
    // null row is a record of a projected array.
    return insertPrimitiveAsChild(PrimitiveNodeType.NULL, null, null, false, true, true);
  }

  @Override
  public JsonNodeTrx insertNullValueAsLastChild() {
    return insertPrimitiveAsChild(PrimitiveNodeType.NULL, null, null, false, true, false);
  }

  @Override
  public JsonNodeTrx insertNullValueAsLeftSibling() {
    return insertPrimitiveAsSibling(PrimitiveNodeType.NULL, null, null, false, true);
  }

  @Override
  public JsonNodeTrx insertNullValueAsRightSibling() {
    return insertPrimitiveAsSibling(PrimitiveNodeType.NULL, null, null, false, false);
  }

  /**
   * Get a byte-array from a value.
   *
   * @param value the value
   * @return byte-array representation of {@code pValue}
   * @throws SirixUsageException if the value holds half a surrogate pair
   */
  private static byte[] getBytes(final String value) {
    return Utf8.encode(value);
  }

  /**
   * Validates the primitive carrier before mutation (TXN-921) and encodes a String payload. Returns
   * {@code null} when no text encoding is required.
   */
  private static byte @Nullable [] preparePrimitiveText(final ObjectRecordValue<?> value) {
    switch (value.getKind()) {
      case STRING_VALUE -> {
        if (value instanceof ByteStringValue bytes) {
          Objects.checkFromIndexSize(bytes.getOffset(), bytes.getLength(), bytes.getValue().length);
        } else {
          final Object raw = value.getValue();
          if (raw instanceof String text) {
            return Utf8.encode(text);
          }
          if (!(raw instanceof byte[])) {
            throw new IllegalArgumentException("STRING_VALUE payload must be String or byte[]");
          }
        }
      }
      case NUMBER_VALUE -> {
        if (value instanceof PrimitiveNumberValue number) {
          switch (number.primitiveType()) {
            case PrimitiveNumberValue.INT -> {
              final long intValue = number.primitiveValue();
              if ((int) intValue != intValue) {
                throw new IllegalArgumentException("Primitive INT carrier value is outside the int range: " + intValue);
              }
            }
            case PrimitiveNumberValue.LONG -> {
            }
            case PrimitiveNumberValue.NONE -> JsonNumber.requireStorable(number.getValue());
            default -> throw new IllegalArgumentException("Unknown primitive number type: " + number.primitiveType());
          }
        } else if (!(value instanceof NumberValue)) {
          JsonNumber.requireStorable((Number) value.getValue());
        }
      }
      case BOOLEAN_VALUE -> requireNonNull((Boolean) value.getValue());
      case NULL_VALUE -> {
      }
      default ->
        throw new IllegalArgumentException("Fused object record requires a primitive value kind: " + value.getKind());
    }
    return null;
  }

  /**
   * The moved subtree is linked at its new place, and its records still have their old path classes.
   */
  private void adaptPathsForMove(final long movedNodeKey, final long formerParentKey, final long newParentKey) {
    final boolean member = nodeReadOnlyTrx.getKind().playsObjectKeyRole();
    if (member) {
      pathSummaryWriter.memberRemoved(nodeReadOnlyTrx.getPathNodeKey(), formerParentKey);
    }
    pathSummaryWriter.adaptPathForMovedSubtree(movedNodeKey);
    if (member) {
      nodeReadOnlyTrx.moveTo(movedNodeKey);
      noteMemberAdded(nodeReadOnlyTrx.getPathNodeKey(), newParentKey, movedNodeKey);
    }
  }

  @Override
  public JsonNodeTrx moveSubtreeToFirstChild(final long fromKey) {
    if (lock != null) {
      lock.lock();
    }

    long pendingStructuralChange = -1L;
    boolean structuralSurgeryStarted = false;
    try {
      checkMutationAccess();
      if (fromKey < 0 || fromKey > getMaxNodeKey()) {
        throw new IllegalArgumentException("Argument must be a valid node key!");
      }
      if (fromKey == getNodeKey()) {
        throw new IllegalArgumentException("Can't move itself to first child of itself!");
      }

      final DataRecord node = storageEngineWriter.getRecord(fromKey, IndexType.DOCUMENT, -1);
      if (node == null) {
        throw new IllegalStateException("Node to move must exist!");
      }

      if (node instanceof StructNode toMove) {
        final NodeKind anchorKind = getKind();
        // play the
        // OBJECT/ARRAY role under fusion, so admit them as valid move anchors.
        if (anchorKind != NodeKind.OBJECT && anchorKind != NodeKind.ARRAY && anchorKind != NodeKind.OBJECT_NAMED_OBJECT
            && anchorKind != NodeKind.JSON_DOCUMENT && anchorKind != NodeKind.OBJECT_NAMED_OBJECT
            && anchorKind != NodeKind.OBJECT_NAMED_ARRAY) {
          throw new SirixUsageException(
              "Move is not allowed if the anchor node is not an OBJECT, ARRAY, OBJECT_KEY, or JSON_DOCUMENT node!");
        }

        checkMoveAncestors(toMove);
        // Read now what lies in the page: the check may commit or flush, which releases the page the
        // record was read from, and the first link the move changes may make that page grow and give
        // its frame back. Later only the node key and the DeweyID are read, which are no part of it.
        final long originalParentKey = toMove.getParentKey();
        final long formerLeftSiblingKey = toMove.getLeftSiblingKey();
        final long formerRightSiblingKey = toMove.getRightSiblingKey();
        final long subtreeSize = toMove.getDescendantCount() + 1;
        if (getFirstChildKey() != fromKey) {
          indexController.validateStructuralChange();
        }
        accountMutation();

        final StructNode nodeAnchor = nodeReadOnlyTrx.getStructuralNode();

        if (nodeAnchor.getFirstChildKey() != toMove.getNodeKey()) {
          pendingStructuralChange = toMove.getNodeKey();
          indexController.notifyBeforeStructuralChange(toMove.getNodeKey());
          structuralSurgeryStarted = true;
          final JsonHashingMutation hashes = beginMoveHashes(toMove.getNodeKey(), originalParentKey,
              formerRightSiblingKey, nodeAnchor, MovePosition.AS_FIRST_CHILD);
          // Past every validation and the no-op guard, so only a move that REALLY happens touches
          // the statistics -- a rejected or no-op move used to permanently disable summary-served
          // aggregates for whole path subtrees. This pass subtracts the subtree from the paths it
          // sits under NOW; the matching re-attach runs after the path summary has been adapted.
          transferPathStatsForMovedSubtree(toMove, false);
          final long movedSize = hashes == null && countsPerOperation()
              ? subtreeSize
              : 0;
          final long newParentKey = nodeAnchor.getNodeKey();
          // Capture position identity BEFORE the move for the update-operations tuples (#1074).
          final long movedNodeKey = toMove.getNodeKey();
          final SirixDeweyID oldDeweyID = storeDeweyIDs()
              ? toMove.getDeweyID()
              : null;

          // Structural surgery: per-node move notifications are incomplete
          // (plain containers and value elements fire none, and a moved-out
          // record keeps existing) — listeners needing complete attribution
          // can reject before the surgery starts.
          // Adapt index-structures (before move).
          notifySubtreeIndexChange(movedNodeKey, IndexController.ChangeType.DELETE);

          // Adapt pointers (no text node merging for JSON).
          adaptForMove(movedNodeKey, originalParentKey, formerLeftSiblingKey, formerRightSiblingKey, nodeAnchor,
              MovePosition.AS_FIRST_CHILD);
          nodeReadOnlyTrx.moveTo(toMove.getNodeKey());

          // Re-attribute every path-bearing record, including anonymous and fused arrays.
          if (buildPathSummary && originalParentKey != nodeAnchor.getNodeKey()) {
            adaptPathsForMove(movedNodeKey, originalParentKey, newParentKey);
          }

          // Adapt index-structures (after move).
          notifySubtreeIndexChange(movedNodeKey, IndexController.ChangeType.INSERT);

          // Re-attach the subtree's value observations under the paths it now has. Must run after
          // the path summary adaptation above, since that is what gives the records their new
          // pathNodeKeys.
          transferPathStatsForMovedSubtree(toMove, true);

          // Compute and assign new DeweyIDs.
          if (storeDeweyIDs()) {
            nodeReadOnlyTrx.moveTo(movedNodeKey);
            deweyIDManager.computeNewDeweyIDs();
          }

          // Record the move in the persisted update operations (#1074): DELETED at the old
          // position + INSERTED at the new one, so a move-only revision no longer serializes
          // an empty diff.
          if (hashes != null) {
            hashes.finish();
          } else {
            countMovedSubtree(originalParentKey, newParentKey, movedSize);
          }
          nodeReadOnlyTrx.moveTo(movedNodeKey);
          adaptUpdateOperationsForMove(oldDeweyID, storeDeweyIDs()
              ? getDeweyID()
              : null, movedNodeKey);
          indexController.notifyAfterStructuralChange(movedNodeKey);
          pendingStructuralChange = -1L;
        }
        return this;
      } else {
        throw new SirixUsageException("Node to move must be a StructNode!");
      }
    } catch (final RuntimeException | Error failure) {
      if (structuralSurgeryStarted) {
        markRollbackOnly(failure);
      }
      if (pendingStructuralChange >= 0) {
        indexController.notifyStructuralChangeAborted(pendingStructuralChange);
      }
      throw failure;
    } finally {
      if (lock != null) {
        lock.unlock();
      }
    }
  }

  @Override
  public JsonNodeTrx moveSubtreeToRightSibling(final long fromKey) {
    if (lock != null) {
      lock.lock();
    }

    long pendingStructuralChange = -1L;
    boolean structuralSurgeryStarted = false;
    try {
      checkMutationAccess();
      if (fromKey < 0 || fromKey > getMaxNodeKey()) {
        throw new IllegalArgumentException("Argument must be a valid node key!");
      }
      if (fromKey == getNodeKey()) {
        throw new IllegalArgumentException("Can't move itself to right sibling of itself!");
      }
      if (getNodeKey() == Fixed.DOCUMENT_NODE_KEY.getStandardProperty()) {
        throw new SirixUsageException("Move is not allowed: the document root has no siblings!");
      }

      final DataRecord node = storageEngineWriter.getRecord(fromKey, IndexType.DOCUMENT, -1);
      if (node == null) {
        throw new IllegalStateException("Node to move must exist: " + fromKey);
      }

      if (node instanceof StructNode toMove) {
        checkMoveAncestors(toMove);
        // Read now what lies in the page: the check may commit or flush, which releases the page the
        // record was read from, and the first link the move changes may make that page grow and give
        // its frame back. Later only the node key and the DeweyID are read, which are no part of it.
        final long originalParentKey = toMove.getParentKey();
        final long formerLeftSiblingKey = toMove.getLeftSiblingKey();
        final long formerRightSiblingKey = toMove.getRightSiblingKey();
        final long subtreeSize = toMove.getDescendantCount() + 1;
        if (getRightSiblingKey() != fromKey) {
          indexController.validateStructuralChange();
        }
        accountMutation();

        final StructNode nodeAnchor = nodeReadOnlyTrx.getStructuralNode();

        if (nodeAnchor.getRightSiblingKey() != toMove.getNodeKey()) {
          pendingStructuralChange = toMove.getNodeKey();
          indexController.notifyBeforeStructuralChange(toMove.getNodeKey());
          structuralSurgeryStarted = true;
          final JsonHashingMutation hashes = beginMoveHashes(toMove.getNodeKey(), originalParentKey,
              formerRightSiblingKey, nodeAnchor, MovePosition.AS_RIGHT_SIBLING);
          // Past every validation and the no-op guard, so only a move that REALLY happens touches
          // the statistics -- a rejected or no-op move used to permanently disable summary-served
          // aggregates for whole path subtrees. This pass subtracts the subtree from the paths it
          // sits under NOW; the matching re-attach runs after the path summary has been adapted.
          transferPathStatsForMovedSubtree(toMove, false);
          final long parentKey = nodeAnchor.getParentKey();
          final long movedSize = hashes == null && countsPerOperation()
              ? subtreeSize
              : 0;
          final long newParentKey = parentKey;
          // Capture position identity BEFORE the move for the update-operations tuples (#1074).
          final long movedNodeKey = toMove.getNodeKey();
          final SirixDeweyID oldDeweyID = storeDeweyIDs()
              ? toMove.getDeweyID()
              : null;

          // Structural surgery: per-node move notifications are incomplete
          // (plain containers and value elements fire none, and a moved-out
          // record keeps existing) — listeners needing complete attribution
          // can reject before the surgery starts.
          // Adapt index-structures (before move).
          notifySubtreeIndexChange(movedNodeKey, IndexController.ChangeType.DELETE);

          // Adapt pointers (no text node merging for JSON).
          adaptForMove(movedNodeKey, originalParentKey, formerLeftSiblingKey, formerRightSiblingKey, nodeAnchor,
              MovePosition.AS_RIGHT_SIBLING);
          nodeReadOnlyTrx.moveTo(toMove.getNodeKey());

          // Re-attribute every path-bearing record, including anonymous and fused arrays.
          if (buildPathSummary && originalParentKey != parentKey) {
            adaptPathsForMove(movedNodeKey, originalParentKey, newParentKey);
          }

          // Adapt index-structures (after move).
          notifySubtreeIndexChange(movedNodeKey, IndexController.ChangeType.INSERT);

          // Re-attach the subtree's value observations under the paths it now has. Must run after
          // the path summary adaptation above, since that is what gives the records their new
          // pathNodeKeys.
          transferPathStatsForMovedSubtree(toMove, true);

          // Recompute DeweyIDs if they are used.
          if (storeDeweyIDs()) {
            nodeReadOnlyTrx.moveTo(movedNodeKey);
            deweyIDManager.computeNewDeweyIDs();
          }

          // Record the move in the persisted update operations (#1074): DELETED at the old
          // position + INSERTED at the new one, so a move-only revision no longer serializes
          // an empty diff.
          if (hashes != null) {
            hashes.finish();
          } else {
            countMovedSubtree(originalParentKey, newParentKey, movedSize);
          }
          nodeReadOnlyTrx.moveTo(movedNodeKey);
          adaptUpdateOperationsForMove(oldDeweyID, storeDeweyIDs()
              ? getDeweyID()
              : null, movedNodeKey);
          indexController.notifyAfterStructuralChange(movedNodeKey);
          pendingStructuralChange = -1L;
        }
        return this;
      } else {
        throw new SirixUsageException("Node to move must be a StructNode!");
      }
    } catch (final RuntimeException | Error failure) {
      if (structuralSurgeryStarted) {
        markRollbackOnly(failure);
      }
      if (pendingStructuralChange >= 0) {
        indexController.notifyStructuralChangeAborted(pendingStructuralChange);
      }
      throw failure;
    } finally {
      if (lock != null) {
        lock.unlock();
      }
    }
  }

  @Override
  public JsonNodeTrx moveSubtreeToLeftSibling(final long fromKey) {
    if (lock != null) {
      lock.lock();
    }

    try {
      checkMutationAccess();
      if (fromKey < 0 || fromKey > getMaxNodeKey() || fromKey == getNodeKey()) {
        throw new IllegalArgumentException("Argument must identify a different existing node!");
      }
      // Already immediately to the left: delegating through the left sibling would address the
      // source itself and make the right-sibling move reject this valid no-op.
      if (hasLeftSibling() && getLeftSiblingKey() == fromKey) {
        return this;
      }
      final long anchorKey = getNodeKey();
      if (anchorKey == Fixed.DOCUMENT_NODE_KEY.getStandardProperty()) {
        throw new SirixUsageException("Move is not allowed: the document root has no siblings!");
      }
      try {
        if (nodeReadOnlyTrx.getStructuralNode().hasLeftSibling()) {
          moveToLeftSibling();
          return moveSubtreeToRightSibling(fromKey);
        }
        moveToParent();
        return moveSubtreeToFirstChild(fromKey);
      } catch (final IllegalArgumentException | IllegalStateException | SirixUsageException refusal) {
        moveTo(anchorKey);
        throw refusal;
      }
    } finally {
      if (lock != null) {
        lock.unlock();
      }
    }
  }

  /**
   * Checks that the node to move is not an ancestor of the current node (prevents cycles).
   *
   * @param nodeToMove the node to be moved
   * @throws IllegalStateException if moving an ancestor is detected
   */
  private void checkMoveAncestors(final Node nodeToMove) {
    assert nodeToMove != null;
    final long startNodeKey = getNodeKey();
    final long movedNodeKey = nodeToMove.getNodeKey();
    try {
      while (hasParent()) {
        moveToParent();
        if (getNodeKey() == movedNodeKey) {
          throw new IllegalStateException("Moving one of the ancestor nodes is not permitted!");
        }
      }
    } finally {
      moveTo(startNodeKey);
    }
  }

  /**
   * Notify indexes for the complete subtree before and after a move or field rename.
   *
   * @param rootNodeKey root of the subtree
   * @param type DELETE under the old path/name or INSERT under the new path/name
   */
  private void notifySubtreeIndexChange(final long rootNodeKey, final IndexController.ChangeType type) {
    assert type != null;
    if (!indexController.hasAnyPrimitiveIndex()) {
      return;
    }
    final long beforeNodeKey = getNodeKey();
    moveTo(rootNodeKey);
    final Axis axis = new DescendantAxis(this, IncludeSelf.YES);
    while (axis.hasNext()) {
      axis.nextLong();
      final ImmutableNode currentNode = (ImmutableNode) nodeReadOnlyTrx.getStructuralNode();
      long pathNodeKey = -1;
      if (currentNode instanceof NameNode nameNode) {
        pathNodeKey = nameNode.getPathNodeKey();
      } else if (currentNode instanceof ArrayNode arrayNode) {
        pathNodeKey = arrayNode.getPathNodeKey();
      } else if (currentNode.getKind() == NodeKind.STRING_VALUE || currentNode.getKind() == NodeKind.NUMBER_VALUE
          || currentNode.getKind() == NodeKind.BOOLEAN_VALUE || currentNode.getKind() == NodeKind.NULL_VALUE) {
        // A null has no entry, but a numeric CAS index has to learn that its path holds one.
        final long nodeKey = currentNode.getNodeKey();
        moveToParent();
        // The path an insertion and a removal use: a value below the document root has path 0.
        pathNodeKey = getPathNodeKey(nodeReadOnlyTrx.getStructuralNode());
        moveTo(nodeKey);
      }
      if (pathNodeKey != -1) {
        notifyPrimitiveIndexChange(type, currentNode, pathNodeKey);
      }
    }
    moveTo(beforeNodeKey);
  }

  private @Nullable JsonHashingMutation beginMoveHashes(final long movedKey, final long oldParent, final long right,
      final StructNode anchor, final MovePosition position) {
    if (nodeHashing.isBulkInsert() && !nodeHashing.isAutoCommit()) {
      return null;
    }
    final JsonHashingMutation hashes = ((JsonNodeHashing) nodeHashing).mutation();
    if (!hashes.begin()) {
      return null;
    }
    final long anchorKey = anchor.getNodeKey();
    final long newParent = position == MovePosition.AS_FIRST_CHILD
        ? anchorKey
        : anchor.getParentKey();
    final long boundary = position == MovePosition.AS_FIRST_CHILD
        ? anchor.getFirstChildKey()
        : anchor.getRightSiblingKey();
    if (oldParent == newParent) {
      hashes.capturePath(movedKey);
    } else {
      hashes.captureLeaving(movedKey);
    }
    hashes.capturePath(right);
    hashes.capturePath(anchorKey);
    hashes.capturePath(boundary);
    if (buildPathSummary && oldParent != newParent) {
      hashes.capturePathChanges(movedKey);
    }
    return hashes;
  }

  /**
   * Insert position for move operations.
   */
  private enum MovePosition {
    AS_FIRST_CHILD, AS_RIGHT_SIBLING
  }

  /**
   * Adapts pointers for move operations. Both parents' first- and last-child links must agree with
   * the sibling chain, including when detaching an only child or attaching to an empty parent;
   * last-child appends rely on these cached endpoints. JSON-specific: no text node merging.
   *
   * @param movedKey root of the subtree to be moved
   * @param formerParentKey its parent before the move
   * @param formerLeftKey its left sibling before the move
   * @param formerRightKey its right sibling before the move
   * @param toNode the {@link StructNode} which is the anchor of the new subtree
   * @param pos determines if it has to be inserted as a first child or a right sibling
   */
  private void adaptForMove(final long movedKey, final long formerParentKey, final long formerLeftKey,
      final long formerRightKey, final StructNode toNode, final MovePosition pos) {
    ingestArrayPositions = null;
    assert toNode != null;
    assert pos != null;
    markStructuralMutation();

    // === Source side: detach the moved node from its current position ===

    // Modify parent's child count.
    final StructNode parent = storageEngineWriter.prepareRecordForModification(formerParentKey, IndexType.DOCUMENT, -1);
    switch (pos) {
      case AS_RIGHT_SIBLING -> {
        if (formerParentKey != toNode.getParentKey() && storeChildCount) {
          parent.decrementChildCount();
        }
      }
      case AS_FIRST_CHILD -> {
        if (formerParentKey != toNode.getNodeKey() && storeChildCount) {
          parent.decrementChildCount();
        }
      }
    }
    // Adapt first child key of former parent.
    if (parent.getFirstChildKey() == movedKey) {
      parent.setFirstChildKey(formerRightKey);
    }
    if (formerRightKey == Fixed.NULL_NODE_KEY.getStandardProperty()) {
      parent.setLastChildKey(formerLeftKey);
    }
    persistUpdatedRecord(parent);

    // Adapt left sibling key of former right sibling.
    if (formerRightKey != Fixed.NULL_NODE_KEY.getStandardProperty()) {
      final StructNode rightSibling =
          storageEngineWriter.prepareRecordForModification(formerRightKey, IndexType.DOCUMENT, -1);
      rightSibling.setLeftSiblingKey(formerLeftKey);
      persistUpdatedRecord(rightSibling);
    }

    // Adapt right sibling key of former left sibling.
    if (formerLeftKey != Fixed.NULL_NODE_KEY.getStandardProperty()) {
      final StructNode leftSibling =
          storageEngineWriter.prepareRecordForModification(formerLeftKey, IndexType.DOCUMENT, -1);
      leftSibling.setRightSiblingKey(formerRightKey);
      persistUpdatedRecord(leftSibling);
    }

    // No text node merging for JSON (unlike XML).

    // === Target side: insert the moved node at new position ===
    switch (pos) {
      case AS_FIRST_CHILD -> processMoveAsFirstChild(movedKey, formerParentKey, toNode);
      case AS_RIGHT_SIBLING -> processMoveAsRightSibling(movedKey, formerParentKey, toNode);
    }
  }

  /**
   * Process moving a node as the first child of the target node.
   */
  private void processMoveAsFirstChild(final long movedKey, final long formerParentKey, final StructNode toNode) {
    // Increment child count of new parent (if not already parent).
    StructNode newParent =
        storageEngineWriter.prepareRecordForModification(toNode.getNodeKey(), IndexType.DOCUMENT, -1);
    if (formerParentKey != toNode.getNodeKey() && storeChildCount) {
      newParent.incrementChildCount();
    }

    if (!newParent.hasFirstChild()) {
      newParent.setLastChildKey(movedKey);
    }

    if (toNode.hasFirstChild()) {
      // Adapt left sibling key of former first child.
      final StructNode oldFirstChild =
          storageEngineWriter.prepareRecordForModification(toNode.getFirstChildKey(), IndexType.DOCUMENT, -1);
      oldFirstChild.setLeftSiblingKey(movedKey);
      final long oldFirstChildNodeKey = oldFirstChild.getNodeKey();
      persistUpdatedRecord(oldFirstChild);

      // Adapt right sibling key of moved node.
      final StructNode moved = storageEngineWriter.prepareRecordForModification(movedKey, IndexType.DOCUMENT, -1);
      moved.setRightSiblingKey(oldFirstChildNodeKey);
      persistUpdatedRecord(moved);
    } else {
      // Adapt right sibling key of moved node (no siblings).
      final StructNode moved = storageEngineWriter.prepareRecordForModification(movedKey, IndexType.DOCUMENT, -1);
      moved.setRightSiblingKey(Fixed.NULL_NODE_KEY.getStandardProperty());
      persistUpdatedRecord(moved);
    }

    // Set the moved node as new first child of parent.
    newParent = storageEngineWriter.prepareRecordForModification(toNode.getNodeKey(), IndexType.DOCUMENT, -1);
    newParent.setFirstChildKey(movedKey);
    persistUpdatedRecord(newParent);

    // Adapt left sibling key and parent key of moved node.
    final StructNode moved = storageEngineWriter.prepareRecordForModification(movedKey, IndexType.DOCUMENT, -1);
    moved.setLeftSiblingKey(Fixed.NULL_NODE_KEY.getStandardProperty());
    moved.setParentKey(toNode.getNodeKey());
    persistUpdatedRecord(moved);
  }

  /**
   * Process moving a node as the right sibling of the target node.
   */
  private void processMoveAsRightSibling(final long movedKey, final long formerParentKey, final StructNode toNode) {
    // Increment child count of parent if moving between different parents.
    if (formerParentKey != toNode.getParentKey()) {
      final StructNode parentNode =
          storageEngineWriter.prepareRecordForModification(toNode.getParentKey(), IndexType.DOCUMENT, -1);
      if (storeChildCount) {
        parentNode.incrementChildCount();
      }
      persistUpdatedRecord(parentNode);
    }

    // Adapt right sibling key of anchor node.
    final StructNode insertAnchor =
        storageEngineWriter.prepareRecordForModification(toNode.getNodeKey(), IndexType.DOCUMENT, -1);
    final long rightSiblKey = insertAnchor.getRightSiblingKey();
    insertAnchor.setRightSiblingKey(movedKey);
    persistUpdatedRecord(insertAnchor);

    final long insertAnchorNodeKey = insertAnchor.getNodeKey();

    if (rightSiblKey > -1) {
      // Adapt left sibling key of former right sibling.
      final StructNode oldRightSibling =
          storageEngineWriter.prepareRecordForModification(rightSiblKey, IndexType.DOCUMENT, -1);
      oldRightSibling.setLeftSiblingKey(movedKey);
      persistUpdatedRecord(oldRightSibling);
    }

    if (rightSiblKey == Fixed.NULL_NODE_KEY.getStandardProperty()) {
      final StructNode parent =
          storageEngineWriter.prepareRecordForModification(toNode.getParentKey(), IndexType.DOCUMENT, -1);
      parent.setLastChildKey(movedKey);
      persistUpdatedRecord(parent);
    }

    // Adapt right- and left-sibling key of moved node.
    final StructNode movedNode = storageEngineWriter.prepareRecordForModification(movedKey, IndexType.DOCUMENT, -1);
    movedNode.setRightSiblingKey(rightSiblKey);
    movedNode.setLeftSiblingKey(insertAnchorNodeKey);
    persistUpdatedRecord(movedNode);

    // Adapt parent key of moved node.
    final StructNode movedForParent =
        storageEngineWriter.prepareRecordForModification(movedKey, IndexType.DOCUMENT, -1);
    movedForParent.setParentKey(toNode.getParentKey());
    persistUpdatedRecord(movedForParent);
  }

  @Override
  public JsonNodeTrx remove() {
    if (lock != null) {
      lock.lock();
    }

    boolean countedOperationStarted = false;
    try {
      checkMutationAccess();
      // Inside the lock, like every other mutator: running the count/auto-commit check unlocked
      // raced against the delay-scheduled commit thread (#1062). Must also run BEFORE the page
      // guard below — an auto-commit re-instantiates the page transaction, and the guard has to
      // come from the current one.
      validateRemoval();
      accountMutation();

      // CRITICAL FIX: Acquire a separate guard on the current node's page
      // to prevent it from being modified/evicted during the PostOrderAxis traversal
      final long removedKey = nodeReadOnlyTrx.getNodeKey();
      PageGuard nodePageGuard = storageEngineWriter.acquireGuardForNode(removedKey);

      try {
        StructNode node = nodeReadOnlyTrx.getStructuralNode();

        // One count bracket for the whole removal: the removed subtree and every path node the
        // removal drops are applied once per ancestor (TXN-901, TXN-902). It opens after the last
        // refusal; a failure from here on leaves the removal half done and marks the transaction
        // rollback-only, so the rollback it then requires discards the bracket and everything the
        // half-removal collected.
        beginCountedOperation();
        countedOperationStarted = true;
        canRemoveValue = false;
        final JsonHashingMutation hashes = ((JsonNodeHashing) nodeHashing).mutation();
        final boolean updateHashes = (!nodeHashing.isBulkInsert() || nodeHashing.isAutoCommit()) && hashes.begin();
        if (updateHashes) {
          hashes.captureNeighborhood(node.getNodeKey());
        }
        // Counts without hashes: the stored count of the removed root is the whole delta; read it
        // before its descendants go.
        final boolean updateCounts = !updateHashes && countsPerOperation();
        final long removedParentKey = node.getParentKey();
        final long removedSize = updateCounts
            ? node.getDescendantCount() + 1
            : 0;

        // iter#32: Legacy `parentNodeKind != OBJECT_KEY` was meant to skip the DELETE
        // diff entry when callers asked to remove the inner value-record of an
        // OBJECT_KEY pair (a half-removal that left a dangling key wrapper). Under
        // fusion the inner-value record no longer exists — every OBJECT_NAMED_*
        // record IS the field — so this skip-condition does not apply. Removing a
        // child of OBJECT_NAMED_OBJECT or OBJECT_NAMED_ARRAY is a real object/array
        // field removal and must register a DELETE tuple, otherwise downstream
        // consumers (BasicJsonDiff, jn:diff serializer) lose the entry entirely.
        adaptUpdateOperationsForRemove(node.getDeweyID(), node.getNodeKey());

        if (node.hasFirstChild()) {
          removeDescendants();
          // The page of the root may have been written out in between. The cursor is on the root again,
          // bound to the page that is changed from now on.
          nodePageGuard.close();
          nodePageGuard = storageEngineWriter.acquireGuardForNode(removedKey);
          node = nodeReadOnlyTrx.getStructuralNode();
        }

        if (node.getKind().playsObjectKeyRole()) {
          if (buildPathSummary) {
            pathSummaryWriter.memberRemoved(((NameNode) node).getPathNodeKey(), removedParentKey);
          }
          removeName();
        } else {
          removeValue();
          // See the descendant loop — {} records / null elements as the
          // subtree ROOT must fire their DELETE notification here.
          removeObjectOrNullEntry();
          // The PostOrderAxis loop above covers only DESCENDANTS: a removed subtree whose root
          // is itself a plain ARRAY (removeArrayElement of a nested array) must de-index and
          // decrement its own __array__ path-summary entry here, or that entry leaks with a
          // reference count no document node backs (issue #1099).
          removeArrayPathEntry();
        }

        // Adapt hashes and neighbour nodes as well as the name from the NamePage mapping if it's not a text
        // node.
        final ImmutableJsonNode jsonNode = (ImmutableJsonNode) node;
        nodeReadOnlyTrx.setCurrentNode(jsonNode);
        adaptForRemove(node);
        if (updateHashes) {
          hashes.finish();
        } else if (updateCounts) {
          countMaintenance.add(storageEngineWriter, removedParentKey, -removedSize);
        }
        // When this removal is the outermost counted operation the counts are stored here, before
        // the cursor is placed: a count that changes its width moves its record, and the removal
        // can leave the cursor on the parent, so the cursor must bind to the record where it is
        // after the store. Inside a compound operation (replaceObjectRecordValue, or any
        // beginCompoundOperation/endCompoundOperation bracket) the counts are stored when the outer
        // bracket closes, after this cursor placement; there the cursor ends on a sibling of the
        // removed node or on the new node, never on a record the outer close stores.
        endCountedOperation();
        nodeReadOnlyTrx.setCurrentNode(jsonNode);

        if (storeNodeHistory) {
          nodeToRevisionsIndex.addRevisionToRecordToRevisionsIndex(node.getNodeKey());
        }

        if (node.hasRightSibling()) {
          moveTo(node.getRightSiblingKey());
        } else if (node.hasLeftSibling()) {
          moveTo(node.getLeftSiblingKey());
        } else {
          moveTo(node.getParentKey());
        }

        return this;
      } finally {
        // Release the guard on the node's page
        nodePageGuard.close();
      }
    } catch (final RuntimeException | Error failure) {
      if (countedOperationStarted) {
        markRollbackOnly(failure);
      }
      throw failure;
    } finally {
      if (lock != null) {
        lock.unlock();
      }
    }
  }

  private void removeDescendants() {
    for (final var axis = new PostOrderAxis(this); axis.hasNext();) {
      final long currentNodeKey = axis.nextLong();
      flushChangedPagesInOperationIfDue();
      final DiffTuple staleTuple = updateOperationsUnordered.remove(currentNodeKey);
      if (staleTuple != null && staleTuple.getDiff() == DiffFactory.DiffType.REPLACEDNEW) {
        final long originalKey = staleTuple.getOldNodeKey();
        updateOperationsUnordered.put(-originalKey, new DiffTuple(DiffFactory.DiffType.DELETED, 0, originalKey, null));
      }

      // Remove name.
      removeName();

      // Remove text value.
      removeValue();

      // De-index plain OBJECT records and NULL_VALUE elements — kinds
      // that carry neither a name nor a value and would otherwise vanish
      // without any listener-maintained index (projection) ever seeing
      // the deletion.
      removeObjectOrNullEntry();

      // De-index plain ARRAY nodes (and decrement their __array__ path-summary refcount):
      // the insert side fires a PATH-index INSERT for ARRAY nodes (see insertArrayAsFirstChild),
      // but removeName/removeValue only cover fused + primitive kinds — so a removed ARRAY left
      // a stale path-index entry (a scan-path-index would still return the deleted nodeKey) and
      // leaked the __array__ refcount.
      removeArrayPathEntry();

      // Then remove node.
      storageEngineWriter.removeRecord(currentNodeKey, IndexType.DOCUMENT, -1);

      if (storeNodeHistory) {
        nodeToRevisionsIndex.addRevisionToRecordToRevisionsIndex(currentNodeKey);
      }
    }
  }

  private void validateRemoval() {
    if (getKind() == NodeKind.JSON_DOCUMENT) {
      throw new SirixUsageException("Document root can not be removed.");
    }
    final var parentNodeKind = getParentKind();
    // Fused containers have the same removable-child roles as plain OBJECT/ARRAY parents.
    if ((parentNodeKind != NodeKind.JSON_DOCUMENT && parentNodeKind != NodeKind.OBJECT
        && parentNodeKind != NodeKind.ARRAY && parentNodeKind != NodeKind.OBJECT_NAMED_OBJECT
        && parentNodeKind != NodeKind.OBJECT_NAMED_ARRAY) && !canRemoveValue) {
      throw new SirixUsageException(
          "An object record value can not be removed, you have to remove the whole object record (parent of this value).");
    }
  }

  private void adaptUpdateOperationsForRemove(final SirixDeweyID id, final long oldNodeKey) {
    if (!resourceSession.getResourceConfig().storeDiffs()) {
      return;
    }
    final DiffTuple pending = updateOperationsUnordered.remove(oldNodeKey);
    final long originalKey = pending != null && pending.getDiff() == DiffFactory.DiffType.REPLACEDNEW
        ? pending.getOldNodeKey()
        : oldNodeKey;
    updateOperationsUnordered.remove(-oldNodeKey);
    updateOperationsUnordered.put(-originalKey, new DiffTuple(DiffFactory.DiffType.DELETED, 0, originalKey, id == null
        ? null
        : new DiffDepth(0, id.getLevel())));
  }

  private void notifyPrimitiveIndexChange(final IndexController.ChangeType type, final ImmutableNode node,
      final long pathNodeKey) {
    notifyPrimitiveIndexChange(type, node, pathNodeKey, null, false);
  }

  private void notifyPrimitiveNumberIndexChange(final ImmutableNode node, final long pathNodeKey,
      final long numericValue, final boolean intValue) {
    if (!indexController.hasAnyPrimitiveIndex()) {
      return;
    }
    final NodeKind kind = node.getKind();
    if (kind != NodeKind.NUMBER_VALUE && kind != NodeKind.OBJECT_NAMED_NUMBER) {
      throw new IllegalArgumentException("primitive numeric notification requires a number node, got " + kind);
    }
    final Str value = indexController.hasValidTimeIndex()
        ? new Str(intValue
            ? Integer.toString((int) numericValue)
            : Long.toString(numericValue))
        : null;
    notifyPrimitiveIndexChange(IndexController.ChangeType.INSERT, node, pathNodeKey, value, true);
  }

  private void notifyPrimitiveIndexChange(final IndexController.ChangeType type, final ImmutableNode node,
      final long pathNodeKey, final @Nullable Str suppliedValue, final boolean valueSupplied) {
    if (!indexController.hasAnyPrimitiveIndex()) {
      return;
    }

    final NodeKind kind = node.getKind();
    final boolean typedNumber =
        indexController.hasCASIndex() && (kind == NodeKind.NUMBER_VALUE || kind == NodeKind.OBJECT_NAMED_NUMBER);
    final long nodeKey = node.getNodeKey();

    // The valid-time interval index needs BOTH the field name (which valid-time field) AND the
    // string value (the instant), so resolve them whenever a valid-time index is present too — not
    // only under the name/CAS indexes that historically gated each.
    final boolean needName = indexController.hasNameIndex() || indexController.hasValidTimeIndex();
    final boolean needValue = (indexController.hasCASIndex() && !typedNumber) || indexController.hasValidTimeIndex();

    final QNm name = needName
        ? resolveFusedName(node)
        : null;

    final Str value;
    if (needValue) {
      value = valueSupplied
          ? suppliedValue
          : primitiveIndexValue(node, kind);
    } else {
      value = null;
    }

    if (typedNumber) {
      final Number number = switch (node) {
        case NumberNode numberNode -> numberNode.getValue();
        case ImmutableNumberNode numberNode -> numberNode.getValue();
        case ObjectNamedNumberNode numberNode -> numberNode.getValue();
        default -> throw new IllegalArgumentException("Unsupported numeric node: " + kind);
      };
      indexController.notifyNumberChange(type, nodeKey, kind, node.getParentKey(), pathNodeKey, name, value, number);
    } else {
      indexController.notifyChange(type, nodeKey, kind, node.getParentKey(), pathNodeKey, name, value);
    }
  }

  private static @Nullable Str primitiveIndexValue(final ImmutableNode node, final NodeKind kind) {
    return switch (kind) {
      case STRING_VALUE -> node instanceof ValueNode valueNode
          ? new Str(valueNode.getValue())
          : null;
      case BOOLEAN_VALUE -> node instanceof BooleanNode boolNode
          ? (boolNode.getValue()
              ? STR_TRUE
              : STR_FALSE)
          : null;
      case NUMBER_VALUE -> node instanceof NumberNode numberNode
          ? new Str(String.valueOf(numberNode.getValue()))
          : null;
      // Fused OBJECT_NAMED_* — value is inline on the fused record.
      case OBJECT_NAMED_STRING -> node instanceof ObjectNamedStringNode namedStr
          ? new Str(new String(namedStr.getRawValue(), Constants.DEFAULT_ENCODING))
          : null;
      case OBJECT_NAMED_BOOLEAN -> node instanceof ObjectNamedBooleanNode namedBool
          ? (namedBool.getValue()
              ? STR_TRUE
              : STR_FALSE)
          : null;
      case OBJECT_NAMED_NUMBER -> node instanceof ObjectNamedNumberNode namedNum
          ? new Str(String.valueOf(namedNum.getValue()))
          : null;
      default -> null;
    };
  }

  /**
   * Resolve the {@link QNm} for a fused {@code OBJECT_NAMED_*} record via the storage engine's name
   * index (the nameKey was created under the canonical fused-named bucket at shred time).
   */
  private QNm resolveFusedName(final ImmutableNode node) {
    final int nameKey;
    if (node instanceof ObjectNamedNumberNode n) {
      nameKey = n.getNameKey();
    } else if (node instanceof ObjectNamedStringNode n) {
      nameKey = n.getNameKey();
    } else if (node instanceof ObjectNamedBooleanNode n) {
      nameKey = n.getNameKey();
    } else if (node instanceof ObjectNamedNullNode n) {
      nameKey = n.getNameKey();
    } else if (node instanceof ObjectNamedObjectNode n) {
      nameKey = n.getNameKey();
    } else if (node instanceof ObjectNamedArrayNode n) {
      nameKey = n.getNameKey();
    } else {
      return null;
    }
    final String localName = storageEngineWriter.getName(nameKey, NodeKind.OBJECT_NAMED_OBJECT);
    return localName == null
        ? null
        : new QNm(localName);
  }

  private void removeValue() {
    final NodeKind nodeKind = getKind();
    if (nodeKind == NodeKind.STRING_VALUE || nodeKind == NodeKind.NUMBER_VALUE || nodeKind == NodeKind.BOOLEAN_VALUE) {
      final long nodeKey = getNodeKey();
      final StructNode currentValueNode = nodeReadOnlyTrx.getStructuralNode();

      moveToParent();
      final long pathNodeKey = getPathNodeKey(nodeReadOnlyTrx.getStructuralNode());

      moveTo(nodeKey);
      // Pass the VALUE node, not the parent node - CAS index needs the value to extract.
      notifyPrimitiveIndexChange(IndexController.ChangeType.DELETE, (ImmutableNode) currentValueNode, pathNodeKey);

      // Stats-decrement (best-effort; dirty flag on PathNode triggers rebound at read time).
      if (pathSummaryWriter != null && pathSummaryWriter.isPathStatisticsEnabled() && pathNodeKey > 0) {
        switch (nodeKind) {
          case STRING_VALUE -> {
            if (currentValueNode instanceof ValueNode vn) {
              pathSummaryWriter.removeValue(pathNodeKey, vn.getRawValue());
            }
          }
          case NUMBER_VALUE -> {
            if (currentValueNode instanceof NumberNode n && n.getValue() != null) {
              // Must mirror recordNumericPathStat exactly. Recording an exact 17.125 and then
              // removing a truncated 17 leaves the accumulator permanently off by the fraction --
              // the asymmetry is worse than the original truncation, because it survives the
              // delete that should have cancelled it out.
              removeNumericPathStat(pathNodeKey, n.getValue());
            }
          }
          case BOOLEAN_VALUE -> {
            if (currentValueNode instanceof BooleanNode b) {
              pathSummaryWriter.removeBooleanValue(pathNodeKey, b.getValue());
            }
          }
          default -> {
            /* no stats for other kinds */ }
        }
      }
    }
  }

  /**
   * Fire the DELETE notification for kinds that carry neither a name nor a value — plain
   * {@code OBJECT} records and {@code NULL_VALUE} elements. Without it an empty {@code {}} record or
   * a null element vanishes with no index listener ever seeing it: entry-level listeners filter these
   * kinds out anyway, but the projection listener must attribute the deletion to its enclosing record
   * (resolved via its ancestor walk — parents are still alive during the post-order removal).
   */
  private void removeObjectOrNullEntry() {
    final NodeKind kind = getKind();
    if (kind != NodeKind.OBJECT && kind != NodeKind.NULL_VALUE) {
      return;
    }
    if (indexController.hasAnyPrimitiveIndex()) {
      notifyPrimitiveIndexChange(IndexController.ChangeType.DELETE,
          (ImmutableNode) nodeReadOnlyTrx.getStructuralNodeView(), -1);
    }
  }

  /**
   * De-index a plain {@code ARRAY} node on removal — the mirror of the PATH-index INSERT fired for
   * arrays in {@code insertArrayAs*Child}. Fused {@code OBJECT_NAMED_ARRAY} records are handled by
   * {@link #removeName()} (they play the object-key role); this covers only the standalone
   * {@code ARRAY} kind that neither {@code removeName} nor {@code removeValue} touch.
   */
  private void removeArrayPathEntry() {
    if (getKind() != NodeKind.ARRAY) {
      return;
    }
    final var arrayNode = (ArrayNode) nodeReadOnlyTrx.getStructuralNode();
    final long pathNodeKey = arrayNode.getPathNodeKey();
    if (indexController.hasAnyPrimitiveIndex()) {
      notifyPrimitiveIndexChange(IndexController.ChangeType.DELETE,
          (ImmutableNode) nodeReadOnlyTrx.getStructuralNodeView(), pathNodeKey);
    }
    if (buildPathSummary && pathNodeKey > 0) {
      // Decrement the __array__ path class refcount the insert bumped via getPathNodeKey(...,
      // ARRAY_PATH_QNM, ARRAY); removes the entry when its last reference drops.
      pathSummaryWriter.decrementObjectKeyRefByKey(pathNodeKey);
    }
  }

  /**
   * Remove a name from the {@link NamePage} reference and the path summary if needed.
   *
   * @throws SirixException if Sirix fails
   */
  private void removeName() {
    final NodeKind kind = getKind();
    if (kind.isFusedObjectNamed()) {
      // Fused OBJECT_NAMED_* records play the OBJECT_KEY role and carry both name and inline
      // value on one slot; mirror the OBJECT_KEY branch plus a path-stats decrement for the value.
      final NameNode node = (NameNode) nodeReadOnlyTrx.getStructuralNode();
      final long pathNodeKey = node.getPathNodeKey();
      notifyPrimitiveIndexChange(IndexController.ChangeType.DELETE, (ImmutableNode) node, pathNodeKey);

      final int nameKey = node.getLocalNameKey();
      if (buildPathSummary) {
        pathSummaryWriter.remove((ImmutableNameNode) node);

        if (pathSummaryWriter.isPathStatisticsEnabled() && pathNodeKey > 0) {
          switch (kind) {
            case OBJECT_NAMED_STRING ->
              pathSummaryWriter.removeValue(pathNodeKey, ((ObjectNamedStringNode) node).getRawValue());
            case OBJECT_NAMED_NUMBER -> {
              final Number v = ((ObjectNamedNumberNode) node).getValue();
              if (v != null) {
                // Through the shared classifier, like every other numeric decrement. Calling
                // longValue() straight was the asymmetry recordNumericPathStat warns about: a
                // fused 17.125 was recorded as 17 + 0.125 and removed as 17, and a BigInteger past
                // 2^63 was recorded through the double path but removed as a modulo-2^64 wrap.
                removeNumericPathStat(pathNodeKey, v);
              }
            }
            case OBJECT_NAMED_BOOLEAN ->
              pathSummaryWriter.removeBooleanValue(pathNodeKey, ((ObjectNamedBooleanNode) node).getValue());
            case OBJECT_NAMED_NULL -> pathSummaryWriter.removeNullValue(pathNodeKey);
            default -> throw new AssertionError(kind);
          }
        }
      }
      releaseObjectKeyName(nameKey);
    } else if (kind == NodeKind.OBJECT_NAMED_OBJECT || kind == NodeKind.OBJECT_NAMED_ARRAY) {
      // Fused structural records (OBJECT_NAMED_OBJECT/ARRAY) carry a name + nested subtree.
      // The subtree is removed by the caller's PostOrderAxis cascade; here we only need to
      // decrement the NamePage entry, fire the index event, and (when path-summary is enabled)
      // remove the name from the path-summary tree. There is no inline primitive value to
      // decrement in path statistics.
      final NameNode node = (NameNode) nodeReadOnlyTrx.getStructuralNode();
      final long pathNodeKey = node.getPathNodeKey();
      notifyPrimitiveIndexChange(IndexController.ChangeType.DELETE, (ImmutableNode) node, pathNodeKey);

      final int nameKey = node.getLocalNameKey();
      if (buildPathSummary) {
        // OBJECT_NAMED_ARRAY's pathNodeKey points at the `__array__/ARRAY` entry (level N+1)
        // because insertion bumped both that and its OBJECT_KEY parent (level N). Symmetric
        // remove must decrement BOTH entries so refcounts stay balanced.
        // Snapshot the OBJECT_KEY parent BEFORE removing the ARRAY entry, since the standard
        // remove(...) may collapse the entire ARRAY subtree on the last reference.
        final long objectKeyParentForFusedArray = kind == NodeKind.OBJECT_NAMED_ARRAY
            ? pathSummaryWriter.lookupArrayPathParentKey(pathNodeKey)
            : -1L;
        pathSummaryWriter.remove((ImmutableNameNode) node);
        if (objectKeyParentForFusedArray >= 0) {
          pathSummaryWriter.decrementObjectKeyRefByKey(objectKeyParentForFusedArray);
        }
      }
      releaseObjectKeyName(nameKey);
    }
  }

  /**
   * Give up one record's occurrence of a field name. The path summary resolves names through the
   * dictionary, and a name that is gone leaves its key to the next colliding name, so the summary has
   * to be adapted before this is called (TXN-911 clause 6).
   *
   * @param nameKey the dictionary key the record held
   */
  private void releaseObjectKeyName(final int nameKey) {
    storageEngineWriter.getNamePage(storageEngineWriter.getActualRevisionRootPage())
                       .removeName(nameKey, NodeKind.OBJECT_NAMED_OBJECT, storageEngineWriter);
  }

  @Override
  public JsonNodeTrx setObjectKeyName(final String key) {
    requireNonNull(key);
    if (lock != null) {
      lock.lock();
    }

    long pendingStructuralChange = -1L;
    boolean renameStarted = false;
    try {
      checkMutationAccess();
      final NodeKind currentKind = getKind();
      if (!currentKind.playsObjectKeyRole()) {
        throw new SirixUsageException("Not allowed if current node is not an object key node!");
      }
      final QNm renamed = nameToQNm.qNmFor(key);
      if (renamed.equals(nodeReadOnlyTrx.getName())) {
        // No-op rename: nothing changes, so no listener may observe a structural episode —
        // notifying here would (correctly) reject the call during an append-only bulk load.
        accountMutation();
        return this;
      }
      indexController.validateStructuralChange();
      accountMutation();
      final JsonHashingMutation hashes = ((JsonNodeHashing) nodeHashing).mutation();
      final boolean updateHashes = (!nodeHashing.isBulkInsert() || nodeHashing.isAutoCommit()) && hashes.begin();
      final ImmutableJsonNode node = (ImmutableJsonNode) nodeReadOnlyTrx.getStructuralNode();
      final NameNode nameNode = (NameNode) node;
      final boolean container =
          currentKind == NodeKind.OBJECT_NAMED_OBJECT || currentKind == NodeKind.OBJECT_NAMED_ARRAY;

      // Structural listeners need record-set attribution across path-summary surgery in addition
      // to primitive posting updates. Bracket it like a subtree move: listeners snapshot record
      // attribution before, diff after, and an append-only bulk-load build rejects the surgery
      // up front.
      pendingStructuralChange = nameNode.getNodeKey();
      indexController.notifyBeforeStructuralChange(pendingStructuralChange);

      // De-index under the OLD name/path BEFORE the rename: path identity can change even when
      // the pathNodeKey is retained, so NAME/CAS index entries under the old identity must be
      // removed and re-inserted under the new one — otherwise the field stays
      // findable only under its old name and its CAS value is keyed by the stale path. Mirrors the
      // DELETE/INSERT bracketing of setStringValueFused.
      final long oldPathNodeKey = nameNode.getPathNodeKey();
      final long oldFieldPath = buildPathSummary && currentKind == NodeKind.OBJECT_NAMED_ARRAY
          ? pathSummaryWriter.lookupArrayPathParentKey(oldPathNodeKey)
          : -1;
      final PathNode oldField = oldFieldPath >= 0
          ? pathSummaryWriter.getPathSummary().getPathNodeForPathNodeKey(oldFieldPath)
          : null;
      final boolean remapArrayDescendants = oldField != null && (oldField.getReferences() > 1
          || pathSummaryWriter.getPathSummary()
                              .findChild(oldField.getParentKey(), renamed, oldField.getPathKind()) >= 0);
      if (updateHashes) {
        hashes.capturePath(node.getNodeKey());
        if (remapArrayDescendants) {
          hashes.capturePathChanges(node.getNodeKey());
        } else if (buildPathSummary && currentKind == NodeKind.OBJECT_NAMED_OBJECT) {
          final var summary = pathSummaryWriter.getPathSummary();
          final PathNode oldPath = summary.getPathNodeForPathNodeKey(oldPathNodeKey);
          if (oldPath.getReferences() > 1
              || summary.findChild(oldPath.getParentKey(), renamed, NodeKind.OBJECT_NAMED_OBJECT) >= 0) {
            hashes.capturePathChanges(node.getNodeKey());
          }
        }
      }
      // The rollback-only latch arms at the first statement a failed rename would need to
      // unwind — the DELETE de-index. Everything above leaves no half-applied state.
      renameStarted = true;
      if (container) {
        transferPathStatsForMovedSubtree((Node) node, false);
      }
      notifySubtreeIndexChange(nameNode.getNodeKey(), IndexController.ChangeType.DELETE);

      // Fused NamePage entries live in the OBJECT_KEY namespace. The old name stays in the dictionary
      // until the path summary has let go of it: see releaseObjectKeyName below.
      final int oldNameKey = nameNode.getLocalNameKey();
      final int newNameKey = storageEngineWriter.createNameKey(key, NodeKind.OBJECT_NAMED_OBJECT);

      // Install the stable cursor record in the modified page before touching its fields.
      // On a sparse page it can still be bound to the complete page. setRecord detaches that
      // read binding and retains this instance across the path-summary traversal below.
      installRecord(node);
      final long formerNamePart = updateHashes
          ? NameHash.partOf(storageEngineWriter, nameNode)
          : 0L;
      nameNode.setLocalNameKey(newNameKey);
      nameNode.setName(renamed);
      if (updateHashes) {
        // Both names have their entries here: the former one is released after the path summary.
        hashes.replaceNamePart(nameNode.getNodeKey(), formerNamePart,
            NameHash.partOf(storageEngineWriter, nameNode));
      }
      if (container) {
        nodeReadOnlyTrx.setCurrentNode(node);
      }

      // Adapt path summary.
      if (buildPathSummary) {
        pathSummaryWriter.memberRemoved(oldPathNodeKey, node.getParentKey());
        // OBJECT_NAMED_ARRAY's pathNodeKey points at the `__array__/ARRAY`
        // layer (one level deeper than the field-name OBJECT_KEY entry). Renaming the field
        // means renaming the OBJECT_KEY parent of that ARRAY entry — the ARRAY entry itself
        // continues to carry the `__array__` synthetic name.
        if (currentKind == NodeKind.OBJECT_NAMED_ARRAY) {
          final long arrayPathNodeKey = nameNode.getPathNodeKey();
          final long objectKeyPathParent = pathSummaryWriter.lookupArrayPathParentKey(arrayPathNodeKey);
          if (objectKeyPathParent >= 0) {
            // For a SHARED path class the rename SPLITS (other instances keep their class), so
            // the record may now point at a NEW __array__/ARRAY layer — adopt the returned key.
            final long newArrayPathNodeKey =
                pathSummaryWriter.renameObjectKeyPathEntry(objectKeyPathParent, renamed, newNameKey);
            if (newArrayPathNodeKey >= 0 && newArrayPathNodeKey != arrayPathNodeKey) {
              nameNode.setPathNodeKey(newArrayPathNodeKey);
            }
          }
        } else {
          pathSummaryWriter.adaptPathForChangedNode((ImmutableNameNode) nameNode, renamed, -1, -1, newNameKey,
              OPType.SETNAME);
        }
      }
      releaseObjectKeyName(oldNameKey);

      // Array fields anchor their path key at the synthetic ARRAY layer, already adopted above.
      // Other kinds use the target path node selected by adaptPathForChangedNode.
      if (currentKind != NodeKind.OBJECT_NAMED_ARRAY) {
        nameNode.setPathNodeKey(buildPathSummary
            ? pathSummaryWriter.getNodeKey()
            : 0);
      }

      nodeReadOnlyTrx.setCurrentNode(node);
      persistUpdatedRecord((Node) node);
      if (updateHashes) {
        hashes.finish();
      }
      noteMemberAdded(nameNode.getPathNodeKey(), node.getParentKey(), node.getNodeKey());
      if (buildPathSummary) {
        for (final var listener : indexController.getChangeListenerSnapshot()) {
          listener.pathSummaryImported(true);
        }
      }

      // Re-index under the NEW name/path (see the DELETE above).
      notifySubtreeIndexChange(nameNode.getNodeKey(), IndexController.ChangeType.INSERT);
      if (container) {
        transferPathStatsForMovedSubtree((Node) node, true);
      }
      indexController.notifyAfterStructuralChange(pendingStructuralChange);
      pendingStructuralChange = -1L;

      final long updatedNodeKey = ((Node) node).getNodeKey();
      adaptUpdateOperationsForUpdate(((ImmutableJsonNode) node).getDeweyID(), updatedNodeKey);

      if (storeNodeHistory) {
        nodeToRevisionsIndex.addRevisionToRecordToRevisionsIndex(updatedNodeKey);
      }

      return this;
    } catch (final RuntimeException | Error failure) {
      if (renameStarted) {
        markRollbackOnly(failure);
      }
      if (pendingStructuralChange >= 0) {
        indexController.notifyStructuralChangeAborted(pendingStructuralChange);
      }
      throw failure;
    } finally {
      if (lock != null) {
        lock.unlock();
      }
    }
  }

  private void adaptUpdateOperationsForUpdate(final SirixDeweyID id, final long nodeKey) {
    if (!resourceSession.getResourceConfig().storeDiffs() || updateOperationsUnordered.containsKey(nodeKey)) {
      return;
    }
    updateOperationsUnordered.put(nodeKey, new DiffTuple(DiffFactory.DiffType.UPDATED, nodeKey, nodeKey, id == null
        ? null
        : new DiffDepth(id.getLevel(), id.getLevel())));
  }

  @Override
  public JsonNodeTrx setStringValue(final String value) {
    requireNonNull(value);
    if (lock != null) {
      lock.lock();
    }

    try {
      checkMutationAccess();
      final NodeKind kind = getKind();
      if (kind != NodeKind.STRING_VALUE && kind != NodeKind.OBJECT_NAMED_STRING) {
        throw new SirixUsageException("Not allowed if current node is not a string value node!");
      }
      if (kind == NodeKind.OBJECT_NAMED_STRING) {
        // Fused record carries (name, value) inline. Updating only the value is semantically
        // an in-place update — diff shows an UPDATE instead of REPLACE, and avoids
        // remove+reinsert cost.
        return setStringValueFused(value);
      }

      final byte[] byteVal = getBytes(value);
      accountMutation();

      final long nodeKey = getNodeKey();
      moveToParent();
      final long pathNodeKey = getPathNodeKey();
      moveTo(nodeKey);

      final ValueNode node = (ValueNode) nodeReadOnlyTrx.getStructuralNode();
      final boolean statsOn = pathSummaryWriter != null && pathSummaryWriter.isPathStatisticsEnabled();
      // Capture old bytes before mutation so stats can rebound on value change.
      final byte[] oldBytes = statsOn
          ? node.getRawValue().clone()
          : null;
      // Remove old value from indexes before mutating the node.
      notifyPrimitiveIndexChange(IndexController.ChangeType.DELETE, (ImmutableNode) node, pathNodeKey);
      final long oldHash = node.computeHash(bytes);
      node.setRawValue(byteVal);

      nodeReadOnlyTrx.setCurrentNode(node);
      persistUpdatedRecord(node);
      nodeHashing.adaptHashedWithUpdate(oldHash);

      // Index new value.
      notifyPrimitiveIndexChange(IndexController.ChangeType.INSERT, (ImmutableNode) node, pathNodeKey);
      if (statsOn) {
        pathSummaryWriter.removeValue(pathNodeKey, oldBytes);
        pathSummaryWriter.recordValue(pathNodeKey, byteVal, node.getNodeKey());
      }

      adaptUpdateOperationsForUpdate(node.getDeweyID(), node.getNodeKey());

      if (storeNodeHistory) {
        nodeToRevisionsIndex.addRevisionToRecordToRevisionsIndex(node.getNodeKey());
      }

      return this;
    } finally {
      if (lock != null) {
        lock.unlock();
      }
    }
  }

  @Override
  public JsonNodeTrx setBooleanValue(final boolean value) {
    if (lock != null) {
      lock.lock();
    }

    try {
      checkMutationAccess();
      final NodeKind kind = getKind();
      if (kind != NodeKind.BOOLEAN_VALUE && kind != NodeKind.OBJECT_NAMED_BOOLEAN) {
        throw new SirixUsageException("Not allowed if current node is not a boolean value node!");
      }
      if (kind == NodeKind.OBJECT_NAMED_BOOLEAN) {
        // In-place boolean update on fused record — see setStringValueFused comment.
        return setBooleanValueFused(value);
      }

      accountMutation();

      final long nodeKey = getNodeKey();
      final boolean statsOn = pathSummaryWriter != null && pathSummaryWriter.isPathStatisticsEnabled();
      final long pathNodeKey;
      if (statsOn || indexController.hasAnyPrimitiveIndex()) {
        moveToParent();
        pathNodeKey = getPathNodeKey();
      } else {
        // Only statistics and indexes use the path; without them the visit to the parent is wasted.
        pathNodeKey = -1;
      }

      // The cursor's node can be bound to the page's unmodified half; the writer's record never is.
      final BooleanValueNode node = storageEngineWriter.prepareRecordForModification(nodeKey, IndexType.DOCUMENT, -1);
      nodeReadOnlyTrx.setCurrentNode((ImmutableJsonNode) node);
      final boolean oldValue = statsOn && node.getValue();
      // Remove old value from indexes before mutating the node.
      notifyPrimitiveIndexChange(IndexController.ChangeType.DELETE, (ImmutableNode) node, pathNodeKey);
      final long oldHash = node.computeHash(bytes);
      node.setValue(value);

      persistUpdatedRecord(node);
      nodeHashing.adaptHashedWithUpdate(oldHash);

      // Index new value.
      notifyPrimitiveIndexChange(IndexController.ChangeType.INSERT, (ImmutableNode) node, pathNodeKey);
      if (statsOn) {
        pathSummaryWriter.removeBooleanValue(pathNodeKey, oldValue);
        pathSummaryWriter.recordBooleanValue(pathNodeKey, value, node.getNodeKey());
      }

      adaptUpdateOperationsForUpdate(node.getDeweyID(), node.getNodeKey());

      if (storeNodeHistory) {
        nodeToRevisionsIndex.addRevisionToRecordToRevisionsIndex(node.getNodeKey());
      }

      return this;
    } finally {
      if (lock != null) {
        lock.unlock();
      }
    }
  }

  @Override
  public JsonNodeTrx setNumberValue(final Number value) {
    JsonNumber.requireStorable(value);
    if (lock != null) {
      lock.lock();
    }

    try {
      checkMutationAccess();
      final NodeKind kind = getKind();
      if (kind != NodeKind.NUMBER_VALUE && kind != NodeKind.OBJECT_NAMED_NUMBER) {
        throw new SirixUsageException("Not allowed if current node is not a number value node!");
      }
      if (kind == NodeKind.OBJECT_NAMED_NUMBER) {
        // In-place number update on fused record — see setStringValueFused comment.
        return setNumberValueFused(value);
      }
      accountMutation();

      final long nodeKey = getNodeKey();
      moveToParent();
      final long pathNodeKey = getPathNodeKey();
      moveTo(nodeKey);

      final NumericValueNode node = (NumericValueNode) nodeReadOnlyTrx.getStructuralNode();
      final boolean statsOn = pathSummaryWriter != null && pathSummaryWriter.isPathStatisticsEnabled();
      final Number oldValue = statsOn && node.getValue() != null
          ? node.getValue()
          : 0L;
      // Remove old value from indexes before mutating the node.
      notifyPrimitiveIndexChange(IndexController.ChangeType.DELETE, (ImmutableNode) node, pathNodeKey);
      final long oldHash = node.computeHash(bytes);
      node.setValue(value);

      nodeReadOnlyTrx.setCurrentNode(node);
      persistUpdatedRecord(node);
      nodeHashing.adaptHashedWithUpdate(oldHash);

      // Index new value.
      notifyPrimitiveIndexChange(IndexController.ChangeType.INSERT, (ImmutableNode) node, pathNodeKey);
      if (statsOn) {
        removeNumericPathStat(pathNodeKey, oldValue);
        recordNumericPathStat(pathNodeKey, value, node.getNodeKey());
      }

      adaptUpdateOperationsForUpdate(node.getDeweyID(), node.getNodeKey());

      if (storeNodeHistory) {
        nodeToRevisionsIndex.addRevisionToRecordToRevisionsIndex(node.getNodeKey());
      }

      return this;
    } finally {
      if (lock != null) {
        lock.unlock();
      }
    }
  }

  // ////////////////////////////////////////////////////////////
  // fused OBJECT_NAMED_* in-place value setters
  // ////////////////////////////////////////////////////////////
  //
  // These mirror the legacy OBJECT_*_VALUE setters: update the primitive value in-place
  // on the same record (so the nodeKey is preserved), index DELETE+INSERT around the
  // mutation, update path statistics, and emit an UPDATED diff event. Preserving the
  // nodeKey means a semantic "value change" surfaces to the user as an update in
  // BasicJsonDiff, matching legacy-mode behavior. The alternative — remove+reinsert via
  // replaceObjectRecordValue — would emit REPLACE, shift subsequent nodeKeys, and pay
  // both a delete and an insert of the full record.

  private JsonNodeTrx setStringValueFused(final String value) {
    final byte[] byteVal = getBytes(value);
    accountMutation();

    final long nodeKey = getNodeKey();
    ObjectNamedStringNode node = storageEngineWriter.prepareRecordForModification(nodeKey, IndexType.DOCUMENT, -1);
    final long pathNodeKey = node.getPathNodeKey();

    final boolean statsOn = pathSummaryWriter != null && pathSummaryWriter.isPathStatisticsEnabled();
    final byte[] oldBytes = statsOn
        ? node.getRawValue().clone()
        : null;

    notifyPrimitiveIndexChange(IndexController.ChangeType.DELETE, node, pathNodeKey);
    final long oldHash = node.computeHash(bytes);
    node.setRawValue(byteVal);

    // Persist before re-acquiring. If the encoded record crossed the inline ceiling,
    // setRawValue deliberately unbound it and queued an overflow snapshot. Re-acquiring first
    // would return that pre-revision snapshot and overwrite this update's revision metadata.
    persistUpdatedRecord(node);
    node = storageEngineWriter.prepareRecordForModification(nodeKey, IndexType.DOCUMENT, -1);
    nodeReadOnlyTrx.setCurrentNode(node);
    nodeHashing.adaptHashedWithUpdate(oldHash);

    notifyPrimitiveIndexChange(IndexController.ChangeType.INSERT, node, pathNodeKey);
    if (statsOn) {
      pathSummaryWriter.removeValue(pathNodeKey, oldBytes);
      pathSummaryWriter.recordValue(pathNodeKey, byteVal, node.getNodeKey());
    }

    adaptUpdateOperationsForUpdate(node.getDeweyID(), node.getNodeKey());

    if (storeNodeHistory) {
      nodeToRevisionsIndex.addRevisionToRecordToRevisionsIndex(node.getNodeKey());
    }

    return this;
  }

  private JsonNodeTrx setBooleanValueFused(final boolean value) {
    accountMutation();

    final long nodeKey = getNodeKey();
    ObjectNamedBooleanNode node = storageEngineWriter.prepareRecordForModification(nodeKey, IndexType.DOCUMENT, -1);
    final long pathNodeKey = node.getPathNodeKey();

    final boolean statsOn = pathSummaryWriter != null && pathSummaryWriter.isPathStatisticsEnabled();
    final boolean oldValue = statsOn && node.getValue();

    notifyPrimitiveIndexChange(IndexController.ChangeType.DELETE, node, pathNodeKey);
    final long oldHash = node.computeHash(bytes);
    node.setValue(value);

    // Persist before re-acquiring; see setStringValueFused for the inline-to-overflow case.
    persistUpdatedRecord(node);
    node = storageEngineWriter.prepareRecordForModification(nodeKey, IndexType.DOCUMENT, -1);
    nodeReadOnlyTrx.setCurrentNode(node);
    nodeHashing.adaptHashedWithUpdate(oldHash);

    notifyPrimitiveIndexChange(IndexController.ChangeType.INSERT, node, pathNodeKey);
    if (statsOn) {
      pathSummaryWriter.removeBooleanValue(pathNodeKey, oldValue);
      pathSummaryWriter.recordBooleanValue(pathNodeKey, value, node.getNodeKey());
    }

    adaptUpdateOperationsForUpdate(node.getDeweyID(), node.getNodeKey());

    if (storeNodeHistory) {
      nodeToRevisionsIndex.addRevisionToRecordToRevisionsIndex(node.getNodeKey());
    }

    return this;
  }

  private JsonNodeTrx setNumberValueFused(final Number value) {
    accountMutation();

    final long nodeKey = getNodeKey();
    ObjectNamedNumberNode node = storageEngineWriter.prepareRecordForModification(nodeKey, IndexType.DOCUMENT, -1);
    final long pathNodeKey = node.getPathNodeKey();

    final boolean statsOn = pathSummaryWriter != null && pathSummaryWriter.isPathStatisticsEnabled();
    final Number oldValue = statsOn && node.getValue() != null
        ? node.getValue()
        : 0L;

    notifyPrimitiveIndexChange(IndexController.ChangeType.DELETE, node, pathNodeKey);
    final long oldHash = node.computeHash(bytes);
    node.setValue(value);

    // Persist before re-acquiring; see setStringValueFused for the inline-to-overflow case.
    persistUpdatedRecord(node);
    node = storageEngineWriter.prepareRecordForModification(nodeKey, IndexType.DOCUMENT, -1);
    nodeReadOnlyTrx.setCurrentNode(node);
    nodeHashing.adaptHashedWithUpdate(oldHash);

    notifyPrimitiveIndexChange(IndexController.ChangeType.INSERT, node, pathNodeKey);
    if (statsOn) {
      removeNumericPathStat(pathNodeKey, oldValue);
      recordNumericPathStat(pathNodeKey, value, node.getNodeKey());
    }

    adaptUpdateOperationsForUpdate(node.getDeweyID(), node.getNodeKey());

    if (storeNodeHistory) {
      nodeToRevisionsIndex.addRevisionToRecordToRevisionsIndex(node.getNodeKey());
    }

    return this;
  }

  // ////////////////////////////////////////////////////////////
  // insert operation
  // ////////////////////////////////////////////////////////////

  /**
   * Adapting everything for insert operations. Accepts the new node's structural keys directly to
   * avoid a moveTo call — the caller already knows these values from the factory call.
   *
   * @param structNodeKey the new node's key
   * @param parentKey the new node's parent key
   * @param leftSibKey the new node's left sibling key
   * @param rightSibKey the new node's right sibling key
   * @param resolveParentPathNodeKey whether to resolve and return the parent path node key
   * @return the parent path node key if available, otherwise {@code -1}
   * @throws SirixIOException if anything weird happens
   */
  private long adaptForInsert(final long structNodeKey, final long parentKey, final long leftSibKey,
      final long rightSibKey, final boolean resolveParentPathNodeKey) {
    markStructuralMutation();
    final boolean hasLeft = leftSibKey != Fixed.NULL_NODE_KEY.getStandardProperty();
    final boolean hasRight = rightSibKey != Fixed.NULL_NODE_KEY.getStandardProperty();

    // Inserting before a sibling can shift previously captured ordinals (including ancestors of
    // nested diffs). Dropping all hints avoids suffix renumbering and keeps arbitrary edits exact.
    if (hasRight) {
      ingestArrayPositions = null;
    }

    // Phase 1: Update parent — childCount + firstChild/lastChild if no siblings.
    // Complete all parent modifications BEFORE acquiring any sibling singletons.
    final StructNode parent = storageEngineWriter.prepareRecordForModificationDocument(parentKey);
    NodeRevisions.stamp(parent, storageEngineWriter.getRevisionNumber());
    final long parentPathNodeKey = resolveParentPathNodeKey
        ? getPathNodeKey(parent)
        : -1;
    if (storeChildCount) {
      parent.incrementChildCount();
    }
    if (captureIngestArrayPositions && !hasRight && nodeHashing.isBulkInsert()
        && (parent.getKind() == NodeKind.ARRAY || parent.getKind() == NodeKind.OBJECT_NAMED_ARRAY)) {
      // The parent is already bound for linkage maintenance; its running count is the append's
      // ordinal. No cursor navigation, input prepass, or persisted per-node index is needed.
      final long position = parent.getChildCount() - 1;
      if (position >= 0 && position <= Integer.MAX_VALUE) {
        if (ingestArrayPositions == null) {
          ingestArrayPositions = new Long2IntOpenHashMap();
          ingestArrayPositions.defaultReturnValue(-1);
        }
        ingestArrayPositions.put(structNodeKey, (int) position);
      }
    }
    if (!hasLeft) {
      parent.setFirstChildKey(structNodeKey);
    }
    if (!hasRight) {
      parent.setLastChildKey(structNodeKey);
    }
    installRecord(parent);

    // Phase 2: Update left sibling
    if (hasLeft) {
      final StructNode leftSib = storageEngineWriter.prepareRecordForModificationDocument(leftSibKey);
      NodeRevisions.stamp(leftSib, storageEngineWriter.getRevisionNumber());
      leftSib.setRightSiblingKey(structNodeKey);
      installRecord(leftSib);
    }

    // Phase 3: Update right sibling
    if (hasRight) {
      final StructNode rightSib = storageEngineWriter.prepareRecordForModificationDocument(rightSibKey);
      NodeRevisions.stamp(rightSib, storageEngineWriter.getRevisionNumber());
      rightSib.setLeftSiblingKey(structNodeKey);
      installRecord(rightSib);
    }

    return parentPathNodeKey;
  }

  // ////////////////////////////////////////////////////////////
  // end of insert operation
  // ////////////////////////////////////////////////////////////

  // ////////////////////////////////////////////////////////////
  // remove operation
  // ////////////////////////////////////////////////////////////

  /**
   * Adapting everything for remove operations.
   *
   * @param oldNode pointer of the old node to be replaced
   * @throws SirixException if anything weird happens
   */
  private void adaptForRemove(final StructNode oldNode) {
    ingestArrayPositions = null;
    assert oldNode != null;
    markStructuralMutation();
    // Capture all needed values from oldNode before any prepareRecordForModification calls.
    // With write-path singletons, subsequent calls for the same kind would overwrite the singleton.
    final long leftSibKey = oldNode.getLeftSiblingKey();
    final long rightSibKey = oldNode.getRightSiblingKey();
    final long parentKey = oldNode.getParentKey();
    final boolean hasLeft = oldNode.hasLeftSibling();
    final boolean hasRight = oldNode.hasRightSibling();

    // Phase 1: Adapt left sibling node if there is one.
    if (hasLeft) {
      final StructNode leftSibling =
          storageEngineWriter.prepareRecordForModification(leftSibKey, IndexType.DOCUMENT, -1);
      leftSibling.setRightSiblingKey(rightSibKey);
      persistUpdatedRecord(leftSibling);
    }

    // Phase 2: Adapt right sibling node if there is one.
    if (hasRight) {
      final StructNode rightSibling =
          storageEngineWriter.prepareRecordForModification(rightSibKey, IndexType.DOCUMENT, -1);
      rightSibling.setLeftSiblingKey(leftSibKey);
      persistUpdatedRecord(rightSibling);
    }

    // Phase 3: Adapt parent
    final StructNode parent = storageEngineWriter.prepareRecordForModification(parentKey, IndexType.DOCUMENT, -1);
    if (!hasLeft) {
      parent.setFirstChildKey(rightSibKey);
    }
    if (!hasRight) {
      parent.setLastChildKey(leftSibKey);
    }
    if (storeChildCount) {
      parent.decrementChildCount();
    }
    persistUpdatedRecord(parent);

    // Remove non-structural nodes of old node.
    if (oldNode.getKind() == NodeKind.ELEMENT) {
      moveTo(oldNode.getNodeKey());
      // removeNonStructural();
    }

    // Remove old node.
    moveTo(oldNode.getNodeKey());
    storageEngineWriter.removeRecord(oldNode.getNodeKey(), IndexType.DOCUMENT, -1);
  }

  // ////////////////////////////////////////////////////////////
  // end of remove operation
  // ////////////////////////////////////////////////////////////

  /**
   * Refreshes the per-revision half of the ingest-ordinal gate against the revision the transaction
   * is about to write, which is the {@code revisionNumber}
   * {@link #serializeUpdateDiffsWithIngestPositions} will see.
   */
  private void refreshIngestArrayPositionCapture() {
    captureIngestArrayPositions = ingestArrayPositionsConfigured && nodeReadOnlyTrx.getRevisionNumber() - 1 > 0;
  }

  @Override
  protected void serializeUpdateDiffs(final int revisionNumber) {
    try {
      final Runnable publish = serializeUpdateDiffsWithIngestPositions(revisionNumber);
      if (publish != null) {
        publish.run();
      }
    } finally {
      clearUpdateDiffsAfterAsyncCommit();
    }
  }

  @Override
  protected @Nullable Runnable prepareUpdateDiffsForAsyncCommit(final int revisionNumber) {
    return serializeUpdateDiffsWithIngestPositions(revisionNumber);
  }

  @Override
  protected void clearUpdateDiffsAfterAsyncCommit() {
    ingestArrayPositions = null;
    if (!nodeHashing.isBulkInsert()) {
      beforeBulkInsertionRevisionNumber = -1;
      suppressUpdateDiffs = false;
      updateOperationsUnordered.clear();
    }
  }

  private @Nullable Runnable serializeUpdateDiffsWithIngestPositions(final int revisionNumber) {
    final int oldRevisionNumber = diffStartingRevision(revisionNumber);
    if (nodeHashing.isBulkInsert() || suppressUpdateDiffs || oldRevisionNumber <= 0) {
      return null;
    }
    final var diffSerializer = new JsonDiffSerializer(this.databaseName, (JsonResourceSession) resourceSession,
        oldRevisionNumber, revisionNumber, updateOperationsUnordered.values());
    final var jsonDiff = revisionNumber > resourceSession.getMostRecentRevisionNumber()
        ? diffSerializer.serializeSidecarFromFrozenEpoch(this, ingestArrayPositions)
        : ingestArrayPositions == null
            ? diffSerializer.serializeSidecar()
            : diffSerializer.serializeSidecar(ingestArrayPositions);
    final Path diff = resourceSession.getResourceConfig()
                                     .getResource()
                                     .resolve(ResourceConfiguration.ResourcePaths.UPDATE_OPERATIONS.getPath())
                                     .resolve("diffFromRev" + oldRevisionNumber + "toRev" + revisionNumber + ".json");
    // Only immutable data crosses the async hardening boundary. Do not retain this writer,
    // its mutable operation map, ingest hints, cursor or path-summary reader in the action.
    return () -> publishUpdateDiff(diff, jsonDiff);
  }

  private static void publishUpdateDiff(final Path diff, final String jsonDiff) {
    try {
      JsonDiffSidecar.writeAtomically(diff, jsonDiff);
    } catch (final IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  private int diffStartingRevision(final int revisionNumber) {
    return beforeBulkInsertionRevisionNumber < 0
        ? revisionNumber - 1
        : beforeBulkInsertionRevisionNumber;
  }

  @Override
  protected void afterRollback() {
    beforeBulkInsertionRevisionNumber = -1;
    suppressUpdateDiffs = false;
  }

  @Override
  protected void afterRevert() {
    replaySourceResource = null;
    replaySourceIdentity = null;
    beforeBulkInsertionRevisionNumber = -1;
    suppressUpdateDiffs = resourceSession.getResourceConfig().storeDiffs();
  }

  @Override
  protected JsonNodeTrx self() {
    return this;
  }

  @Override
  protected AbstractNodeHashing<ImmutableNode, JsonNodeReadOnlyTrx> reInstantiateNodeHashing(
      StorageEngineWriter storageEngineWriter) {
    return new JsonNodeHashing(resourceSession.getResourceConfig(), nodeReadOnlyTrx, storageEngineWriter);
  }

  @Override
  protected JsonNodeFactory reInstantiateNodeFactory(StorageEngineWriter storageEngineWriter) {
    // Writer replacement also covers rollback, revert, and intermediate async commits.
    ingestArrayPositions = null;
    refreshIngestArrayPositionCapture();
    final var factory = new JsonNodeFactoryImpl(hashFunction, storageEngineWriter);
    wireWriteSingletonBinder(factory, storageEngineWriter);
    return factory;
  }

  private static void wireWriteSingletonBinder(final JsonNodeFactoryImpl factory,
      final StorageEngineWriter storageEngineWriter) {
    storageEngineWriter.setWriteSingletonBinder(factory::bindWriteSingleton);
  }

  @Nullable
  private Path replaySourceResource;
  @Nullable
  private UUID replaySourceIdentity;
  private int replaySourceRevision;
  private int replayDestinationRevision;

  @Nullable
  static volatile BiConsumer<String, JsonNodeTrx> replayTestHook;

  private void replayCheckpoint(final String phase) {
    final var hook = replayTestHook;
    if (hook != null) {
      hook.accept(phase, this);
    }
  }

  @Override
  public void importRevision(final JsonIdentityDelta delta, final JsonNodeReadOnlyTrx source) {
    requireNonNull(delta);
    requireNonNull(source);
    runLocked(() -> importRevisionLocked(delta, source));
  }

  private void importRevisionLocked(final JsonIdentityDelta delta, final JsonNodeReadOnlyTrx source) {
    requireCleanImportEpoch();
    final var manifest = delta.manifest();
    final var sourceConfig = source.getResourceSession().getResourceConfig();
    final var targetConfig = resourceSession.getResourceConfig();
    if (source.getStorageEngineReader().hasTrxIntentLog()
        || source.getRevisionNumber() > source.getResourceSession().getMostRecentRevisionNumber()
        || !manifest.sourceResource().equals(sourceConfig.getResource().toAbsolutePath().normalize())
        || !manifest.sourceIdentity().equals(sourceConfig.resourceUuid)
        || manifest.targetRevision() != source.getRevisionNumber()
        || manifest.targetFrontier() != source.getMaxNodeKey() || manifest.destinationRevision() != getRevisionNumber()
        || manifest.deweyIDs() != sourceConfig.areDeweyIDsStored
        || manifest.deweyIDs() != targetConfig.areDeweyIDsStored || manifest.hashType() != sourceConfig.hashType
        || manifest.hashType() != targetConfig.hashType || sourceConfig.withPathSummary != targetConfig.withPathSummary
        || sourceConfig.withPathStatistics != targetConfig.withPathStatistics
        || sourceConfig.storeChildCount() != targetConfig.storeChildCount()
        || sourceConfig.storeNodeHistory() != targetConfig.storeNodeHistory()) {
      throw new IllegalArgumentException("Identity replay source, epoch or resource configuration mismatch");
    }
    if (replaySourceResource == null) {
      if (manifest.baseRevision() != 0 || manifest.baseFrontier() != 0 || getRevisionNumber() != 1
          || getMaxNodeKey() != 0 || !delta.puts().containsKey(0)) {
        throw new IllegalArgumentException("Initial identity import requires a fresh destination");
      }
    } else if (!replaySourceResource.equals(manifest.sourceResource())
        || !manifest.sourceIdentity().equals(replaySourceIdentity) || replaySourceRevision != manifest.baseRevision()
        || manifest.targetRevision() != replaySourceRevision + 1
        || replayDestinationRevision + 1 != manifest.destinationRevision()
        || getMaxNodeKey() != manifest.baseFrontier()) {
      throw new IllegalArgumentException("Identity replay does not name the destination's exact base epoch");
    }
    final Set<IndexDef> initialDefinitions = manifest.baseRevision() == 0
        ? Set.copyOf(indexController.getIndexes().getIndexDefs())
        : Set.of();
    installRevision(delta, new JsonSourceSideState(source, manifest), initialDefinitions, null,
        source.getStorageEngineReader()
              .getActualRevisionRootPage()
              .getLastRevertRevision() == manifest.targetRevision());
    replaySourceResource = manifest.sourceResource();
    replaySourceIdentity = manifest.sourceIdentity();
    replaySourceRevision = manifest.targetRevision();
    replayDestinationRevision = manifest.destinationRevision();
  }

  @Override
  public void importRevision(final JsonRevisionStream revision) {
    requireNonNull(revision);
    runLocked(() -> {
      requireCleanImportEpoch();
      if (revision.revision() != getRevisionNumber()) {
        throw new IllegalArgumentException(
            "Revision " + revision.revision() + " is not the next one, which is " + getRevisionNumber());
      }
      if (getMaxNodeKey() == 0) {
        loadRevision(revision);
        return;
      }
      final List<IndexDef> definitions = revision.definitions();
      final var side = new JsonDetachedSideState(revision, storageEngineWriter);
      final var delta = JsonIdentityDelta.read(detachedManifest(revision), revision);
      requireSameKinds(delta);
      installRevision(delta, side, Set.of(), new ImportedState(revision.commit(), definitions == null
          ? List.copyOf(indexController.getIndexes().getIndexDefs())
          : definitions), false);
    });
  }

  /** What a revision from outside the store says beside its nodes, paths and node histories. */
  private record ImportedState(ImportedCommit commit, List<IndexDef> definitions) {
  }

  /** No operation gives a node another kind, so a comparison of revisions does not expect it. */
  private void requireSameKinds(final JsonIdentityDelta delta) {
    for (final var target : delta.puts().values()) {
      if (moveTo(target.key()) && getKind() != target.kind()) {
        throw new IllegalStateException("Node " + target.key() + " is of another kind than before");
      }
    }
  }

  /** The epoch of a revision from outside the store: its own revision numbers stay. */
  private JsonReplayManifest detachedManifest(final JsonRevisionStream revision) {
    final var config = resourceSession.getResourceConfig();
    return new JsonReplayManifest(JsonReplayManifest.VERSION, config.getResource(), config.resourceUuid,
        revision.revision() - 1, revision.revision(), revision.revision(), getMaxNodeKey(), revision.maxNodeKey(),
        config.areDeweyIDsStored, config.hashType);
  }

  /**
   * Load the first content of the empty document. The nodes arrive with all their links, so each one
   * is written once and forgotten; storage epochs write full pages out in between. The tree is
   * checked, and the path statistics and indexes are built, from the stored nodes.
   */
  private void loadRevision(final JsonRevisionStream revision) {
    suppressUpdateDiffs = true;
    final var controller = (JsonIndexController) indexController;
    final List<IndexDef> stated = revision.definitions();
    final List<IndexDef> definitions = stated == null
        ? List.copyOf(controller.getIndexes().getIndexDefs())
        : stated;
    final Set<IndexDef> missing = controller.dropForImport(definitions, true, this);
    final var side = new JsonDetachedSideState(revision, storageEngineWriter);
    importPaths(side);
    final JsonReplayManifest manifest = detachedManifest(revision);
    storageEngineWriter.getActualRevisionRootPage().setMaxNodeKeyInDocumentIndex(revision.maxNodeKey());
    long nodes = 1;
    while (revision.nextNode()) {
      final JsonReplayRecord record = revision.node();
      if (record == null || record.key() > revision.maxNodeKey()) {
        throw new IllegalStateException("Node " + revision.key() + " does not exist");
      }
      requirePath(record);
      final String name = record.name();
      if (name != null) {
        storageEngineWriter.getNamePage(storageEngineWriter.getActualRevisionRootPage())
                           .importJsonName(record.nameKey(), name, storageEngineWriter);
      }
      final StructNode node = JsonReplayNodeFactory.stage(record, manifest, hashFunction);
      JsonReplayNodeFactory.link(node, record);
      storageEngineWriter.persistRecord(node, IndexType.DOCUMENT, -1);
      if (record.key() != 0) {
        nodes++;
      }
      bulkAccountMutations(1);
    }
    while (revision.nextHistory()) {
      JsonDetachedSideState.importHistoryEntry(storageEngineWriter, revision);
      bulkAccountMutations(1);
    }
    // An empty document has no names, and so no kept ones.
    importKeptNames(JsonDetachedSideState.keptNames(revision, new Int2ObjectRBTreeMap<>()));
    final boolean statistics = pathSummaryWriter != null && pathSummaryWriter.isPathStatisticsEnabled();
    JsonImportedTree.check(this, nodes, () -> {
      if (statistics) {
        transferPathStatForRecord(nodeReadOnlyTrx.getNode(), true);
      }
    });
    moveToDocumentRoot();
    controller.buildForImport(missing, definitions, this);
    moveToDocumentRoot();
    commitImported(revision.commit());
  }

  private void importKeptNames(final Int2ObjectSortedMap<String> kept) {
    storageEngineWriter.getNamePage(storageEngineWriter.getActualRevisionRootPage())
                       .importKeptJsonNames(kept, storageEngineWriter);
  }

  private JsonReplayPaths.Changes importPaths(final JsonReplaySideState side) {
    final var importedPaths = side.importPaths(storageEngineWriter);
    if (pathSummaryWriter != null) {
      pathSummaryWriter.getPathSummary().applyImportedChanges(importedPaths.records(), importedPaths.logicalRoots());
    }
    return importedPaths;
  }

  private void requirePath(final JsonReplayRecord record) {
    if (record.pathKey() > 0
        && (pathSummaryWriter == null || !pathSummaryWriter.getPathSummary().moveTo(record.pathKey()))) {
      throw new IllegalStateException(
          "Node " + record.key() + " names path " + record.pathKey() + ", which does not exist");
    }
  }

  /**
   * @param sourceReverted whether the source is another resource and its commit published a revert;
   *        an {@code imported} revision says so itself
   */
  private void installRevision(final JsonIdentityDelta delta, final JsonReplaySideState side,
      final Set<IndexDef> initialDefinitions, final @Nullable ImportedState imported, final boolean sourceReverted) {
    final var manifest = delta.manifest();
    beginCompoundOperation();
    try {
      checkAccessAndCommit();
      final var controller = (JsonIndexController) indexController;
      final Set<IndexDef> missing = imported == null
          ? initialDefinitions
          : controller.dropForImport(imported.definitions(), false, this);
      if (!initialDefinitions.isEmpty()) {
        // Preflight guarantees a fresh, clean document epoch. The only uncommitted state belongs
        // to these declarations. Abort their exact load owners and retire their fresh trees;
        // completed-tree builds must still pass the ordinary virgin-tree guard.
        rollback();
      }
      final boolean indexedTransition =
          manifest.baseRevision() != 0 && (indexController.hasProjectionIndex() || indexController.hasValidTimeIndex())
              && (!delta.puts().isEmpty() || !delta.deletes().isEmpty());
      if (indexedTransition) {
        for (final var listener : indexController.getChangeListenerSnapshot()) {
          if (listener instanceof final ProjectionIndexChangeListener projection) {
            projection.beginIdentityImport(delta);
          } else if (listener instanceof final JsonValidTimeIndexListener validTime) {
            validTime.beginIdentityImport(delta);
          }
        }
      }
      final Int2ObjectSortedMap<String> keptNamesBefore =
          storageEngineWriter.getNamePage(storageEngineWriter.getActualRevisionRootPage())
                             .keptJsonNames(storageEngineWriter);
      final LongSet reclassified = replayReclassifiedValues(delta);
      final LongSet additionalIndexKeys = replayAdditionalIndexKeys(delta);
      additionalIndexKeys.addAll(reclassified);
      final boolean derivesStatistics =
          side.derivesStatistics() && pathSummaryWriter != null && pathSummaryWriter.isPathStatisticsEnabled();
      final LongSet recounted = derivesStatistics
          ? replayRecountedValues(delta)
          : LongSets.EMPTY_SET;
      if (derivesStatistics) {
        replayStatistics(delta.deletes(), false);
        replayStatistics(recounted, false);
        replayStatistics(reclassified, false);
      }
      // Direct record import cannot truthfully emit a public mutation sidecar. Cache miss is safe.
      suppressUpdateDiffs = true;
      for (final long key : additionalIndexKeys) {
        replayNotifyIndex(key, IndexController.ChangeType.DELETE);
      }
      for (final long key : delta.deletes()) {
        replayRemoveDerivedState(key);
      }
      for (final long key : delta.puts().keySet()) {
        if (!replayRemoveDerivedState(key)) {
          ReplayWorkDiagnostics.identityCreated();
        }
      }
      final var namePage = storageEngineWriter.getNamePage(storageEngineWriter.getActualRevisionRootPage());
      for (final var record : delta.puts().values()) {
        final String name = record.name();
        if (name != null) {
          namePage.importJsonName(record.nameKey(), name, storageEngineWriter);
        }
        ReplayWorkDiagnostics.recordStaged();
        storageEngineWriter.persistRecord(JsonReplayNodeFactory.stage(record, manifest, hashFunction),
            IndexType.DOCUMENT, -1);
      }
      replayCheckpoint("identities-staged");
      for (final var record : delta.puts().values()) {
        final StructNode staged =
            storageEngineWriter.prepareRecordForModification(record.key(), IndexType.DOCUMENT, -1);
        JsonReplayNodeFactory.link(staged, record);
        storageEngineWriter.persistRecord(staged, IndexType.DOCUMENT, -1);
      }
      for (final long key : delta.deletes()) {
        storageEngineWriter.removeRecord(key, IndexType.DOCUMENT, -1);
      }
      storageEngineWriter.getActualRevisionRootPage().setMaxNodeKeyInDocumentIndex(manifest.targetFrontier());
      moveToDocumentRoot();
      replayCheckpoint("links-installed");
      JsonReplayTransitionValidator.validate(this, delta);
      final var importedPaths = importPaths(side);
      side.importHistory(storageEngineWriter);
      importKeptNames(side.keptNames(keptNamesBefore));
      if (imported != null) {
        for (final var record : delta.puts().values()) {
          requirePath(record);
        }
      }
      if (derivesStatistics) {
        replayStatistics(recounted, true);
        replayStatistics(reclassified, true);
      }
      for (final var listener : indexController.getChangeListenerSnapshot()) {
        listener.pathSummaryImported(importedPaths.namespaceChanged());
      }
      for (final long key : delta.puts().keySet()) {
        replayNotifyIndex(key, IndexController.ChangeType.INSERT);
      }
      for (final long key : additionalIndexKeys) {
        replayNotifyIndex(key, IndexController.ChangeType.INSERT);
      }
      if (indexedTransition) {
        for (final var listener : indexController.getChangeListenerSnapshot()) {
          if (listener instanceof final ProjectionIndexChangeListener projection) {
            projection.completeIdentityImport();
          } else if (listener instanceof final JsonValidTimeIndexListener validTime) {
            validTime.completeIdentityImport();
          }
        }
      }
      if (imported != null) {
        controller.buildForImport(missing, imported.definitions(), this);
      } else {
        controller.completeInitialIdentityImport(missing, this);
      }
      moveToDocumentRoot();
      replayCheckpoint("derived-state-finalized");
      replayCheckpoint("before-publish");
      if (imported != null) {
        commitImported(imported.commit());
      } else {
        if (sourceReverted) {
          // TXN-406: the source commit published a revert, so its copy publishes one too. History
          // readers and the conditional-write gate then answer in the copy as in the source.
          storageEngineWriter.getActualRevisionRootPage().markRevertPublished();
        }
        commit();
      }
    } catch (final RuntimeException | Error failure) {
      if (resourceSession.getMostRecentRevisionNumber() < manifest.destinationRevision()) {
        try {
          rollback();
          if (!initialDefinitions.isEmpty()) {
            ((JsonIndexController) indexController).restoreInitialIdentityDeclarations(initialDefinitions, this);
          }
        } catch (final RuntimeException | Error cleanupFailure) {
          @SuppressWarnings("ReferenceEquality")
          final boolean distinctFailure = cleanupFailure != failure;
          if (distinctFailure) {
            try {
              failure.addSuppressed(cleanupFailure);
            } catch (final RuntimeException | Error ignored) {
              // Keep the original import failure even if diagnostic suppression cannot allocate.
            }
          }
        }
      }
      throw failure;
    } finally {
      endCompoundOperation();
    }
  }

  /**
   * A renamed path class can keep its PCR while changing a filtered index's membership. Such a
   * descendant need not have a document PUT. Bracket its index entry using the old/final namespace
   * without rewriting its unchanged identity or its name reference count.
   */
  private LongSet replayAdditionalIndexKeys(final JsonIdentityDelta delta) {
    if (!hasFilteredReplayIndex()) {
      return new LongOpenHashSet();
    }
    final LongSet additional = new LongOpenHashSet();
    final LongSet visited = new LongOpenHashSet();
    for (final var target : delta.puts().values()) {
      final long root = target.key();
      if (!moveTo(root) || visited.contains(root)) {
        continue;
      }
      final String oldName = getKind().playsObjectKeyRole()
          ? getName().getLocalName()
          : null;
      if (getParentKey() == target.parent() && getKind() == target.kind() && Objects.equals(oldName, target.name())) {
        continue;
      }
      for (;;) {
        final long key = getNodeKey();
        if (visited.add(key)) {
          if (!delta.puts().containsKey(key) && !delta.deletes().contains(key)) {
            additional.add(key);
          }
          if (moveToFirstChild()) {
            continue;
          }
        }
        while (getNodeKey() != root && !hasRightSibling()) {
          moveToParent();
        }
        if (getNodeKey() == root) {
          break;
        }
        moveToRightSibling();
      }
    }
    return additional;
  }

  /**
   * An array element has no path of its own: it counts, and is indexed, under the class of its array.
   * When the array changes its class, its unchanged elements have to follow.
   */
  private LongSet replayReclassifiedValues(final JsonIdentityDelta delta) {
    final LongSet values = new LongOpenHashSet();
    if (!buildPathSummary) {
      return values;
    }
    for (final var target : delta.puts().values()) {
      if ((target.kind() != NodeKind.ARRAY && target.kind() != NodeKind.OBJECT_NAMED_ARRAY) || !moveTo(target.key())
          || getPathNodeKey() == target.pathKey() || !moveToFirstChild()) {
        continue;
      }
      do {
        final long key = getNodeKey();
        switch (getKind()) {
          case STRING_VALUE, NUMBER_VALUE, BOOLEAN_VALUE, NULL_VALUE -> {
            if (!delta.puts().containsKey(key) && !delta.deletes().contains(key)) {
              values.add(key);
            }
          }
          default -> {
            // Every other node names its own class.
          }
        }
      } while (moveToRightSibling());
    }
    return values;
  }

  /**
   * The written nodes whose value, or whose path class, is another one than before. The others keep
   * their place in the statistics: to take a value out marks the bounds it touches as unknown.
   */
  private LongSet replayRecountedValues(final JsonIdentityDelta delta) {
    final LongSet recounted = new LongOpenHashSet();
    for (final var target : delta.puts().values()) {
      if (target.kind() != NodeKind.JSON_DOCUMENT && !(moveTo(target.key()) && holdsValueOf(target, delta))) {
        recounted.add(target.key());
      }
    }
    return recounted;
  }

  /** Whether the node under the cursor counts like the record that replaces it. */
  private boolean holdsValueOf(final JsonReplayRecord target, final JsonIdentityDelta delta) {
    final boolean sameValue = switch (target.kind()) {
      case STRING_VALUE, OBJECT_NAMED_STRING -> getValue().equals(target.stringValue());
      case NUMBER_VALUE, OBJECT_NAMED_NUMBER -> getNumberValue().equals(target.numberValue());
      case BOOLEAN_VALUE, OBJECT_NAMED_BOOLEAN -> getBooleanValue() == target.booleanValue();
      default -> true;
    };
    if (!sameValue || target.kind().playsObjectKeyRole()) {
      return sameValue && getPathNodeKey() == target.pathKey();
    }
    // An array element counts under the class of its array.
    if (getParentKey() != target.parent()) {
      return false;
    }
    final JsonReplayRecord parent = delta.puts().get(target.parent());
    return parent == null || !moveToParent() || getPathNodeKey() == parent.pathKey();
  }

  /** Subtract the values of the nodes from the statistics of their path classes, or add them. */
  private void replayStatistics(final LongSet keys, final boolean add) {
    for (final var iterator = keys.iterator(); iterator.hasNext();) {
      if (moveTo(iterator.nextLong())) {
        transferPathStatForRecord(nodeReadOnlyTrx.getNode(), add);
      }
    }
  }

  private boolean hasFilteredReplayIndex() {
    for (final IndexDef definition : indexController.getIndexes().getIndexDefs()) {
      if ((definition.isPathIndex() || definition.isCasIndex()) && !definition.getPaths().isEmpty()) {
        return true;
      }
    }
    return false;
  }

  private boolean replayRemoveDerivedState(final long key) {
    if (!moveTo(key)) {
      return false;
    }
    replayNotifyIndex(key, IndexController.ChangeType.DELETE);
    if (getKind().playsObjectKeyRole()) {
      storageEngineWriter.getNamePage(storageEngineWriter.getActualRevisionRootPage())
                         .removeName(getNameKey(), getKind(), storageEngineWriter);
    }
    return true;
  }

  private void replayNotifyIndex(final long key, final IndexController.ChangeType type) {
    if (!indexController.hasAnyPrimitiveIndex() || !moveTo(key)) {
      return;
    }
    final ImmutableNode node = storageEngineWriter.getRecord(key, IndexType.DOCUMENT, -1);
    long path = getPathNodeKey();
    if (path < 0 && node.getParentKey() >= 0) {
      moveTo(node.getParentKey());
      path = getPathNodeKey();
      moveTo(key);
    }
    notifyPrimitiveIndexChange(type, node, path);
  }

  @Override
  public JsonNodeTrx copyNodeWithKey(final JsonNodeReadOnlyTrx rtx, final InsertPosition position) {
    requireNonNull(rtx);
    requireNonNull(position);
    final long key = rtx.getNodeKey();
    if (key <= 0 || position == InsertPosition.AS_LAST_CHILD) {
      throw new IllegalArgumentException("Invalid node copy key or position: " + key + ", " + position);
    }
    if (lock != null) {
      lock.lock();
    }
    try {
      checkMutationAccess();
      final long anchor = getNodeKey();
      if (key <= getMaxNodeKey() && moveTo(key)) {
        moveTo(anchor);
        throw new IllegalStateException("JSON revision copy already allocated node " + key);
      }
      requireUnusedNodeKey(key);
      final NodeKind sourceKind = rtx.getKind();
      // processNode can copy a named container as an anonymous value when the destination
      // accepts only anonymous values. Preserve that existing identity-copy behavior.
      NodeKind copyKind = sourceKind;
      if (sourceKind == NodeKind.OBJECT_NAMED_OBJECT || sourceKind == NodeKind.OBJECT_NAMED_ARRAY) {
        final NodeKind parentKind = position == InsertPosition.AS_FIRST_CHILD
            ? getKind()
            : getParentKind();
        if (parentKind != NodeKind.OBJECT && parentKind != NodeKind.OBJECT_NAMED_OBJECT) {
          copyKind = sourceKind == NodeKind.OBJECT_NAMED_OBJECT
              ? NodeKind.OBJECT
              : NodeKind.ARRAY;
        }
      }
      validateCopyPosition(copyKind, position);
      accountMutation();
      final var revisionRoot = storageEngineWriter.getActualRevisionRootPage();
      final long maxNodeKey = revisionRoot.getMaxNodeKeyInDocumentIndex();
      beginCompoundOperation();
      try {
        revisionRoot.setMaxNodeKeyInDocumentIndex(key - 1);
        JsonResourceCopy.processNode(this, rtx, position);
        if (getNodeKey() != key) {
          throw new IllegalStateException("JSON revision copy allocated " + getNodeKey() + " instead of " + key);
        }
        return this;
      } finally {
        revisionRoot.setMaxNodeKeyInDocumentIndex(Math.max(maxNodeKey, revisionRoot.getMaxNodeKeyInDocumentIndex()));
        endCompoundOperation();
      }
    } finally {
      if (lock != null) {
        lock.unlock();
      }
    }
  }

  /**
   * Refuses a key that a committed revision has used: a key is made once (VER-104), and the history of
   * a node and the axes over its revisions rely on it. Only a revert brings such a node back. A commit
   * that is due and would run before the copy counts as done, because the refusal has to come before
   * it (TXN-921).
   */
  private void requireUnusedNodeKey(final long key) {
    final long used = isCommitDueBeforeMutation()
        ? getMaxNodeKey()
        : storageEngineWriter.getActualRevisionRootPage().getPredecessorMaxNodeKey();
    if (key <= used) {
      throw new IllegalStateException("Node key " + key + " cannot be used again: the committed revisions have used"
          + " every key up to " + used + ". Revert to a revision that holds the node, or insert its content as a new"
          + " node.");
    }
  }

  @Override
  public JsonNodeTrx copySubtreeAsFirstChild(final JsonNodeReadOnlyTrx rtx) {
    requireNonNull(rtx);
    if (lock != null) {
      lock.lock();
    }

    try {
      checkMutationAccess();
      final long nodeKey = getNodeKey();
      copy(rtx, InsertPosition.AS_FIRST_CHILD);
      moveTo(nodeKey);
      moveToFirstChild();
      return this;
    } finally {
      if (lock != null) {
        lock.unlock();
      }
    }
  }

  @Override
  public JsonNodeTrx copySubtreeAsLeftSibling(final JsonNodeReadOnlyTrx rtx) {
    requireNonNull(rtx);
    if (lock != null) {
      lock.lock();
    }

    try {
      checkMutationAccess();
      final long nodeKey = getNodeKey();
      copy(rtx, InsertPosition.AS_LEFT_SIBLING);
      // The copied subtree root is the anchor's LEFT SIBLING, not its first child — the old
      // moveToFirstChild() landed on an unrelated node (or stayed on the anchor when it had no
      // children), so callers chaining getNodeKey() operated on the wrong node.
      moveTo(nodeKey);
      moveToLeftSibling();
      return this;
    } finally {
      if (lock != null) {
        lock.unlock();
      }
    }
  }

  @Override
  public JsonNodeTrx copySubtreeAsRightSibling(final JsonNodeReadOnlyTrx rtx) {
    requireNonNull(rtx);
    if (lock != null) {
      lock.lock();
    }

    try {
      checkMutationAccess();
      final long nodeKey = getNodeKey();
      copy(rtx, InsertPosition.AS_RIGHT_SIBLING);
      moveTo(nodeKey);
      moveToRightSibling();
      return this;
    } finally {
      if (lock != null) {
        lock.unlock();
      }
    }
  }

  /**
   * Helper method for copy-operations.
   *
   * @param trx the source {@link JsonNodeReadOnlyTrx}
   * @param insert the insertion strategy
   * @throws SirixException if anything fails in sirix
   */
  private void copy(final JsonNodeReadOnlyTrx trx, final InsertPosition insert) {
    assert trx != null;
    assert insert != null;
    final JsonNodeReadOnlyTrx rtx = trx.getResourceSession().beginNodeReadOnlyTrx(trx.getRevisionNumber());
    try {
      assert rtx.getRevisionNumber() == trx.getRevisionNumber();
      if (!rtx.moveTo(trx.getNodeKey())) {
        throw new IllegalStateException("Copy source node does not exist in the source revision");
      }
      if (rtx.getKind() == NodeKind.JSON_DOCUMENT) {
        rtx.moveToFirstChild();
      }
      validateCopyPosition(rtx.getKind(), insert);
      accountMutation();
      final long mutationSequence = getMutationSequence();

      // One publication scope and one count bracket: the copy inserts its records one at a time,
      // so an automatic commit between them would publish half the copied subtree (TXN-902).
      beginAtomicOperation();
      try {
        beginCountedOperation();
        try {
          copyNode(rtx, insert);
        } finally {
          endCountedOperation();
        }
      } catch (final RuntimeException | Error failure) {
        FailedLoad.forbidCommit(this, mutationSequence, failure);
        throw failure;
      } finally {
        endAtomicOperation();
      }
    } finally {
      rtx.close();
    }
  }

  private void validateCopyPosition(final NodeKind sourceKind, final InsertPosition insert) {
    if (sourceKind == NodeKind.JSON_DOCUMENT || sourceKind == NodeKind.UNKNOWN) {
      throw new UnsupportedOperationException("Copying node kind " + sourceKind + " is not supported.");
    }
    if (insert != InsertPosition.AS_FIRST_CHILD && insert != InsertPosition.AS_LEFT_SIBLING
        && insert != InsertPosition.AS_RIGHT_SIBLING) {
      throw new IllegalArgumentException("Unsupported copy insertion position: " + insert);
    }
    final NodeKind anchorKind = getKind();
    final boolean named = sourceKind.playsObjectKeyRole();
    if (insert == InsertPosition.AS_FIRST_CHILD) {
      final boolean compatible = named
          ? anchorKind == NodeKind.OBJECT || anchorKind == NodeKind.OBJECT_NAMED_OBJECT
          : anchorKind == NodeKind.JSON_DOCUMENT || anchorKind == NodeKind.ARRAY
              || anchorKind == NodeKind.OBJECT_NAMED_ARRAY;
      if (!compatible) {
        throw new SirixUsageException("Copy source and child insertion position are incompatible.");
      }
    } else if (named) {
      if (!anchorKind.playsObjectKeyRole()) {
        throw new SirixUsageException("Copying a named record as sibling requires a named record anchor.");
      }
    } else {
      checkPrecondition();
    }
  }

  /**
   * Recursively copies a single node and its entire subtree at the given insertion position. After
   * this method returns, the write-transaction cursor is positioned on the newly inserted subtree
   * root.
   *
   * @param rtx source read-only transaction positioned at the node to copy
   * @param insert where to insert relative to the current write-transaction cursor
   */
  private void copyNode(final JsonNodeReadOnlyTrx rtx, final InsertPosition insert) {
    final NodeKind kind = rtx.getKind();
    switch (kind) {
      case NULL_VALUE -> {
        switch (insert) {
          case AS_FIRST_CHILD -> insertNullValueAsFirstChild();
          case AS_LEFT_SIBLING -> insertNullValueAsLeftSibling();
          case AS_RIGHT_SIBLING -> insertNullValueAsRightSibling();
          default -> throw new IllegalStateException();
        }
      }
      case STRING_VALUE -> {
        final String textValue = rtx.getValue();
        switch (insert) {
          case AS_FIRST_CHILD -> insertStringValueAsFirstChild(textValue);
          case AS_LEFT_SIBLING -> insertStringValueAsLeftSibling(textValue);
          case AS_RIGHT_SIBLING -> insertStringValueAsRightSibling(textValue);
          default -> throw new IllegalStateException();
        }
      }
      case BOOLEAN_VALUE -> {
        final boolean boolVal = rtx.getBooleanValue();
        switch (insert) {
          case AS_FIRST_CHILD -> insertBooleanValueAsFirstChild(boolVal);
          case AS_LEFT_SIBLING -> insertBooleanValueAsLeftSibling(boolVal);
          case AS_RIGHT_SIBLING -> insertBooleanValueAsRightSibling(boolVal);
          default -> throw new IllegalStateException();
        }
      }
      case NUMBER_VALUE -> {
        final Number numVal = rtx.getNumberValue();
        switch (insert) {
          case AS_FIRST_CHILD -> insertNumberValueAsFirstChild(numVal);
          case AS_LEFT_SIBLING -> insertNumberValueAsLeftSibling(numVal);
          case AS_RIGHT_SIBLING -> insertNumberValueAsRightSibling(numVal);
          default -> throw new IllegalStateException();
        }
      }
      case OBJECT -> {
        switch (insert) {
          case AS_FIRST_CHILD -> insertObjectAsFirstChild();
          case AS_LEFT_SIBLING -> insertObjectAsLeftSibling();
          case AS_RIGHT_SIBLING -> insertObjectAsRightSibling();
          default -> throw new IllegalStateException();
        }
        copyChildren(rtx);
      }
      case ARRAY -> {
        switch (insert) {
          case AS_FIRST_CHILD -> insertArrayAsFirstChild();
          case AS_LEFT_SIBLING -> insertArrayAsLeftSibling();
          case AS_RIGHT_SIBLING -> insertArrayAsRightSibling();
          default -> throw new IllegalStateException();
        }
        copyChildren(rtx);
      }
      case OBJECT_NAMED_BOOLEAN, OBJECT_NAMED_NUMBER, OBJECT_NAMED_STRING, OBJECT_NAMED_NULL ->
        copyFusedObjectRecord(rtx, insert, kind);
      case OBJECT_NAMED_OBJECT, OBJECT_NAMED_ARRAY -> copyFusedStructuralRecord(rtx, insert, kind);
      // $CASES-OMITTED$
      default -> throw new UnsupportedOperationException("Copying node kind " + kind + " is not supported.");
    }
  }

  /**
   * Copy a fused OBJECT_NAMED_OBJECT/OBJECT_NAMED_ARRAY record by emitting an equivalent fused
   * structural record at the destination, then recursively copying its children. The fused record IS
   * the OBJECT_KEY+OBJECT/ARRAY pair in legacy semantics, so a moveToFirstChild after creation puts
   * the cursor on the first inner field (or returns false if empty), but for copy-children purposes
   * the cursor must STAY on the structural record so that subsequent inner-field inserts land as its
   * children.
   */
  private void copyFusedStructuralRecord(final JsonNodeReadOnlyTrx rtx, final InsertPosition insert,
      final NodeKind kind) {
    final String keyName = rtx.getName().getLocalName();
    final long sourceKey = rtx.getNodeKey();
    final ObjectRecordValue<?> value = kind == NodeKind.OBJECT_NAMED_OBJECT
        ? ObjectValue.INSTANCE
        : ArrayValue.INSTANCE;

    // Emit the fused structural record. The cursor lands ON the fused record after each call.
    switch (insert) {
      case AS_FIRST_CHILD -> insertObjectRecordAsFirstChild(keyName, value);
      case AS_LEFT_SIBLING -> insertObjectRecordAsLeftSibling(keyName, value);
      case AS_RIGHT_SIBLING -> insertObjectRecordAsRightSibling(keyName, value);
      default -> throw new IllegalStateException("unsupported copy insert position: " + insert);
    }

    // Recursively copy children of the fused record into the newly inserted fused parent. The
    // wtx cursor is already on the fused record (which plays the OBJECT/ARRAY role under
    // fusion), so copyChildren will use it as the parent for subsequent first-child inserts.
    rtx.moveTo(sourceKey);
    copyChildren(rtx);
    rtx.moveTo(sourceKey);
  }

  /**
   * Copy a fused OBJECT_NAMED_* record by emitting an equivalent fused record in the destination
   * transaction. The destination's shredder default (fusion on) will re-fuse when the name +
   * primitive pair are inserted via
   * {@link #insertObjectRecordWithPrimitiveAsFirstChild(String, ObjectRecordValue)} /
   * {@link #insertObjectRecordWithPrimitiveAsRightSibling(String, ObjectRecordValue)}.
   */
  private void copyFusedObjectRecord(final JsonNodeReadOnlyTrx rtx, final InsertPosition insert, final NodeKind kind) {
    final String keyName = rtx.getName().getLocalName();
    final ObjectRecordValue<?> value = switch (kind) {
      case OBJECT_NAMED_BOOLEAN -> BooleanValue.of(rtx.getBooleanValue());
      case OBJECT_NAMED_NUMBER -> new NumberValue(rtx.getNumberValue());
      case OBJECT_NAMED_STRING -> new StringValue(rtx.getValue());
      case OBJECT_NAMED_NULL -> NullValue.INSTANCE;
      default -> throw new IllegalStateException("unexpected fused kind: " + kind);
    };
    switch (insert) {
      case AS_FIRST_CHILD -> insertObjectRecordWithPrimitiveAsFirstChild(keyName, value);
      case AS_LEFT_SIBLING -> insertObjectRecordWithPrimitiveAsLeftSibling(keyName, value);
      case AS_RIGHT_SIBLING -> insertObjectRecordWithPrimitiveAsRightSibling(keyName, value);
      default -> throw new IllegalStateException("unsupported copy insert position: " + insert);
    }
  }

  /**
   * Copies all children of the source node (at rtx's current position) as children of the
   * write-transaction's current node. After this method, both cursors are restored to their original
   * positions.
   *
   * @param rtx source read-only transaction positioned at the parent whose children are to be copied
   */
  private void copyChildren(final JsonNodeReadOnlyTrx rtx) {
    if (!rtx.hasFirstChild()) {
      return;
    }

    final long wtxParentKey = getNodeKey();
    final long rtxParentKey = rtx.getNodeKey();

    rtx.moveToFirstChild();
    copyNode(rtx, InsertPosition.AS_FIRST_CHILD);

    while (rtx.hasRightSibling()) {
      rtx.moveToRightSibling();
      copyNode(rtx, InsertPosition.AS_RIGHT_SIBLING);
    }

    // Restore both cursors to the parent nodes.
    rtx.moveTo(rtxParentKey);
    moveTo(wtxParentKey);
  }

  private static final class JsonNodeTrxThreadFactory implements ThreadFactory {
    @Override
    public Thread newThread(final Runnable runnable) {
      final var thread = new Thread(runnable, "JsonNodeTrxCommitThread");

      thread.setPriority(Thread.NORM_PRIORITY);
      thread.setDaemon(false);

      return thread;
    }
  }
}
