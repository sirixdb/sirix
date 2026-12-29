package io.sirix.access.trx.node.json;

import io.sirix.utils.ToStringHelper;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.AbstractNodeReadOnlyTrx;
import io.sirix.access.trx.node.InternalResourceSession;
import io.sirix.access.trx.node.json.objectvalue.PrimitiveNumberValue;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.StorageEngineWriter;
import io.sirix.api.ResourceSession;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.api.visitor.JsonNodeVisitor;
import io.sirix.api.visitor.VisitResult;
import io.sirix.diff.JsonDiffSerializer;
import io.sirix.diff.JsonDiffSidecar;
import io.sirix.node.NodeKind;
import io.sirix.node.SirixDeweyID;
import io.sirix.node.immutable.json.ImmutableArrayNode;
import io.sirix.node.immutable.json.ImmutableBooleanNode;
import io.sirix.node.immutable.json.ImmutableJsonDocumentRootNode;
import io.sirix.node.immutable.json.ImmutableNullNode;
import io.sirix.node.immutable.json.ImmutableNumberNode;
import io.sirix.node.immutable.json.ImmutableObjectNode;
import io.sirix.node.immutable.json.ImmutableStringNode;
import io.sirix.node.interfaces.StructNode;
import io.sirix.node.interfaces.ValueNode;
import io.sirix.node.interfaces.immutable.ImmutableJsonNode;
import io.sirix.node.interfaces.immutable.ImmutableNode;
import io.sirix.node.json.ArrayNode;
import io.sirix.node.json.BooleanNode;
import io.sirix.node.json.JsonDocumentRootNode;
import io.sirix.node.json.NullNode;
import io.sirix.node.json.NumberNode;
import io.sirix.node.json.ObjectNamedArrayNode;
import io.sirix.node.json.ObjectNamedBooleanNode;
import io.sirix.node.json.ObjectNamedNullNode;
import io.sirix.node.json.ObjectNamedNumberNode;
import io.sirix.node.json.ObjectNamedObjectNode;
import io.sirix.node.json.ObjectNamedStringNode;
import io.sirix.node.json.ObjectNode;
import io.sirix.node.json.StringNode;
import io.sirix.page.row.RowRecord;
import io.sirix.service.json.BasicJsonDiff;
import io.sirix.service.xml.xpath.ItemListImpl;
import io.sirix.settings.Constants;
import io.sirix.settings.Fixed;
import io.brackit.query.atomic.QNm;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import java.util.Objects;
import java.util.function.Consumer;
import java.util.function.Predicate;
import java.util.stream.Collectors;

import static java.util.Objects.requireNonNull;

public final class JsonNodeReadOnlyTrxImpl extends
    AbstractNodeReadOnlyTrx<JsonNodeReadOnlyTrx, JsonNodeTrx, ImmutableNode> implements InternalJsonNodeReadOnlyTrx {

  /**
   * Constructor.
   *
   * @param resourceSession the current {@link ResourceSession} the reader is bound to
   * @param trxId ID of the reader
   * @param pageReadTransaction {@link StorageEngineReader} to interact with the page layer
   * @param documentNode the document node
   */
  JsonNodeReadOnlyTrxImpl(final InternalResourceSession<JsonNodeReadOnlyTrx, JsonNodeTrx> resourceSession,
      final int trxId, final StorageEngineReader pageReadTransaction, final ImmutableJsonNode documentNode) {
    super(trxId, pageReadTransaction, documentNode, resourceSession, new ItemListImpl());
  }

  private static final String INSERT = InsertOperations.INSERT.getName();
  private static final String UPDATE = InsertOperations.UPDATE.getName();
  private static final String DELETE = InsertOperations.DELETE.getName();
  private static final String REPLACE = InsertOperations.REPLACE.getName();

  @Override
  public boolean hasLastChild() {
    assertNotClosed();
    if (viewUnlessOnRow() instanceof StructNode view) {
      return view.hasLastChild();
    }
    final RowRecord row = rowWithoutView();
    return row != null
        ? row.lastChildKey() != Fixed.NULL_NODE_KEY.getStandardProperty()
        : getStructuralNodeView().hasLastChild();
  }

  @Override
  public boolean moveToLastChild() {
    assertNotClosed();
    if (viewUnlessOnRow() instanceof StructNode view) {
      if (view.hasLastChild()) {
        moveTo(view.getLastChildKey());
        return true;
      }
      return false;
    }
    final RowRecord row = rowWithoutView();
    if (row != null) {
      final long lastChildKey = row.lastChildKey();
      return lastChildKey != Fixed.NULL_NODE_KEY.getStandardProperty() && moveTo(lastChildKey);
    }
    if (getStructuralNodeView().hasLastChild()) {
      moveTo(getStructuralNodeView().getLastChildKey());
      return true;
    }
    return false;
  }

  @Override
  public List<JsonObject> getUpdateOperations() {
    final var revisionNumber = storageEngineReader instanceof StorageEngineWriter
        ? getRevisionNumber() - 1
        : getRevisionNumber();
    final var resourceConfig = resourceSession.getResourceConfig();
    final var updateOperationsFile =
        resourceConfig.getResource()
                      .resolve(ResourceConfiguration.ResourcePaths.UPDATE_OPERATIONS.getPath())
                      .resolve("diffFromRev" + (revisionNumber - 1) + "toRev" + revisionNumber + ".json");

    final var diffTuples = new ArrayList<JsonObject>();

    JsonObject jsonObject;
    try {
      jsonObject = JsonDiffSidecar.read(updateOperationsFile, resourceConfig.getName(),
          resourceConfig.getIncarnationId(), revisionNumber - 1, revisionNumber, resourceConfig.areDeweyIDsStored);
    } catch (final IOException | RuntimeException e) {
      // Sidecars are durable per-resource state; one written before the integrity envelope (or
      // damaged since) must not brick this API. The sidecar is only a CACHE of the diff, so
      // recompute identity-preserving update operations from the two committed revisions. A sidecar
      // of another incarnation of this resource (FMT-218) lands here too: after a truncate the
      // reissued revision numbers name different content, and only the computed diff describes it.
      jsonObject = recomputeUpdateOperations(revisionNumber);
    }
    jsonObject.getAsJsonArray("diffs").forEach(serializeJsonFragmentIfNeeded(diffTuples));

    return diffTuples;
  }

  private JsonObject recomputeUpdateOperations(final int revisionNumber) {
    final Path resourcePath = resourceSession.getResourceConfig().getResource();
    final String databaseName = resourcePath.getParent().getParent().getFileName().toString();
    final String diff = new BasicJsonDiff(databaseName).generateDiffForReplay((JsonResourceSession) resourceSession,
        revisionNumber - 1, revisionNumber);
    return JsonParser.parseString(diff).getAsJsonObject();
  }

  private Consumer<JsonElement> serializeJsonFragmentIfNeeded(final List<JsonObject> diffTuples) {
    return diff -> {
      final var diffObject = diff.getAsJsonObject();

      final JsonObject diffTupleObject;
      if (diffObject.has(INSERT)) {
        diffTupleObject = diffObject.getAsJsonObject(INSERT);
      } else if (diffObject.has(REPLACE)) {
        diffTupleObject = diffObject.getAsJsonObject(REPLACE);
      } else {
        diffTupleObject = null;
      }

      if (diffTupleObject != null && "jsonFragment".equals(diffTupleObject.getAsJsonPrimitive("type").getAsString())) {
        final JsonObject replace = diffObject.has(REPLACE)
            ? diffObject.getAsJsonObject(REPLACE)
            : null;
        final long nodeKey = replace == null
            ? diffTupleObject.get("nodeKey").getAsLong()
            : replace.get("newNodeKey").getAsLong();
        final var currentNodeKey = getNodeKey();
        if (!moveTo(nodeKey)) {
          throw new IllegalStateException("Cached JSON diff references missing node " + nodeKey);
        }

        try {
          final int revisionNumber;

          if (storageEngineReader instanceof StorageEngineWriter) {
            revisionNumber = getRevisionNumber() - 1;
          } else {
            revisionNumber = getRevisionNumber();
          }

          JsonDiffSerializer.serialize(revisionNumber, this.getResourceSession(), this, diffTupleObject);
        } finally {
          if (!moveTo(currentNodeKey)) {
            throw new IllegalStateException("Could not restore JSON diff cursor to node " + currentNodeKey);
          }
        }
      }

      diffTuples.add(diff.getAsJsonObject());
    };
  }

  @Override
  public List<JsonObject> getUpdateOperationsInSubtreeOfNode(final SirixDeweyID rootDeweyId, final long maxDepth) {
    requireNonNull(rootDeweyId);

    final var updateOperations = getUpdateOperations();

    return updateOperations.stream()
                           .filter(filterAncestorOperations(rootDeweyId, maxDepth))
                           .sorted(sortByDeweyID())
                           .collect(Collectors.toList());
  }

  private Comparator<JsonObject> sortByDeweyID() {
    return Comparator.comparing(updateOperation -> {
      if (updateOperation.has(INSERT)) {
        return getDeweyID(updateOperation, INSERT);
      } else if (updateOperation.has(DELETE)) {
        return getDeweyID(updateOperation, DELETE);
      } else if (updateOperation.has(UPDATE)) {
        return getDeweyID(updateOperation, UPDATE);
      } else if (updateOperation.has(REPLACE)) {
        return getDeweyID(updateOperation, REPLACE);
      }
      throw new IllegalStateException(updateOperation + " not known.");
    });
  }

  private Predicate<JsonObject> filterAncestorOperations(SirixDeweyID rootDeweyId, long maxDepth) {
    return updateOperation -> {
      if (updateOperation.has(INSERT)) {
        return isDescendatOrSelfOf(rootDeweyId, updateOperation, INSERT, maxDepth);
      } else if (updateOperation.has(DELETE)) {
        return isDescendatOrSelfOf(rootDeweyId, updateOperation, DELETE, maxDepth);
      } else if (updateOperation.has(UPDATE)) {
        return isDescendatOrSelfOf(rootDeweyId, updateOperation, UPDATE, maxDepth);
      } else if (updateOperation.has(REPLACE)) {
        return isDescendatOrSelfOf(rootDeweyId, updateOperation, REPLACE, maxDepth);
      } else {
        throw new IllegalStateException(updateOperation + " not known.");
      }
    };
  }

  private SirixDeweyID getDeweyID(final JsonObject updateOperation, final String operation) {
    final var opAsJsonObject = updateOperation.getAsJsonObject(operation);
    return new SirixDeweyID(opAsJsonObject.getAsJsonPrimitive("deweyID").getAsString());
  }

  private boolean isDescendatOrSelfOf(final SirixDeweyID rootDeweyId, final JsonObject updateOperation,
      final String operation, final long maxDepth) {
    final var opAsJsonObject = updateOperation.getAsJsonObject(operation);

    final var deweyId = new SirixDeweyID(opAsJsonObject.getAsJsonPrimitive("deweyID").getAsString());

    return deweyId.isDescendantOrSelfOf(rootDeweyId) && deweyId.getLevel() - rootDeweyId.getLevel() <= maxDepth;
  }

  @Override
  public String getValue() {
    assertNotClosed();
    ImmutableNode view = viewUnlessOnRow();
    if (view == null) {
      final RowRecord row = rowForValue();
      if (row != null) {
        return valueOf(row);
      }
      view = getCurrentNodeView();
    }
    // iter#31 Option B: fused OBJECT_NAMED_* carries the inline primitive value. Read
    // directly off the structural node — no synthetic-child indirection.
    return switch (getKind()) {
      case STRING_VALUE -> new String(((ValueNode) view).getRawValue(), Constants.DEFAULT_ENCODING);
      case OBJECT_NAMED_STRING ->
        new String(((ObjectNamedStringNode) view).getRawValue(), Constants.DEFAULT_ENCODING);
      case BOOLEAN_VALUE -> String.valueOf(((BooleanNode) view).getValue());
      case OBJECT_NAMED_BOOLEAN -> String.valueOf(((ObjectNamedBooleanNode) view).getValue());
      case NULL_VALUE, OBJECT_NAMED_NULL -> "null";
      case NUMBER_VALUE -> String.valueOf(((NumberNode) view).getValue());
      case OBJECT_NAMED_NUMBER -> String.valueOf(((ObjectNamedNumberNode) view).getValue());
      default -> "";
    };
  }

  private String valueOf(final RowRecord row) {
    return switch (getKind()) {
      case STRING_VALUE, OBJECT_NAMED_STRING -> textOf(row);
      case BOOLEAN_VALUE, OBJECT_NAMED_BOOLEAN -> String.valueOf(row.booleanValue());
      case NULL_VALUE, OBJECT_NAMED_NULL -> "null";
      case NUMBER_VALUE, OBJECT_NAMED_NUMBER -> String.valueOf(row.numberValue());
      default -> "";
    };
  }

  /** The bytes of a text on their way into a string, so that no other array is made for them. */
  private byte[] textBytes = new byte[64];

  private String textOf(final RowRecord row) {
    int length = row.copyText(textBytes);
    if (length < 0) {
      textBytes = new byte[Math.max(-1 - length, 2 * textBytes.length)];
      length = row.copyText(textBytes);
    }
    return row.isTimeText()
        ? new String(textBytes, 0, length, StandardCharsets.ISO_8859_1) // which has nothing to check
        : new String(textBytes, 0, length, StandardCharsets.UTF_8);
  }

  @Override
  public boolean valueEquals(final byte[] expected) {
    assertNotClosed();
    final NodeKind kind = getKind();
    // Only the standalone string node has an in-place comparison today; everything else of a slot takes
    // the interface default, which materializes exactly as before.
    if (kind == NodeKind.STRING_VALUE && viewUnlessOnRow() instanceof StringNode view) {
      return view.rawValueEquals(expected);
    }
    if (expected != null && (kind == NodeKind.STRING_VALUE || kind == NodeKind.OBJECT_NAMED_STRING)) {
      final RowRecord row = rowWithoutView();
      if (row != null) {
        return row.page().isText(row.valueReference(), expected);
      }
    }
    return Arrays.equals(getValueBytes(), expected);
  }

  @Override
  public byte[] getValueBytes() {
    assertNotClosed();
    final NodeKind kind = getKind();
    if (kind != NodeKind.STRING_VALUE && kind != NodeKind.OBJECT_NAMED_STRING) {
      final String v = getValue();
      return v != null
          ? v.getBytes(StandardCharsets.UTF_8)
          : null;
    }
    ImmutableNode view = viewUnlessOnRow();
    if (view == null) {
      final RowRecord row = rowForValue();
      if (row != null) {
        return row.text();
      }
      view = getCurrentNodeView();
    }
    return kind == NodeKind.STRING_VALUE
        ? ((ValueNode) view).getRawValue()
        : ((ObjectNamedStringNode) view).getRawValue();
  }

  @Override
  public boolean getBooleanValue() {
    assertNotClosed();
    final NodeKind kind = getKind();
    if (kind != NodeKind.BOOLEAN_VALUE && kind != NodeKind.OBJECT_NAMED_BOOLEAN) {
      throw new IllegalStateException("Current node is no boolean node.");
    }
    ImmutableNode view = viewUnlessOnRow();
    if (view == null) {
      final RowRecord row = rowWithoutView();
      if (row != null) {
        return row.booleanValue();
      }
      view = getCurrentNodeView();
    }
    return kind == NodeKind.BOOLEAN_VALUE
        ? ((BooleanNode) view).getValue()
        : ((ObjectNamedBooleanNode) view).getValue();
  }

  @Override
  public Number getNumberValue() {
    assertNotClosed();
    final NodeKind kind = getKind();
    if (kind != NodeKind.NUMBER_VALUE && kind != NodeKind.OBJECT_NAMED_NUMBER) {
      throw new IllegalStateException("Current node is no number node.");
    }
    ImmutableNode view = viewUnlessOnRow();
    if (view == null) {
      final RowRecord row = rowForValue();
      if (row != null) {
        return row.numberValue();
      }
      view = getCurrentNodeView();
    }
    return kind == NodeKind.NUMBER_VALUE
        ? ((NumberNode) view).getValue()
        : ((ObjectNamedNumberNode) view).getValue();
  }

  @Override
  public byte readFusedPrimitiveNumber(final long[] valueOut, final int index) {
    if (viewUnlessOnRow() instanceof ObjectNamedNumberNode view) {
      return view.readPrimitiveNumber(valueOut, index);
    }
    final RowRecord row = rowWithoutView();
    if (row == null) {
      return InternalJsonNodeReadOnlyTrx.super.readFusedPrimitiveNumber(valueOut, index);
    }
    if (getKind() != NodeKind.OBJECT_NAMED_NUMBER) {
      return PrimitiveNumberValue.NONE;
    }
    Objects.checkIndex(index, valueOut.length);
    return row.page().readPrimitive(row.valueReference(), valueOut, index);
  }

  @Override
  public int readFusedStringUtf8(final byte[] valueOut) {
    if (viewUnlessOnRow() instanceof ObjectNamedStringNode view) {
      return view.readFusedStringUtf8(valueOut);
    }
    final RowRecord row = rowWithoutView();
    if (row == null) {
      return InternalJsonNodeReadOnlyTrx.super.readFusedStringUtf8(valueOut);
    }
    if (getKind() != NodeKind.OBJECT_NAMED_STRING) {
      return FusedStringCursor.UNAVAILABLE;
    }
    Objects.requireNonNull(valueOut, "valueOut must not be null");
    final int length = row.copyText(valueOut);
    return length < 0
        ? FusedStringCursor.insufficientCapacity(-1 - length)
        : length;
  }

  @Override
  public JsonResourceSession getResourceSession() {
    assertNotClosed();
    return (JsonResourceSession) resourceSession;
  }

  @Override
  public ImmutableNode getNode() {
    assertNotClosed();

    final var currentNode = getCurrentNode();
    // $CASES-OMITTED$
    return switch (currentNode.getKind()) {
      case OBJECT -> ImmutableObjectNode.of((ObjectNode) currentNode);
      case ARRAY -> ImmutableArrayNode.of((ArrayNode) currentNode);
      case BOOLEAN_VALUE -> ImmutableBooleanNode.of((BooleanNode) currentNode);
      case NUMBER_VALUE -> ImmutableNumberNode.of((NumberNode) currentNode);
      case STRING_VALUE -> ImmutableStringNode.of((StringNode) currentNode);
      case NULL_VALUE -> ImmutableNullNode.of((NullNode) currentNode);
      // Fused OBJECT_NAMED_* kinds are treated as themselves — no legacy immutable wrapper exists
      // yet. Callers that pattern-match on ImmutableNode will need to handle the concrete class.
      case OBJECT_NAMED_BOOLEAN, OBJECT_NAMED_NUMBER, OBJECT_NAMED_STRING, OBJECT_NAMED_NULL, OBJECT_NAMED_OBJECT,
          OBJECT_NAMED_ARRAY ->
        (ImmutableNode) currentNode;
      case JSON_DOCUMENT -> ImmutableJsonDocumentRootNode.of((JsonDocumentRootNode) currentNode);
      default -> throw new IllegalStateException("Node kind not known!");
    };
  }

  @Override
  public boolean isArray() {
    assertNotClosed();
    // iter#32 P2: OBJECT_NAMED_ARRAY plays the ARRAY role (fused). Cursor identity check.
    final var kind = getKind();
    return kind == NodeKind.ARRAY || kind == NodeKind.OBJECT_NAMED_ARRAY;
  }

  @Override
  public boolean isObject() {
    assertNotClosed();
    // iter#32 P2: OBJECT_NAMED_OBJECT plays the OBJECT role (fused). Cursor identity check.
    final var kind = getKind();
    return kind == NodeKind.OBJECT || kind == NodeKind.OBJECT_NAMED_OBJECT;
  }

  @Override
  public boolean isObjectKey() {
    assertNotClosed();
    // Use getKind() for zero-allocation check. Phase 4 — only fused OBJECT_NAMED_* records
    // carry the field-name role; the legacy OBJECT_KEY kind has been deleted.
    final var kind = getKind();
    return kind == NodeKind.OBJECT_NAMED_BOOLEAN || kind == NodeKind.OBJECT_NAMED_NUMBER
        || kind == NodeKind.OBJECT_NAMED_STRING || kind == NodeKind.OBJECT_NAMED_NULL
        || kind == NodeKind.OBJECT_NAMED_OBJECT || kind == NodeKind.OBJECT_NAMED_ARRAY;
  }

  @Override
  public boolean isNumberValue() {
    assertNotClosed();
    // Use getKind() for zero-allocation check
    final var kind = getKind();
    return kind == NodeKind.NUMBER_VALUE || kind == NodeKind.OBJECT_NAMED_NUMBER;
  }

  @Override
  public boolean isNullValue() {
    assertNotClosed();
    // Use getKind() for zero-allocation check
    final var kind = getKind();
    return kind == NodeKind.NULL_VALUE || kind == NodeKind.OBJECT_NAMED_NULL;
  }

  @Override
  public boolean isStringValue() {
    assertNotClosed();
    // Use getKind() for zero-allocation check
    final var kind = getKind();
    return kind == NodeKind.STRING_VALUE || kind == NodeKind.OBJECT_NAMED_STRING;
  }

  @Override
  public boolean isBooleanValue() {
    assertNotClosed();
    // Use getKind() for zero-allocation check
    final var kind = getKind();
    return kind == NodeKind.BOOLEAN_VALUE || kind == NodeKind.OBJECT_NAMED_BOOLEAN;
  }

  @Override
  public boolean isDocumentRoot() {
    assertNotClosed();
    // Use getKind() for zero-allocation check
    return getKind() == NodeKind.JSON_DOCUMENT;
  }

  @Override
  public QNm getName() {
    assertNotClosed();

    final NodeKind kind = getKind();
    if (kind == NodeKind.OBJECT_NAMED_BOOLEAN || kind == NodeKind.OBJECT_NAMED_NUMBER
        || kind == NodeKind.OBJECT_NAMED_STRING || kind == NodeKind.OBJECT_NAMED_NULL
        || kind == NodeKind.OBJECT_NAMED_OBJECT || kind == NodeKind.OBJECT_NAMED_ARRAY) {
      final int nameKey = getFusedNamedNodeKey(kind);
      if (nameKey == -1) {
        return NodeKind.EMPTY_QNM;
      }
      final String localName = storageEngineReader.getName(nameKey, NodeKind.OBJECT_NAMED_OBJECT);
      return new QNm(localName);
    }

    return null;
  }

  @Override
  public byte[] getNameBytes() {
    assertNotClosed();

    // getFusedNamedNodeKey's switch already answers -1 for every non-named kind, so no separate
    // kind pre-test: this runs once per named node on the serializer's hot path, and the old
    // six-compare chain in front of the six-case switch classified the same kind twice.
    final int nameKey = getFusedNamedNodeKey(getKind());
    if (nameKey == -1) {
      return null;
    }
    // The dictionary's own array — Names.getName would decode a fresh String from exactly these
    // bytes, and getName() would then wrap it in a QNm. Serializers that write UTF-8 (or widen
    // ASCII) want neither.
    return storageEngineReader.getRawName(nameKey, NodeKind.OBJECT_NAMED_OBJECT);
  }

  private int getFusedNamedNodeKey(final NodeKind kind) {
    ImmutableNode view = viewUnlessOnRow();
    if (view == null) {
      final RowRecord row = rowWithoutView();
      if (row != null) {
        return kind.playsObjectKeyRole()
            ? row.nameKey()
            : -1;
      }
      view = getCurrentNodeView();
    }
    // Transient int read — the VIEW avoids materializing a snapshot per object-key emit.
    return switch (kind) {
      case OBJECT_NAMED_BOOLEAN -> ((ObjectNamedBooleanNode) view).getNameKey();
      case OBJECT_NAMED_NUMBER -> ((ObjectNamedNumberNode) view).getNameKey();
      case OBJECT_NAMED_STRING -> ((ObjectNamedStringNode) view).getNameKey();
      case OBJECT_NAMED_NULL -> ((ObjectNamedNullNode) view).getNameKey();
      case OBJECT_NAMED_OBJECT -> ((ObjectNamedObjectNode) view).getNameKey();
      case OBJECT_NAMED_ARRAY -> ((ObjectNamedArrayNode) view).getNameKey();
      default -> -1;
    };
  }

  @Override
  public VisitResult acceptVisitor(final JsonNodeVisitor visitor) {
    assertNotClosed();
    return ((ImmutableJsonNode) getStructuralNodeView()).acceptVisitor(visitor);
  }

  @Override
  public int getNameKey() {
    assertNotClosed();
    final NodeKind kind = getKind();
    if (kind == NodeKind.OBJECT_NAMED_BOOLEAN || kind == NodeKind.OBJECT_NAMED_NUMBER
        || kind == NodeKind.OBJECT_NAMED_STRING || kind == NodeKind.OBJECT_NAMED_NULL
        || kind == NodeKind.OBJECT_NAMED_OBJECT || kind == NodeKind.OBJECT_NAMED_ARRAY) {
      return getFusedNamedNodeKey(kind);
    }
    return -1;
  }

  @Override
  public String toString() {
    final ToStringHelper helper = ToStringHelper.of(this);
    helper.add("Revision number", getRevisionNumber());
    final var currentNode = getStructuralNodeView();
    final var name = getName();
    if (currentNode.getKind().playsObjectKeyRole() && name != null) {
      helper.add("Name of Node", name.toString());
    }

    if (currentNode.getKind() == NodeKind.BOOLEAN_VALUE || currentNode.getKind() == NodeKind.STRING_VALUE
        || currentNode.getKind() == NodeKind.NUMBER_VALUE) {
      helper.add("Value of Node", getValue());
    }

    if (currentNode.getKind() == NodeKind.JSON_DOCUMENT) {
      helper.addValue("Node is DocumentRoot");
    }

    helper.add("node", currentNode.toString());

    return helper.toString();
  }
}
