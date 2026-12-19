package io.sirix.page.pax;

import io.sirix.access.trx.node.InternalResourceSession;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.StorageEngineWriter;
import io.sirix.index.IndexType;
import io.sirix.node.interfaces.BooleanValueNode;
import io.sirix.node.json.ObjectNamedBooleanNode;
import io.sirix.node.interfaces.DataRecord;
import io.sirix.node.interfaces.Node;
import io.sirix.node.interfaces.NumericValueNode;
import io.sirix.node.interfaces.ValueNode;
import org.jspecify.annotations.Nullable;

/**
 * Thread-confined exact JSON scalar reads. Reuse one historical snapshot for adjacent reads at the
 * same revision, independently of node history or schema stability. The caller owns the read-only
 * pin and must keep it open until this reader is closed.
 */
public final class PreparedScalarReader implements AutoCloseable {
  private final StorageEngineReader pin;
  private final InternalResourceSession<?, ?> session;
  private @Nullable StorageEngineReader snapshot;
  private boolean closed;
  private boolean available;
  private @Nullable Object value;

  public PreparedScalarReader(final StorageEngineReader pin) {
    if (pin instanceof StorageEngineWriter || pin.hasTrxIntentLog()) {
      throw new IllegalArgumentException("Expected a read-only pin");
    }
    this.pin = pin;
    session = (InternalResourceSession<?, ?>) pin.getResourceSession();
  }

  /** Return false for a missing node or container. JSON null is a successful read. */
  public boolean tryRead(final long nodeKey, final int revision) {
    available = false;
    value = null;
    if (closed || pin.isClosed()) {
      throw new IllegalStateException("Closed scalar reader or pin");
    }
    if (nodeKey < 0 || revision > pin.getRevisionNumber()) {
      throw new IllegalArgumentException("Invalid document key or revision beyond the pin");
    }
    session.assertAccess(revision);
    final StorageEngineReader reader = revision == pin.getRevisionNumber()
        ? pin
        : historical(revision);
    final DataRecord data = reader.getRecord(nodeKey, IndexType.DOCUMENT, -1);
    if (!(data instanceof Node node)) {
      return false;
    }
    switch (node.getKind()) {
      case STRING_VALUE, OBJECT_NAMED_STRING -> value = ((ValueNode) node).getValue();
      case NUMBER_VALUE, OBJECT_NAMED_NUMBER -> value = ((NumericValueNode) node).getValue();
      case OBJECT_NAMED_BOOLEAN -> value = ((ObjectNamedBooleanNode) node).getValue();
      case BOOLEAN_VALUE -> value = ((BooleanValueNode) node).getValue();
      case NULL_VALUE, OBJECT_NAMED_NULL -> {
        // JSON null is present. Keep the cleared value and report a successful read.
      }
      default -> {
        return false;
      }
    }
    available = true;
    return true;
  }

  private StorageEngineReader historical(final int revision) {
    if (snapshot != null && snapshot.getRevisionNumber() == revision) {
      return snapshot;
    }
    release();
    snapshot = session.beginStorageEngineReader(revision);
    return snapshot;
  }

  /** Detached String, Number, Boolean or Java null for a JSON null. */
  public @Nullable Object value() {
    if (!available) {
      throw new IllegalStateException("No successful scalar read");
    }
    return value;
  }

  private void release() {
    if (snapshot != null) {
      final var previous = snapshot;
      snapshot = null;
      previous.close();
    }
  }

  @Override
  public void close() {
    closed = true;
    available = false;
    value = null;
    release();
  }
}
