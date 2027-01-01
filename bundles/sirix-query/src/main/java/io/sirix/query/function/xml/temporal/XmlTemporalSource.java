package io.sirix.query.function.xml.temporal;

import io.brackit.query.QueryContext;
import io.brackit.query.QueryException;
import io.brackit.query.atomic.QNm;
import io.brackit.query.atomic.Str;
import io.brackit.query.jdm.Sequence;
import io.sirix.access.ValidTimeConfig;
import io.sirix.access.XmlValidTimePaths;
import io.sirix.query.RevisionOrigin;
import io.sirix.query.function.ValidTimeSupport;
import io.sirix.query.node.XmlDBCollection;
import io.sirix.query.node.XmlDBNode;
import java.time.Instant;
import org.jspecify.annotations.Nullable;

/** Opens the revision a temporal function reads and selects its records. */
final class XmlTemporalSource {
  private XmlTemporalSource() {
    throw new AssertionError("No instances");
  }

  /**
   * The records of one resource that contain a point.
   *
   * @param ctx the query context
   * @param args the call's arguments; the first two name the collection and the resource
   * @param transactionTime the time whose revision is read, or {@code null} for the latest one
   * @param validTime the point
   * @param strictEnd whether the end itself is outside
   */
  static Sequence records(final QueryContext ctx, final Sequence[] args, final @Nullable Instant transactionTime,
      final Instant validTime, final boolean strictEnd) {
    final String collectionName = ((Str) args[0]).stringValue();
    final XmlDBCollection collection = (XmlDBCollection) ctx.getNodeStore().lookup(collectionName);
    if (collection == null) {
      throw new QueryException(new QNm("Collection not found: " + collectionName));
    }
    final String resourceName = ((Str) args[1]).stringValue();
    // Read before the document is opened, so a refusal has no reader to close (QRY-804). The session is
    // the database's, borrowed.
    final XmlValidTimePaths paths = paths(ValidTimeSupport.requireConfig(
        collection.getDatabase().beginResourceSession(resourceName).getResourceConfig()));
    final XmlDBNode document = transactionTime == null
        ? RevisionOrigin.read(ctx, collection.getDocument(resourceName))
        : collection.getDocument(resourceName, transactionTime);
    if (document == null) {
      throw new QueryException(new QNm("Resource not found: " + resourceName));
    }
    return XmlValidTimeScan.sequence(document, validTime, paths, strictEnd);
  }

  /** A resource created before CONF-112 can hold a path that names no bound of an XML record. */
  private static XmlValidTimePaths paths(final ValidTimeConfig config) {
    try {
      return XmlValidTimePaths.of(config);
    } catch (final IllegalArgumentException unsupported) {
      throw new QueryException(unsupported, new QNm(unsupported.getMessage()));
    }
  }
}
