package io.sirix.query.function.xml.temporal;

import static io.sirix.settings.Fixed.NULL_NODE_KEY;

import io.brackit.query.jdm.Item;
import io.brackit.query.jdm.Iter;
import io.brackit.query.jdm.Sequence;
import io.brackit.query.sequence.BaseIter;
import io.brackit.query.sequence.LazySequence;
import io.sirix.access.XmlValidTimePaths;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.query.node.XmlDBNode;
import java.time.Instant;
import org.jspecify.annotations.Nullable;

/** The exact scan over the valid-time records of one XML revision, in document order (VER-402). */
final class XmlValidTimeScan {
  private XmlValidTimeScan() {
    throw new AssertionError("No instances");
  }

  /**
   * The records that contain a point: element children of the document element.
   *
   * @param document the document node of the revision
   * @param point the point
   * @param paths the configured paths of the resource
   * @param strictEnd {@code true} for start &lt;= point &lt; end, {@code false} to include the end
   * @return a lazy sequence; each iteration reads the revision, or the writer's current state, anew
   */
  static Sequence sequence(final XmlDBNode document, final Instant point, final XmlValidTimePaths paths,
      final boolean strictEnd) {
    return new LazySequence() {
      @Override
      public Iter iterate() {
        return new RecordIter(document, point, paths, strictEnd);
      }
    };
  }

  private static final class RecordIter extends BaseIter {
    private final XmlDBNode document;
    private final Instant point;
    private final XmlValidTimeBounds bounds;
    private final boolean strictEnd;

    private boolean started;

    /**
     * The node after the last one examined. A key, because the results share this cursor and move it.
     */
    private long nextKey;

    private RecordIter(final XmlDBNode document, final Instant point, final XmlValidTimePaths paths,
        final boolean strictEnd) {
      this.document = document;
      this.point = point;
      this.bounds = new XmlValidTimeBounds(paths);
      this.strictEnd = strictEnd;
    }

    @Override
    public @Nullable Item next() {
      final XmlNodeReadOnlyTrx rtx = document.getTrx();
      if (!started) {
        started = true;
        nextKey = firstChildOfDocumentElement(rtx);
      }
      while (nextKey != NULL_NODE_KEY.getStandardProperty()) {
        final long nodeKey = nextKey;
        XmlValidTimeBounds.moveTo(rtx, nodeKey);
        nextKey = rtx.getRightSiblingKey();
        if (rtx.isElement() && bounds.contains(rtx, point, strictEnd)) {
          XmlValidTimeBounds.moveTo(rtx, nodeKey);
          return new XmlDBNode(rtx, document.getCollection());
        }
      }
      return null;
    }

    private static long firstChildOfDocumentElement(final XmlNodeReadOnlyTrx rtx) {
      rtx.moveToDocumentRoot();
      boolean child = rtx.moveToFirstChild();
      while (child && !rtx.isElement()) {
        child = rtx.moveToRightSibling();
      }
      // Without a document element the cursor is on a node that has no children.
      return rtx.getFirstChildKey();
    }

    @Override
    public void close() {
      // The cursor belongs to the document.
    }
  }
}
