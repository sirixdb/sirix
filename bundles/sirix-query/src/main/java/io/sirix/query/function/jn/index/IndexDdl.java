package io.sirix.query.function.jn.index;

import io.sirix.api.NodeReadOnlyTrx;
import io.sirix.api.NodeTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.query.json.JsonDBItem;
import org.jspecify.annotations.Nullable;

import java.util.Objects;

public final class IndexDdl {
  private IndexDdl() {}

  public static boolean usesWriter(final JsonDBItem document, final @Nullable JsonNodeTrx writer) {
    return usesWriter(Objects.requireNonNull(document).getTrx(), writer);
  }

  /** Whether a change of the index catalogue goes into the writer as it stands, without a revert. */
  public static boolean usesWriter(final NodeReadOnlyTrx document, final @Nullable NodeTrx writer) {
    final int revision = document.getRevisionNumber();
    return writer != null && (revision >= document.getResourceSession().getMostRecentRevisionNumber()
        || writer.getStorageEngineWriter().getRevisionToRepresent() == revision);
  }
}
