package io.sirix.service.validtime;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import org.jspecify.annotations.Nullable;

import java.time.Instant;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.List;

/**
 * A record of a stored array as a plain value, for a model that knows no product code.
 *
 * @param content everything the record says besides its validity, members in order
 */
record StoredRow(long nodeKey, @Nullable Instant from, @Nullable Instant to, String content) {

  /** The objects among the children of {@code array}, in order. */
  static List<StoredRow> readAll(final JsonNodeReadOnlyTrx rtx, final long array) {
    final List<StoredRow> rows = new ArrayList<>();
    for (final long nodeKey : StoredJson.childKeys(rtx, array)) {
      if (StoredJson.read(rtx, nodeKey) instanceof final ObjectNode record) {
        rows.add(new StoredRow(nodeKey, instant(record.remove("validFrom")), instant(record.remove("validTo")),
            record.toString()));
      }
    }
    return rows;
  }

  private static @Nullable Instant instant(final @Nullable JsonNode bound) {
    return bound == null || bound.isNull()
        ? null
        : OffsetDateTime.parse(bound.textValue()).toInstant();
  }

  boolean covers(final Instant instant) {
    return IntervalOracle.covers(from, to, instant);
  }
}
