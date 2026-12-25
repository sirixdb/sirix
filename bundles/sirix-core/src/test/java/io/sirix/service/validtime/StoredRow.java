package io.sirix.service.validtime;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import org.jspecify.annotations.Nullable;

import java.time.Instant;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * A record of a stored array or element as a plain value, for a model that knows no product code.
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

  /**
   * The children of the document element, in order. A bound is an attribute or a child element of the
   * name {@code validFrom} or {@code validTo}; the content starts with the {@code id}.
   */
  static List<StoredRow> readAll(final XmlNodeReadOnlyTrx rtx) {
    final List<StoredRow> rows = new ArrayList<>();
    for (final long nodeKey : StoredXml.childKeys(rtx, 1)) {
      final Instant[] bounds = new Instant[2];
      final String[] names = {"validFrom", "validTo"};
      String content = StoredXml.read(rtx, nodeKey);
      for (int i = 0; i < 2; i++) {
        final Matcher bound =
            Pattern.compile(" " + names[i] + "='([^']*)'|<" + names[i] + ">([^<]*)</" + names[i] + ">")
                   .matcher(content);
        if (bound.find()) {
          final String text = bound.group(1) == null
              ? bound.group(2)
              : bound.group(1);
          bounds[i] = OffsetDateTime.parse(text).toInstant();
          content = content.substring(0, bound.start()) + content.substring(bound.end());
        }
      }
      // The parser decides the order of the attributes.
      rows.add(new StoredRow(nodeKey, bounds[0], bounds[1],
          content.replaceFirst("(?s).*?( id='[^']*').*", "$1") + "," + content));
    }
    return rows;
  }

  /** The content with another city in the member or element of the record itself. */
  String withCity(final String city) {
    return content.replaceFirst("(\"city\":\"|<city>)[^\"<]*", "$1" + city);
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
