package io.sirix.query.function.sdb.trx;

import io.brackit.query.QueryException;
import io.brackit.query.atomic.DateTime;
import io.brackit.query.atomic.QNm;
import io.brackit.query.atomic.Str;
import io.brackit.query.jdm.Sequence;
import io.brackit.query.jdm.json.Object;
import io.sirix.access.ValidTimeConfig;
import io.sirix.access.XmlValidTimePaths;
import io.sirix.query.StructuredDBItem;
import io.sirix.query.function.ValidTimeSupport;
import io.sirix.query.function.xml.temporal.XmlValidTimeBounds;
import io.sirix.query.json.JsonDBItem;
import io.sirix.query.node.XmlDBNode;
import org.jspecify.annotations.Nullable;

/**
 * Reads one valid-time bound of a stored item for {@code sdb:valid-from} and {@code sdb:valid-to}.
 */
final class ValidTimeBoundReader {
  private ValidTimeBoundReader() {
    throw new AssertionError("No instances");
  }

  /**
   * The parsed bound of the item, or {@code null} if the resource has no usable valid-time paths, the
   * item is neither a JSON object nor an XML element, or the bound is missing or no
   * {@code xs:dateTime}.
   *
   * @param args the call's arguments
   * @param start {@code true} for the start, {@code false} for the end
   */
  static @Nullable DateTime read(final Sequence[] args, final boolean start) {
    if (args.length != 1) {
      throw new QueryException(new QNm("Expected 1 argument: node"));
    }
    if (!(args[0] instanceof StructuredDBItem<?> item)) {
      throw new QueryException(new QNm("Argument must be a structured database item"));
    }
    final ValidTimeConfig config = item.getTrx().getResourceSession().getResourceConfig().getValidTimeConfig();
    if (config == null) {
      return null;
    }
    if (item instanceof XmlDBNode node) {
      final XmlValidTimePaths paths = pathsOrNull(config);
      return paths == null
          ? null
          : ofElement(node, paths, start);
    }
    return item instanceof JsonDBItem && item instanceof Object object
        ? ofObject(object, start
            ? config.getNormalizedValidFromPath()
            : config.getNormalizedValidToPath())
        : null;
  }

  /** Nothing for a path of a resource created before CONF-112: it names no bound of an element. */
  private static @Nullable XmlValidTimePaths pathsOrNull(final ValidTimeConfig config) {
    try {
      return XmlValidTimePaths.of(config);
    } catch (final IllegalArgumentException unsupported) {
      return null;
    }
  }

  private static @Nullable DateTime ofElement(final XmlDBNode node, final XmlValidTimePaths paths,
      final boolean start) {
    return ValidTimeSupport.toDateTime(XmlValidTimeBounds.text(node.getRtx(), start
        ? paths.from()
        : paths.to()));
  }

  private static @Nullable DateTime ofObject(final Object object, final String field) {
    try {
      // JSON stores no xs:dateTime, so a bound is a string or it is none.
      return object.get(new QNm(field)) instanceof Str text
          ? ValidTimeSupport.toDateTime(text.stringValue())
          : null;
    } catch (final Exception e) {
      return null;
    }
  }
}
