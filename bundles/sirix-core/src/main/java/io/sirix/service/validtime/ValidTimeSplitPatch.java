package io.sirix.service.validtime;

import com.fasterxml.jackson.core.JacksonException;
import com.fasterxml.jackson.core.JsonFactory;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.JsonToken;
import com.fasterxml.jackson.core.StreamReadFeature;
import io.sirix.access.XmlValidTimePath;
import io.sirix.access.XmlValidTimePaths;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.utils.XMLToken;
import org.jspecify.annotations.Nullable;

import javax.xml.XMLConstants;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Objects;

/**
 * The change that an update makes to the changed piece of every affected record (VTP-203). It is
 * compiled once and can be used for any number of calls and by any number of threads.
 */
public final class ValidTimeSplitPatch {
  private static final JsonFactory STRICT_JSON =
      JsonFactory.builder().enable(StreamReadFeature.STRICT_DUPLICATE_DETECTION).build();

  private static final String XMLNS_URI = XMLConstants.XMLNS_ATTRIBUTE_NS_URI;

  /** One of the two is empty: a patch has at least one operation and fits one data model. */
  private final List<JsonPatchOperation> forJson;
  private final List<XmlPatchOperation> forXml;

  private ValidTimeSplitPatch(final List<JsonPatchOperation> forJson, final List<XmlPatchOperation> forXml) {
    this.forJson = forJson;
    this.forXml = forXml;
  }

  /** Reads the operand of an operation at the current token. */
  private interface ValueParser<V> {
    V parse(JsonParser parser, int number) throws IOException;
  }

  /** Makes an operation whose members are complete. */
  private interface Compiler<V, O> {
    O compile(int number, PatchKind kind, String path, @Nullable V value);
  }

  /**
   * Compiles a patch for JSON records, for example
   * {@code [{"op": "replace", "path": "/city", "value": "Munich"}]}.
   *
   * @param patch a non-empty JSON array of the operations {@code test}, {@code replace}, {@code add}
   *        and {@code remove}, whose {@code path} is a JSON Pointer (RFC 6901) through members of
   *        objects
   * @throws ValidTimeSplitException with {@code VTP0006} if the patch is malformed
   */
  public static ValidTimeSplitPatch forJson(final String patch) {
    return new ValidTimeSplitPatch(
        parse(patch, (parser, number) -> JsonPatchValue.parse(parser),
            (number, kind, path, value) -> new JsonPatchOperation(number, kind, path, parseSteps(path, number), value)),
        List.of());
  }

  /**
   * Compiles a patch for XML records, for example
   * {@code [{"op": "replace", "path": "city", "value": "Munich"}]}.
   *
   * @param patch a non-empty JSON array of the operations {@code test}, {@code replace}, {@code add}
   *        and {@code remove}, whose {@code path} is a list of steps separated by {@code /} from the
   *        record: {@code name} or <code>Q{uri}name</code> for a child element, {@code @name} or
   *        <code>@Q{uri}name</code> for an attribute as the last step; a {@code value} is a string
   * @throws ValidTimeSplitException with {@code VTP0006} if the patch is malformed
   */
  public static ValidTimeSplitPatch forXml(final String patch) {
    return new ValidTimeSplitPatch(List.of(), parse(patch, ValidTimeSplitPatch::parseXmlValue,
        (number, kind, path, value) -> new XmlPatchOperation(number, kind, path, parseXmlSteps(path, number), value)));
  }

  private static <V, O> List<O> parse(final String patch, final ValueParser<V> values, final Compiler<V, O> compiler) {
    try (JsonParser parser = STRICT_JSON.createParser(Objects.requireNonNull(patch, "patch"))) {
      if (parser.nextToken() != JsonToken.START_ARRAY) {
        throw malformed("the patch is not an array");
      }
      final List<O> operations = new ArrayList<>();
      while (parser.nextToken() != JsonToken.END_ARRAY) {
        operations.add(parseOperation(parser, operations.size() + 1, values, compiler));
      }
      if (operations.isEmpty()) {
        throw malformed("the patch has no operation");
      }
      if (parser.nextToken() != null) {
        throw malformed("the patch goes on after the array");
      }
      return List.copyOf(operations);
    } catch (final JacksonException e) {
      throw malformed("the patch is not JSON: " + e.getOriginalMessage());
    } catch (final NumberFormatException e) {
      // Jackson lets this through for an exponent that no BigDecimal can hold.
      throw malformed("the patch has a number that cannot be stored: " + e.getMessage());
    } catch (final IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  private static <V, O> O parseOperation(final JsonParser parser, final int number, final ValueParser<V> values,
      final Compiler<V, O> compiler) throws IOException {
    if (parser.currentToken() != JsonToken.START_OBJECT) {
      throw malformed(number, "is not an object");
    }
    PatchKind kind = null;
    String path = null;
    V value = null;
    while (parser.nextToken() != JsonToken.END_OBJECT) {
      final String member = parser.currentName();
      parser.nextToken();
      switch (member) {
        case "op" -> kind = parseKind(parser, number);
        case "path" -> path = parseText(parser, number, member);
        case "value" -> value = values.parse(parser, number);
        default -> throw malformed(number, "has the unknown member \"" + member + "\"");
      }
    }
    if (kind == null) {
      throw malformed(number, "has no \"op\"");
    }
    if (path == null) {
      throw malformed(number, "has no \"path\"");
    }
    if ((value == null) != (kind == PatchKind.REMOVE)) {
      throw malformed(number, value == null
          ? "has no \"value\""
          : "removes a member and takes no \"value\"");
    }
    return compiler.compile(number, kind, path, value);
  }

  private static PatchKind parseKind(final JsonParser parser, final int number) throws IOException {
    final String name = parseText(parser, number, "op");
    final PatchKind kind = PatchKind.named(name);
    if (kind == null) {
      throw malformed(number, "has the unknown \"op\" \"" + name + "\"");
    }
    return kind;
  }

  private static String parseText(final JsonParser parser, final int number, final String member) throws IOException {
    if (parser.currentToken() != JsonToken.VALUE_STRING) {
      throw malformed(number, "has a \"" + member + "\" that is not a string");
    }
    return parser.getText();
  }

  private static List<MemberName> parseSteps(final String path, final int number) {
    if (path.isEmpty()) {
      throw malformed(number, "has an empty path, which is the record itself");
    }
    if (path.charAt(0) != '/') {
      throw malformed(number, "has a path that does not start with \"/\"");
    }
    final List<MemberName> steps = new ArrayList<>();
    for (final String step : path.substring(1).split("/", -1)) {
      steps.add(new MemberName(unescape(step, number)));
    }
    return List.copyOf(steps);
  }

  private static String unescape(final String step, final int number) {
    for (int tilde = step.indexOf('~'); tilde >= 0; tilde = step.indexOf('~', tilde + 1)) {
      if (!step.startsWith("0", tilde + 1) && !step.startsWith("1", tilde + 1)) {
        throw malformed(number, "has a path with \"~\" before something other than 0 or 1");
      }
    }
    // In this order, so that "~01" stays "~1".
    return step.replace("~1", "/").replace("~0", "~");
  }

  private static String parseXmlValue(final JsonParser parser, final int number) throws IOException {
    final String value = parseText(parser, number, "value");
    if (XMLToken.firstInvalidXmlChar(value) != -1) {
      throw malformed(number, "has a \"value\" with a character that XML cannot hold");
    }
    return value;
  }

  private static List<XmlValidTimePath> parseXmlSteps(final String path, final int number) {
    if (path.isEmpty()) {
      throw malformed(number, "has an empty path, which is the record itself");
    }
    final List<XmlValidTimePath> steps = new ArrayList<>();
    for (int start = 0; start <= path.length();) {
      // The URI of a step can hold a slash.
      final int uriEnd = path.startsWith("Q{", start) || path.startsWith("@Q{", start)
          ? path.indexOf('}', start)
          : start;
      final int slash = uriEnd == -1
          ? -1
          : path.indexOf('/', uriEnd);
      final int end = slash == -1
          ? path.length()
          : slash;
      steps.add(parseXmlStep(path.substring(start, end), number, slash != -1));
      start = end + 1;
    }
    return List.copyOf(steps);
  }

  private static XmlValidTimePath parseXmlStep(final String text, final int number, final boolean goesOn) {
    final XmlValidTimePath step = XmlValidTimePath.parseOrNull(text);
    if (step == null) {
      throw malformed(number, "has a path with the step \"" + text + "\", which is no name");
    }
    if (step.attribute() && goesOn) {
      throw malformed(number, "has a path that goes on after an attribute");
    }
    if (step.namespaceUri().equals(XMLNS_URI)
        || step.attribute() && step.namespaceUri().isEmpty() && step.localName().equals(XMLConstants.XMLNS_ATTRIBUTE)) {
      throw malformed(number, "has a path that names a namespace declaration");
    }
    return step;
  }

  /**
   * Refuses a patch that names one of the two bounds, whether or not a record is affected.
   *
   * @throws ValidTimeSplitException with {@code VTP0006}
   */
  void refuseBounds(final String validFrom, final String validTo) {
    for (final JsonPatchOperation operation : forJson) {
      if (operation.names(validFrom) || operation.names(validTo)) {
        throw malformed(operation.number(), "names a bound: " + operation.path());
      }
    }
  }

  /** As {@link #refuseBounds(String, String)} for XML records. */
  void refuseBounds(final XmlValidTimePaths bounds) {
    for (final XmlPatchOperation operation : forXml) {
      if (operation.names(bounds.from()) || operation.names(bounds.to())) {
        throw malformed(operation.number(), "names a bound: " + operation.path());
      }
    }
  }

  boolean isForJson() {
    return !forJson.isEmpty();
  }

  /**
   * Applies all operations in order to the record {@code recordKey} and moves the cursor.
   *
   * @throws ValidTimeSplitException with {@code VTP0007} at the first operation that does not apply;
   *         the ones before it stay applied, so the caller must give the transaction up
   */
  void applyTo(final JsonNodeTrx wtx, final long recordKey) {
    for (final JsonPatchOperation operation : forJson) {
      operation.applyTo(wtx, recordKey);
    }
  }

  /** As {@link #applyTo(JsonNodeTrx, long)} for an XML record. */
  void applyTo(final XmlNodeTrx wtx, final long recordKey) {
    for (final XmlPatchOperation operation : forXml) {
      operation.applyTo(wtx, recordKey);
    }
  }

  /** The refusal of an operation that does not apply to a record. */
  static ValidTimeSplitException refused(final int number, final PatchKind kind, final String path,
      final long recordKey, final String reason) {
    return new ValidTimeSplitException(ValidTimeSplitError.VTP0007,
        "operation " + number + " of the patch (" + kind.name().toLowerCase(Locale.ROOT) + " " + path
            + ") does not apply to the record with node key " + recordKey + ": " + reason);
  }

  private static ValidTimeSplitException malformed(final int number, final String reason) {
    return malformed("operation " + number + " of the patch " + reason);
  }

  private static ValidTimeSplitException malformed(final String reason) {
    return new ValidTimeSplitException(ValidTimeSplitError.VTP0006, reason);
  }
}
