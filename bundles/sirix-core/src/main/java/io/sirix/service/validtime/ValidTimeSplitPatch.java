package io.sirix.service.validtime;

import com.fasterxml.jackson.core.JacksonException;
import com.fasterxml.jackson.core.JsonFactory;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.JsonToken;
import com.fasterxml.jackson.core.StreamReadFeature;
import io.sirix.api.json.JsonNodeTrx;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/**
 * The change that an update makes to the changed piece of every affected record (VTP-203). It is
 * compiled once and can be used for any number of calls and by any number of threads.
 */
public final class ValidTimeSplitPatch {
  private static final JsonFactory STRICT_JSON =
      JsonFactory.builder().enable(StreamReadFeature.STRICT_DUPLICATE_DETECTION).build();

  private final List<JsonPatchOperation> operations;

  private ValidTimeSplitPatch(final List<JsonPatchOperation> operations) {
    this.operations = operations;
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
    try (JsonParser parser = STRICT_JSON.createParser(Objects.requireNonNull(patch, "patch"))) {
      if (parser.nextToken() != JsonToken.START_ARRAY) {
        throw malformed("the patch is not an array");
      }
      final List<JsonPatchOperation> operations = new ArrayList<>();
      while (parser.nextToken() != JsonToken.END_ARRAY) {
        operations.add(parseOperation(parser, operations.size() + 1));
      }
      if (operations.isEmpty()) {
        throw malformed("the patch has no operation");
      }
      if (parser.nextToken() != null) {
        throw malformed("the patch goes on after the array");
      }
      return new ValidTimeSplitPatch(List.copyOf(operations));
    } catch (final JacksonException e) {
      throw malformed("the patch is not JSON: " + e.getOriginalMessage());
    } catch (final NumberFormatException e) {
      // Jackson lets this through for an exponent that no BigDecimal can hold.
      throw malformed("the patch has a number that cannot be stored: " + e.getMessage());
    } catch (final IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  private static JsonPatchOperation parseOperation(final JsonParser parser, final int number) throws IOException {
    if (parser.currentToken() != JsonToken.START_OBJECT) {
      throw malformed(number, "is not an object");
    }
    JsonPatchOperation.Kind kind = null;
    String path = null;
    JsonPatchValue value = null;
    while (parser.nextToken() != JsonToken.END_OBJECT) {
      final String member = parser.currentName();
      parser.nextToken();
      switch (member) {
        case "op" -> kind = parseKind(parser, number);
        case "path" -> path = parseText(parser, number, member);
        case "value" -> value = JsonPatchValue.parse(parser);
        default -> throw malformed(number, "has the unknown member \"" + member + "\"");
      }
    }
    if (kind == null) {
      throw malformed(number, "has no \"op\"");
    }
    if (path == null) {
      throw malformed(number, "has no \"path\"");
    }
    if ((value == null) != (kind == JsonPatchOperation.Kind.REMOVE)) {
      throw malformed(number, value == null
          ? "has no \"value\""
          : "removes a member and takes no \"value\"");
    }
    return new JsonPatchOperation(number, kind, path, parseSteps(path, number), value);
  }

  private static JsonPatchOperation.Kind parseKind(final JsonParser parser, final int number) throws IOException {
    final String name = parseText(parser, number, "op");
    final JsonPatchOperation.Kind kind = JsonPatchOperation.Kind.named(name);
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

  /**
   * Refuses a patch that names one of the two bounds, whether or not a record is affected.
   *
   * @throws ValidTimeSplitException with {@code VTP0006}
   */
  void refuseBounds(final String validFrom, final String validTo) {
    for (final JsonPatchOperation operation : operations) {
      if (operation.names(validFrom) || operation.names(validTo)) {
        throw malformed(operation.number(), "names a bound: " + operation.path());
      }
    }
  }

  /**
   * Applies all operations in order to the record {@code recordKey} and moves the cursor.
   *
   * @throws ValidTimeSplitException with {@code VTP0007} at the first operation that does not apply;
   *         the ones before it stay applied, so the caller must give the transaction up
   */
  void applyTo(final JsonNodeTrx wtx, final long recordKey) {
    for (final JsonPatchOperation operation : operations) {
      operation.applyTo(wtx, recordKey);
    }
  }

  private static ValidTimeSplitException malformed(final int number, final String reason) {
    return malformed("operation " + number + " of the patch " + reason);
  }

  private static ValidTimeSplitException malformed(final String reason) {
    return new ValidTimeSplitException(ValidTimeSplitError.VTP0006, reason);
  }
}
