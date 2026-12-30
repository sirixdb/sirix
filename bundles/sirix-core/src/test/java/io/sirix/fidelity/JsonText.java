package io.sirix.fidelity;

import com.google.gson.stream.JsonReader;
import com.google.gson.stream.JsonToken;
import io.sirix.fidelity.JsonHistory.Kind;
import io.sirix.fidelity.JsonHistory.Node;
import java.io.IOException;
import java.io.Reader;
import java.io.UncheckedIOException;
import java.math.BigDecimal;
import org.jspecify.annotations.Nullable;

/** The model as JSON text and back, with a parser the store does not use for its own output. */
final class JsonText {

  private JsonText() {}

  static Node parse(final Reader text) {
    try (JsonReader reader = new JsonReader(text)) {
      final Node node = read(reader, null);
      if (reader.peek() != JsonToken.END_DOCUMENT) {
        throw new AssertionError("Text after the document");
      }
      return node;
    } catch (final IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  private static Node read(final JsonReader reader, final @Nullable String name) throws IOException {
    switch (reader.peek()) {
      case BEGIN_OBJECT -> {
        final Node object = new Node(name, Kind.OBJECT, null);
        reader.beginObject();
        while (reader.hasNext()) {
          final String member = reader.nextName();
          object.add(object.children.size(), read(reader, member));
        }
        reader.endObject();
        return object;
      }
      case BEGIN_ARRAY -> {
        final Node array = new Node(name, Kind.ARRAY, null);
        reader.beginArray();
        while (reader.hasNext()) {
          array.add(array.children.size(), read(reader, null));
        }
        reader.endArray();
        return array;
      }
      case STRING -> {
        return new Node(name, Kind.STRING, reader.nextString());
      }
      case NUMBER -> {
        return new Node(name, Kind.NUMBER, new BigDecimal(reader.nextString()));
      }
      case BOOLEAN -> {
        return new Node(name, Kind.BOOLEAN, reader.nextBoolean());
      }
      case NULL -> {
        reader.nextNull();
        return new Node(name, Kind.NULL, null);
      }
      default -> throw new AssertionError(reader.peek());
    }
  }

  static void write(final Node node, final boolean escapes, final StringBuilder json) {
    if (node.name != null) {
      quote(node.name, escapes, json);
      json.append(':');
    }
    switch (node.kind) {
      case STRING -> quote(String.valueOf(node.value), escapes, json);
      case NUMBER, BOOLEAN, NULL -> json.append(node.value);
      default -> {
        json.append(node.kind == Kind.OBJECT
            ? '{'
            : '[');
        for (int i = 0; i < node.children.size(); i++) {
          if (i > 0) {
            json.append(',');
          }
          write(node.children.get(i), escapes, json);
        }
        json.append(node.kind == Kind.OBJECT
            ? '}'
            : ']');
      }
    }
  }

  private static void quote(final String text, final boolean escapes, final StringBuilder json) {
    json.append('"');
    for (int i = 0; i < text.length(); i++) {
      final char c = text.charAt(i);
      if (c == '"' || c == '\\') {
        json.append('\\').append(c);
      } else if (c < ' ' || escapes && c > '~') {
        json.append(String.format("\\u%04x", (int) c));
      } else {
        json.append(c);
      }
    }
    json.append('"');
  }
}
