package io.sirix.query.function;

import com.google.gson.JsonPrimitive;
import com.google.gson.stream.JsonWriter;
import io.brackit.query.ErrorCode;
import io.brackit.query.QueryException;
import io.brackit.query.jdm.Sequence;
import io.brackit.query.jdm.Item;
import io.brackit.query.jdm.Iter;
import io.brackit.query.sequence.ItemSequence;
import io.brackit.query.atomic.Atomic;
import io.brackit.query.atomic.Numeric;
import io.brackit.query.atomic.Str;
import io.brackit.query.jdm.Type;
import io.brackit.query.jdm.json.Array;
import io.brackit.query.jdm.json.Object;
import io.sirix.diff.service.JsonFMSEImport;
import io.sirix.query.json.JsonDBItem;
import io.sirix.service.json.JsonNumber;
import io.sirix.service.xml.shredder.XmlLoadOptions;
import io.sirix.service.xml.shredder.XmlShredder;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Consumer;
import java.io.IOException;
import java.io.StringWriter;
import java.io.UncheckedIOException;
import javax.xml.stream.XMLEventReader;

/** Content validation before a load can create or write its target. */
public final class ImportInput {
  private ImportInput() {}

  public static QueryException invalidContent(final String format) {
    return new QueryException(ErrorCode.ERR_TYPE_INAPPROPRIATE_TYPE,
        "Expected inline %s content; server file paths and URLs are not accepted", format);
  }

  /** The JSON texts of a call, each of them validated. */
  public static Sequence jsonStrings(final Sequence resources) {
    return strings(resources, ImportInput::validateJson);
  }

  /** The XML documents of a call, each of them validated as the load will read it. */
  public static Sequence xmlStrings(final Sequence resources, final XmlLoadOptions options) {
    return strings(resources, content -> validateXml(content, options));
  }

  /** Snapshot once: a lazy sequence must not supply different content after validation. */
  private static Sequence strings(final Sequence resources, final Consumer<String> validation) {
    final List<Str> contents = new ArrayList<>();
    try (final Iter inputs = resources.iterate()) {
      for (Item item; (item = inputs.next()) != null;) {
        final String content = ((Str) item).stringValue();
        validation.accept(content);
        contents.add(new Str(content));
      }
    }
    return contents.size() == 1
        ? contents.getFirst()
        : new ItemSequence(contents.toArray(new Str[0]));
  }

  public static Sequence snapshotStrings(final Sequence resources) {
    final List<Str> values = new ArrayList<>();
    try (final Iter inputs = resources.iterate()) {
      for (Item item; (item = inputs.next()) != null;) {
        values.add(new Str(((Str) item).stringValue()));
      }
    }
    return values.size() == 1
        ? values.getFirst()
        : new ItemSequence(values.toArray(new Str[0]));
  }

  public static String json(final Sequence input) {
    final String content;
    if (input instanceof Str string) {
      content = input instanceof JsonDBItem
          ? new JsonPrimitive(string.stringValue()).toString()
          : string.stringValue();
    } else {
      content = text(input);
    }
    validateJson(content);
    return content;
  }

  /**
   * The JSON text of a value of a query. Brackit's serializer prints another number for many doubles
   * (TXN-921).
   */
  private static String text(final Sequence input) {
    if (!(input instanceof Item)) {
      throw invalidContent("JSON");
    }
    final StringWriter output = new StringWriter();
    try (final JsonWriter writer = new JsonWriter(output)) {
      write(writer, input);
    } catch (final IOException failure) {
      throw new UncheckedIOException(failure);
    }
    return output.toString();
  }

  private static void write(final JsonWriter writer, final Sequence value) throws IOException {
    switch (value) {
      case null -> writer.nullValue();
      case Object object -> {
        writer.beginObject();
        for (int i = 0; i < object.len(); i++) {
          writer.name(object.name(i).stringValue());
          write(writer, object.value(i));
        }
        writer.endObject();
      }
      case Array array -> {
        writer.beginArray();
        for (int i = 0; i < array.len(); i++) {
          write(writer, array.at(i));
        }
        writer.endArray();
      }
      case Numeric number -> writer.value(JsonNumber.requireStorable(JsonNumber.of(number)));
      case Atomic atomic when atomic.type() == Type.BOOL -> writer.value(atomic.booleanValue());
      case Atomic atomic when atomic.type() == Type.NULL -> writer.nullValue();
      case Atomic atomic -> writer.value(atomic.stringValue());
      // A member of an object and an element of an array is an item or nothing, never a sequence.
      default -> throw invalidContent("JSON");
    }
  }

  public static void validateJson(final String content) {
    if (!JsonFMSEImport.isOneJsonValue(content)) {
      throw invalidContent("JSON");
    }
  }

  /** A text that starts like a document was meant as one, and what is wrong with it helps. */
  private static QueryException invalidXml(final String content, final Exception failure) {
    if (!content.stripLeading().startsWith("<")) {
      return invalidContent("XML");
    }
    return new QueryException(failure, ErrorCode.ERR_TYPE_INAPPROPRIATE_TYPE, "The inline XML content is refused: %s",
        failure.getMessage());
  }

  public static void validateXml(final String content, final XmlLoadOptions options) {
    // The load reads the content by the same rules: nothing the content names is opened (JAPI-320).
    final XMLEventReader reader;
    try {
      reader = XmlShredder.createStringReader(content, options);
    } catch (final RuntimeException failure) {
      throw invalidXml(content, failure);
    }
    try (final AutoCloseable _ = reader::close) {
      while (reader.hasNext()) {
        reader.nextEvent();
      }
    } catch (final Exception failure) {
      throw invalidXml(content, failure);
    }
  }
}
