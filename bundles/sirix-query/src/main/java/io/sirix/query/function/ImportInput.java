package io.sirix.query.function;

import com.google.gson.JsonPrimitive;
import io.brackit.query.ErrorCode;
import io.brackit.query.QueryException;
import io.brackit.query.jdm.Sequence;
import io.brackit.query.jdm.Item;
import io.brackit.query.jdm.Iter;
import io.brackit.query.sequence.ItemSequence;
import io.brackit.query.atomic.Str;
import io.brackit.query.util.serialize.StringSerializer;
import io.sirix.diff.service.JsonFMSEImport;
import io.sirix.query.json.JsonDBItem;
import io.sirix.service.xml.shredder.XmlShredder;
import java.util.ArrayList;
import java.util.List;
import java.io.PrintWriter;
import java.io.StringWriter;
import javax.xml.stream.XMLEventReader;

/** Content validation before a load can create or write its target. */
public final class ImportInput {
  private ImportInput() {}

  public static QueryException invalidContent(final String format) {
    return new QueryException(ErrorCode.ERR_TYPE_INAPPROPRIATE_TYPE,
        "Expected inline %s content; server file paths and URLs are not accepted", format);
  }

  /** Snapshot once: a lazy sequence must not supply different content after validation. */
  public static Sequence strings(final Sequence resources, final boolean xml) {
    final List<Str> contents = new ArrayList<>();
    try (final Iter inputs = resources.iterate()) {
      for (Item item; (item = inputs.next()) != null;) {
        final String content = ((Str) item).stringValue();
        if (xml) {
          validateXml(content);
        } else {
          validateJson(content);
        }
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
      final StringWriter output = new StringWriter();
      try (final StringSerializer serializer = new StringSerializer(new PrintWriter(output))) {
        serializer.serialize(input);
      }
      content = output.toString();
    }
    validateJson(content);
    return content;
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

  public static void validateXml(final String content) {
    // The load reads the content by the same rules: nothing the content names is opened (JAPI-320).
    final XMLEventReader reader;
    try {
      reader = XmlShredder.createStringReader(content);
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
