/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.counts;

import com.google.gson.JsonElement;
import com.google.gson.JsonParser;
import io.brackit.query.atomic.Bool;
import io.brackit.query.atomic.Dec;
import io.brackit.query.atomic.Int64;
import io.brackit.query.atomic.Null;
import io.brackit.query.atomic.QNm;
import io.brackit.query.atomic.Str;
import io.brackit.query.jdm.Item;
import io.brackit.query.jdm.Sequence;
import io.brackit.query.jsonitem.array.DArray;
import io.brackit.query.jsonitem.object.ArrayObject;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * Generated import corpora of the TXN-903 to TXN-907 tests. Sizes are chosen against the small
 * storage-epoch bound of {@code StorageEpochTestSupport.IMPORT_BOUND}, so the imports write many
 * times that bound and spill.
 */
public final class CountCorpora {
  public static final String ENTRY_POINT_JSON = "[1,{\"a\":[2,3],\"s\":\"x\",\"b\":true,\"z\":null},[],{}]";
  public static final String LDJSON = "{\"a\":[1]}\n[2,{}]\n{}\n";
  public static final String LDJSON_WRAPPED = "[{\"a\":[1]},[2,{}],{}]";


  public enum Streaming {
    FLAT_SCALARS(CountModel.JSON), DEEP_OBJECTS(CountModel.JSON), MIXED_JSON(CountModel.JSON), MIXED_XML(
        CountModel.XML);

    public final CountModel model;

    Streaming(final CountModel model) {
      this.model = model;
    }

    public String text() {
      return switch (this) {
        case FLAT_SCALARS -> {
          final StringBuilder json = new StringBuilder(700_000).append('[');
          for (int i = 0; i < 100_000; i++) {
            json.append(i == 0
                ? ""
                : ",")
                .append(i % 3 == 0
                    ? "\"s" + i + "\""
                    : Integer.toString(i));
          }
          yield json.append(']').toString();
        }
        case DEEP_OBJECTS -> {
          // 10,000 objects nested to depth 64: 157 chains of 64 nested objects (10,048 objects).
          final StringBuilder json = new StringBuilder(400_000).append('[');
          for (int chain = 0; chain < 157; chain++) {
            json.append(chain == 0
                ? ""
                : ",");
            for (int depth = 0; depth < 64; depth++) {
              json.append("{\"v\":").append(depth).append(",\"c\":");
            }
            json.append("null");
            json.append("}".repeat(64));
          }
          yield json.append(']').toString();
        }
        case MIXED_JSON -> "{\"a\":{},\"b\":{},\"s\":\"x\",\"n\":1.5,\"t\":true,\"z\":null,\"arr\":[1,\"two\",[],{},"
            + "[3,{\"k\":[false,null]}],{\"o\":{\"p\":[]}}],\"e\":[]}";
        case MIXED_XML -> "<m:root xmlns:m=\"urn:m\" xmlns=\"urn:d\" a=\"1\">lead<e x=\"1\" y=\"2\"/>mid"
            + "<p:q xmlns:p=\"urn:p\" p:z=\"3\"><!--c--><?pi d?>t<r/></p:q>tail<empty/></m:root>";
      };
    }
  }

  public static Item jsonItem(final String document) {
    return jsonItem(JsonParser.parseString(document));
  }

  private static Item jsonItem(final JsonElement value) {
    if (value.isJsonNull())
      return Null.INSTANCE;
    if (value.isJsonArray()) {
      final List<Sequence> items = new ArrayList<>(value.getAsJsonArray().size());
      for (final JsonElement child : value.getAsJsonArray())
        items.add(jsonItem(child));
      return new DArray(items);
    }
    if (value.isJsonObject()) {
      final QNm[] names = new QNm[value.getAsJsonObject().size()];
      final Sequence[] values = new Sequence[names.length];
      int index = 0;
      for (final Map.Entry<String, JsonElement> member : value.getAsJsonObject().entrySet()) {
        names[index] = new QNm(member.getKey());
        values[index++] = jsonItem(member.getValue());
      }
      return new ArrayObject(names, values);
    }
    if (value.getAsJsonPrimitive().isBoolean())
      return value.getAsBoolean()
          ? Bool.TRUE
          : Bool.FALSE;
    if (value.getAsJsonPrimitive().isString())
      return new Str(value.getAsString());
    final String number = value.getAsString();
    return number.indexOf('.') >= 0 || number.indexOf('e') >= 0 || number.indexOf('E') >= 0
        ? new Dec(value.getAsBigDecimal())
        : new Int64(value.getAsLong());
  }

  private CountCorpora() {
    throw new AssertionError("no instances");
  }

  /**
   * A top-level array (JSON) or element (XML) of {@code items} small objects: a shallow, wide import.
   */
  public static String arrayOfObjects(final CountModel model, final int items) {
    final StringBuilder document = new StringBuilder(items * 28);
    if (model == CountModel.JSON) {
      document.append('[');
      for (int i = 0; i < items; i++) {
        document.append(i == 0
            ? ""
            : ",").append("{\"i\":").append(i).append(",\"a\":[").append(i).append("]}");
      }
      return document.append(']').toString();
    }
    document.append("<big>");
    for (int i = 0; i < items; i++) {
      document.append("<o i=\"").append(i).append("\"><a>").append(i).append("</a></o>");
    }
    return document.append("</big>").toString();
  }

  /**
   * Nested containers of {@code depth}, each holding {@code leaves} leaves before the next opening
   * and one more leaf after the nested close, so parent and child containers sit on distinct record
   * pages and a sibling follows every nested close.
   */
  public static String chain(final CountModel model, final int depth, final int leaves) {
    final StringBuilder document = new StringBuilder(depth * (leaves * 4 + 16));
    for (int level = 0; level < depth; level++) {
      if (model == CountModel.JSON) {
        document.append('[');
        for (int i = 0; i < leaves; i++) {
          document.append(i).append(',');
        }
      } else {
        document.append("<n l=\"").append(level).append("\">");
        for (int i = 0; i < leaves; i++) {
          document.append("<l/>");
        }
      }
    }
    document.append(model == CountModel.JSON
        ? "[]"
        : "<e/>");
    for (int level = 0; level < depth; level++) {
      document.append(model == CountModel.JSON
          ? ",0]"
          : "<t/></n>");
    }
    return document.toString();
  }

  /** JSON nested arrays of exactly {@code depth} levels. */
  public static String jsonDepth(final int depth) {
    return "[".repeat(depth) + "]".repeat(depth);
  }

  /** XML nested elements of exactly {@code depth} levels. */
  public static String xmlDepth(final int depth) {
    return "<d>".repeat(depth) + "</d>".repeat(depth);
  }

  /**
   * A shallow array whose objects each span several record pages ({@code fields} fused members each),
   * TXN-904's bookkeeping fixture: the number of completed containers grows, the depth does not.
   */
  public static String shallowWideObjects(final int objects, final int fields) {
    final StringBuilder document = new StringBuilder(objects * fields * 10).append('[');
    for (int o = 0; o < objects; o++) {
      document.append(o == 0
          ? "{"
          : ",{");
      for (int f = 0; f < fields; f++) {
        document.append(f == 0
            ? ""
            : ",").append("\"f").append(f).append("\":").append(f);
      }
      document.append('}');
    }
    return document.append(']').toString();
  }
}
