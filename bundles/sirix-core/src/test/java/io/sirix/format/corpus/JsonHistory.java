package io.sirix.format.corpus;

import com.google.gson.JsonArray;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import com.google.gson.JsonPrimitive;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.json.objectvalue.NumberValue;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.access.trx.node.json.JsonIndexController;
import io.sirix.access.trx.node.json.ParallelBulkJsonImporter;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.index.IndexDef;
import io.sirix.service.json.shredder.JsonShredder;
import org.jspecify.annotations.Nullable;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Set;

/** A history of an array of JSON records, beside the same array as a Gson tree. */
final class JsonHistory extends CorpusHistory<JsonNodeReadOnlyTrx, JsonNodeTrx, JsonResourceSession> {

  private static final int BULK_CHUNK_BYTES = 1 << 20;

  private @Nullable JsonArray model;

  private JsonArray records() {
    return Objects.requireNonNull(model);
  }

  JsonHistory(final Path member, final ResourceConfiguration.Builder settings) {
    super(member, settings);
  }

  @Override
  Database<JsonResourceSession> create(final DatabaseConfiguration configuration, final Path directory) {
    Databases.createJsonDatabase(configuration);
    return Databases.openJsonDatabase(directory, USER);
  }

  @Override
  List<String> content() {
    if (model == null) {
      return List.of();
    }
    final List<String> content = new ArrayList<>(model.size() + 1);
    content.add("[");
    model.forEach(record -> content.add(record.toString()));
    return content;
  }

  /** The document the pieces of a content stand for. */
  static String document(final List<String> content) {
    return content.isEmpty()
        ? ""
        : content.getFirst() + String.join(",", content.subList(1, content.size())) + ']';
  }

  @Override
  void restore(final List<String> content) {
    model = content.isEmpty()
        ? null
        : JsonParser.parseString(document(content)).getAsJsonArray();
  }

  /** Loads {@code records} as the document. */
  JsonHistory load(final JsonArray records) {
    uses("load");
    model = records.deepCopy();
    trx().moveToDocumentRoot();
    trx().insertSubtreeAsFirstChild(JsonShredder.createStringReader(records.toString()), JsonNodeTrx.Commit.NO);
    return this;
  }

  /**
   * Loads {@code records} through the bulk importer, which fills {@code projection} on its way; -1:
   * count unknown.
   */
  JsonHistory bulkLoad(final JsonArray records, final IndexDef projection, final long expectedRecords)
      throws IOException {
    uses("bulk-load");
    model = records.deepCopy();
    trx().moveToDocumentRoot();
    final JsonIndexController controller =
        (JsonIndexController) session().getWtxIndexController(trx().getRevisionNumber());
    controller.createProjectionIndexAtLoadStart(projection, trx(), expectedRecords);
    // One worker: the order in which pages are encoded decides the ids of the dictionaries.
    ParallelBulkJsonImporter.assembleBytes(trx(),
        new ByteArrayInputStream(records.toString().getBytes(StandardCharsets.UTF_8)), BULK_CHUNK_BYTES, 1);
    return this;
  }

  @Override
  JsonHistory index(final IndexDef... definitions) {
    for (final Set<IndexDef> definition : oneByOne(definitions)) {
      session().getWtxIndexController(trx().getRevisionNumber()).createIndexes(definition, trx());
    }
    return this;
  }

  private void moveToRecord(final int record) {
    trx().moveToDocumentRoot();
    require(trx().moveToFirstChild());
    require(trx().moveToFirstChild());
    for (int i = 0; i < record; i++) {
      require(trx().moveToRightSibling());
    }
  }

  private void moveToField(final int record, final String field) {
    moveToRecord(record);
    require(trx().moveToFirstChild());
    while (!field.equals(trx().getName().getLocalName())) {
      require(trx().moveToRightSibling());
    }
  }

  JsonHistory set(final int record, final String field, final String value) {
    uses("set-string");
    moveToField(record, field);
    trx().setStringValue(value);
    records().get(record).getAsJsonObject().addProperty(field, value);
    return this;
  }

  JsonHistory set(final int record, final String field, final Number value) {
    uses("set-number");
    moveToField(record, field);
    trx().setNumberValue(value);
    records().get(record).getAsJsonObject().add(field, new JsonPrimitive(value));
    return this;
  }

  JsonHistory append(final JsonElement record) {
    uses("insert");
    trx().moveToDocumentRoot();
    require(trx().moveToFirstChild());
    trx().insertSubtreeAsLastChild(JsonShredder.createStringReader(record.toString()), JsonNodeTrx.Commit.NO);
    records().add(record.deepCopy());
    return this;
  }

  /** Inserts a record before another one. */
  JsonHistory insert(final int before, final JsonElement record) {
    uses("insert");
    moveToRecord(before);
    trx().insertSubtreeAsLeftSibling(JsonShredder.createStringReader(record.toString()), JsonNodeTrx.Commit.NO);
    final JsonArray previous = records();
    final JsonArray records = new JsonArray(previous.size() + 1);
    for (int i = 0; i < previous.size(); i++) {
      if (i == before) {
        records.add(record.deepCopy());
      }
      records.add(previous.get(i));
    }
    model = records;
    return this;
  }

  /**
   * Gives the record a second member of the name and takes it out again, which leaves the flag of the
   * path class (TXN-914). The model is a Gson tree, which cannot hold a name twice.
   */
  JsonHistory repeatName(final int record, final String field) {
    uses("insert");
    uses("remove");
    moveToField(record, field);
    trx().insertObjectRecordAsRightSibling(field, new NumberValue(1));
    trx().remove();
    return this;
  }

  JsonHistory remove(final int record) {
    uses("remove");
    moveToRecord(record);
    trx().remove();
    records().remove(record);
    return this;
  }

  JsonHistory removeField(final int record, final String field) {
    uses("remove");
    moveToField(record, field);
    trx().remove();
    records().get(record).getAsJsonObject().remove(field);
    return this;
  }

  static JsonObject record(final String json) {
    return JsonParser.parseString(json).getAsJsonObject();
  }
}
