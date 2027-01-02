package io.sirix.format.corpus;

import com.google.gson.JsonArray;
import com.google.gson.JsonElement;
import com.google.gson.JsonNull;
import com.google.gson.JsonObject;
import com.google.gson.JsonPrimitive;
import io.brackit.query.atomic.QNm;
import io.brackit.query.jdm.Type;
import io.brackit.query.util.path.Path;
import io.brackit.query.util.path.PathParser;
import io.sirix.access.DatabaseType;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.HashType;
import io.sirix.index.IndexDef;
import io.sirix.index.IndexDefs;
import io.sirix.index.ProjectionSortedSpec;
import io.sirix.index.projection.ProjectionRankPass;
import io.sirix.index.aggregate.TemporalAggregateDeclarations;
import io.sirix.index.vector.json.JsonVectorIndexImpl;
import io.sirix.io.StorageType;
import io.sirix.io.bytepipe.ByteHandlerPipeline;
import io.sirix.io.bytepipe.DeflateCompressor;
import io.sirix.io.bytepipe.Encryptor;
import io.sirix.io.bytepipe.FFILz4Compressor;
import io.sirix.settings.RegionCompressionType;
import io.sirix.settings.StringCompressionType;
import io.sirix.settings.VersioningType;
import org.jspecify.annotations.Nullable;

import java.io.File;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.SplittableRandom;
import java.util.function.UnaryOperator;

/**
 * The stores of the corpus (FMT-405). A script says what a user would do, never what the bytes are:
 * the code that is current when the corpus is generated decides which forms come out.
 */
final class CorpusMembers {

  /** The seed of every random choice in a script. */
  static final long SEED = 0x5349524958444221L;

  private static final IndexDef.DbType JSON = IndexDef.DbType.JSON;
  private static final IndexDef.DbType XML = IndexDef.DbType.XML;

  /** The names of the sparse columns, a number behind each, and how many there are. */
  private static final String SPARSE = "sparse";
  private static final int SPARSE_COLUMNS = 60;

  /** A text with so many bytes fits into a record only without its field table, as the element of an array. */
  private static final int UNUSUAL_LENGTH = 1_012;
  /** The same with a label of 3 to 8 bytes behind the record, and its length. */
  private static final int UNUSUAL_LENGTH_WITH_LABEL = 1_004;

  private CorpusMembers() {}

  /** What a JSON member does after its resource exists. */
  @FunctionalInterface
  private interface JsonScript {
    void run(JsonHistory history) throws Exception;
  }

  /** What an XML member does after its resource exists. */
  @FunctionalInterface
  private interface XmlScript {
    void run(XmlHistory history) throws Exception;
  }

  static List<CorpusMember> all() {
    final List<CorpusMember> members = new ArrayList<>();
    for (final VersioningType versioning : VersioningType.values()) {
      for (final int window : new int[] {1, 2, 3, 8}) {
        // Keep the two window-one histories open until both have been verified against the inventory.
        if (window > 1 || versioning == VersioningType.FULL || versioning == VersioningType.DIFFERENTIAL) {
          members.add(versioning(versioning, window));
        }
      }
    }
    defaults(members);
    extremes(members);
    settings(members);
    indexes(members);
    profiles(members);
    xml(members);
    return List.copyOf(members);
  }

  private static CorpusMember json(final String name, final UnaryOperator<ResourceConfiguration.Builder> settings,
      final JsonScript script) {
    return json(name, CorpusProfile.DEFAULT, Set.of(), settings, script);
  }

  private static CorpusMember json(final String name, final CorpusProfile profile,
      final Set<CorpusVariation> variations, final UnaryOperator<ResourceConfiguration.Builder> settings,
      final JsonScript script) {
    return new CorpusMember(name, profile, variations, member -> {
      try (JsonHistory history = new JsonHistory(member, settings.apply(CorpusHistory.settings(name)))) {
        script.run(history);
      }
    });
  }

  private static CorpusMember xml(final String name, final UnaryOperator<ResourceConfiguration.Builder> settings,
      final XmlScript script) {
    return new CorpusMember(name, CorpusProfile.DEFAULT, Set.of(), member -> {
      try (XmlHistory history = new XmlHistory(member, settings.apply(CorpusHistory.settings(name)))) {
        script.run(history);
      }
    });
  }

  // ----------------------------------------------------------------------------------- content

  /** Flat records with one field of every common type. */
  private static JsonArray records(final int count) {
    final SplittableRandom random = new SplittableRandom(SEED);
    final JsonArray records = new JsonArray(count);
    for (int i = 0; i < count; i++) {
      final JsonObject record = new JsonObject();
      record.addProperty("id", i);
      record.addProperty("name", "name-" + random.nextInt(50));
      record.addProperty("amount", random.nextInt(1_000_000) / 100.0);
      record.addProperty("active", random.nextBoolean());
      records.add(record);
    }
    return records;
  }

  /** A text that fits into a record only without its field table, as the element of an array. */
  private static JsonArray unusual() {
    return arrayOfText(UNUSUAL_LENGTH);
  }

  private static JsonArray arrayOfText(final int length) {
    final JsonArray texts = new JsonArray(1);
    texts.add("s".repeat(length));
    return texts;
  }

  /**
   * The same records, with such a text in each {@code every}-th of those that are objects. It keeps its page in the slotted form
   * (FMT-265), for the members that hold a form of that page which the same data in rows would not have.
   */
  private static JsonArray slotted(final JsonArray records, final int every) {
    for (int i = 0; i < records.size(); i += every) {
      if (records.get(i).isJsonObject()) {
        records.get(i).getAsJsonObject().add("note", unusual());
      }
    }
    return records;
  }

  /**
   * The same records, each with its fields in an order of its own. Every row has a shape of its own then, and that takes more bytes than
   * the slotted form (FMT-265). Unlike after {@link #slotted}, such a page has the compact body and all columns.
   */
  private static JsonArray shuffled(final JsonArray records) {
    final SplittableRandom random = new SplittableRandom(SEED);
    final JsonArray others = new JsonArray(records.size());
    for (final JsonElement element : records) {
      final List<String> fields = new ArrayList<>(element.getAsJsonObject().keySet());
      final JsonObject other = new JsonObject();
      while (!fields.isEmpty()) {
        final String field = fields.remove(random.nextInt(fields.size()));
        other.add(field, element.getAsJsonObject().get(field));
      }
      others.add(other);
    }
    return others;
  }

  /**
   * Records with arrays of up to 60 texts, so that some of them go on over the end of a page. The texts of one array fill some
   * of the pieces of a page that are compressed for themselves, and nothing in them repeats but runs of three zero bytes.
   */
  private static JsonArray recordsWithLongArrays() {
    final SplittableRandom random = new SplittableRandom(SEED);
    final JsonArray records = typedRecords(80);
    for (int i = 0; i < records.size(); i++) {
      final JsonArray texts = new JsonArray();
      final int count = random.nextInt(60);
      for (int text = 0; text < count; text++) {
        texts.add("element " + text % 9);
      }
      records.get(i).getAsJsonObject().add("note", texts);
    }
    final JsonArray withZeros = new JsonArray();
    for (int i = 0; i < 6; i++) {
      withZeros.add(randomText(random, 980));
    }
    records.get(5).getAsJsonObject().add("note", withZeros);
    return records;
  }

  /** Random letters, and three zeros in front of each group of 17. */
  private static String randomText(final SplittableRandom random, final int length) {
    final StringBuilder text = new StringBuilder(length);
    while (text.length() < length) {
      if (text.length() % 20 == 0) {
        text.append("\0\0\0");
      }
      text.append((char) ('!' + random.nextInt('~' - '!')));
    }
    return text.toString();
  }

  /** Records whose fields have every type an index can hold, and values that repeat. */
  private static JsonArray typedRecords(final int count) {
    final SplittableRandom random = new SplittableRandom(SEED);
    final Instant start = Instant.parse("2020-01-01T00:00:00Z");
    final JsonArray records = new JsonArray(count);
    for (int i = 0; i < count; i++) {
      final JsonObject record = new JsonObject();
      record.addProperty("id", i);
      record.addProperty("group", "group-" + i % 7);
      record.addProperty("city", "the city with the international number " + random.nextInt(300));
      record.addProperty("unique", Long.toString(random.nextLong() >>> 1, Character.MAX_RADIX));
      record.addProperty("tenant", "the only one");
      record.addProperty("count", random.nextInt(100_000));
      record.addProperty("price", random.nextInt(1_000_000) / 100.0);
      record.addProperty("ratio", random.nextInt(1_000) / 8.0);
      record.addProperty("noise", random.nextLong());
      record.addProperty("real", 1.0 + random.nextDouble());
      record.addProperty("active", random.nextInt(3) == 0);
      record.addProperty("at", start.plusSeconds(i * 3_601L).toString());
      record.addProperty("day", start.plusSeconds(i * 86_400L).toString().substring(0, 10));
      record.addProperty("stamp", start.plusSeconds(i * 61L).toString().substring(0, 19).replace('T', ' '));
      record.addProperty("year", Integer.toString(1990 + i % 40));
      record.addProperty("clock", start.plusSeconds(i * 61L).toString().substring(11, 19));
      final JsonArray tags = new JsonArray();
      for (int tag = 0; tag < i % 4; tag++) {
        tags.add("the tag with the international number " + (i + tag) % 200);
      }
      record.add("tags", tags);
      final JsonArray labels = new JsonArray();
      labels.add("label-" + i % 5);
      labels.add("label-" + i % 3);
      record.add("labels", labels);
      record.addProperty("validFrom", start.plusSeconds(i * 86_400L).toString());
      record.addProperty("validTo", start.plusSeconds((i + 1 + random.nextInt(400)) * 86_400L).toString());
      records.add(record);
    }
    return records;
  }

  /** Strings that share most of their words and never repeat as a whole. */
  private static JsonArray texts(final int count) {
    final SplittableRandom random = new SplittableRandom(SEED);
    final List<String> words = List.of("international", "characteristics", "representation", "configuration",
        "transformation", "administrative", "recommendation", "infrastructure");
    final JsonArray records = new JsonArray(count);
    for (int i = 0; i < count; i++) {
      final StringBuilder text = new StringBuilder();
      for (int word = 0; word < 8; word++) {
        text.append(words.get(random.nextInt(words.size()))).append(' ');
      }
      final JsonObject record = new JsonObject();
      record.addProperty("text", text.append(i).toString());
      final JsonArray plain = new JsonArray();
      plain.add(text.reverse().toString());
      record.add("reversed", plain);
      records.add(record);
    }
    return records;
  }

  /** Records of few shapes with a value of every class that a row can have (FMT-263). */
  private static JsonArray rows(final int count) {
    final Instant start = Instant.parse("2024-01-01T00:00:00Z");
    final JsonArray records = new JsonArray(count);
    for (int i = 0; i < count; i++) {
      final String second = start.plusSeconds(i * 86_461L).toString();
      final JsonObject jsonRecord = new JsonObject();
      jsonRecord.addProperty("id", i);
      jsonRecord.addProperty("steps", i * 1_000);
      jsonRecord.addProperty("large", 10_000_000_000L + i);
      jsonRecord.addProperty("real", i / 8.0);
      jsonRecord.addProperty("price", new BigDecimal("1.10").add(BigDecimal.valueOf(i)));
      jsonRecord.addProperty("active", i % 3 == 0);
      jsonRecord.addProperty("text", "text number " + i);
      jsonRecord.addProperty("group", "group " + i % 5);
      jsonRecord.addProperty("day", second.substring(0, 10));
      jsonRecord.addProperty("local", second.substring(0, 19));
      jsonRecord.addProperty("spaced", second.substring(0, 19).replace('T', ' '));
      jsonRecord.addProperty("at", second);
      jsonRecord.addProperty("exactly", second.substring(0, 19) + ".125Z");
      jsonRecord.add("nothing", JsonNull.INSTANCE);
      final JsonArray tags = new JsonArray();
      tags.add("tag " + i % 7);
      tags.add(i);
      tags.add(true);
      tags.add(JsonNull.INSTANCE);
      jsonRecord.add("tags", tags);
      if (i % 2 == 0) {
        jsonRecord.add("within", JsonHistory.record("{\"id\":" + i + "}"));
      }
      records.add(jsonRecord);
    }
    return records;
  }

  /** Records whose texts and decimal numbers are packed (FMT-278): different ones, and few that repeat. */
  private static JsonArray packable(final int count) {
    final SplittableRandom random = new SplittableRandom(SEED);
    final JsonArray records = new JsonArray(count);
    for (int i = 0; i < count; i++) {
      final JsonObject jsonRecord = new JsonObject();
      jsonRecord.addProperty("digest", "%016x%016x".formatted(random.nextLong(), random.nextLong()));
      jsonRecord.addProperty("account", Long.toString(10_000_000_000_000L + random.nextInt(1 << 30)));
      jsonRecord.addProperty("steps", Long.toString(random.nextInt(1 << 20) * 1_000L));
      jsonRecord.addProperty("price", BigDecimal.valueOf(random.nextLong(1L << 40), 2));
      jsonRecord.addProperty("group", "%016x%016x".formatted(Long.rotateLeft(SEED, i % 3), Long.rotateRight(SEED,
          i % 3)));
      jsonRecord.addProperty("branch", Long.toString(SEED >>> i % 3));
      jsonRecord.addProperty("rate", BigDecimal.valueOf(SEED >>> i % 3, 4));
      records.add(jsonRecord);
    }
    return records;
  }

  /** The changes every setting is tried with: update, insert, delete, in revisions of their own. */
  private static void change(final JsonHistory history, final int records) {
    history.set(7, "name", "changed").set(records - 1, "id", -1).commit();
    history.remove(3).commit();
    history.append(JsonHistory.record("{\"id\":" + records + ",\"name\":\"late\",\"amount\":1.5,\"active\":true}"))
           .commit();
  }

  private static CorpusMember versioning(final VersioningType versioning, final int window) {
    final String name = "json-" + versioning.name().toLowerCase(Locale.ROOT).replace('_', '-') + '-' + window;
    return json(name, settings -> settings.versioningApproach(versioning).maxNumberOfRevisionsToRestore(window),
        history -> {
          history.load(records(500)).commit();
          for (int i = 0; i < 2 * window + 2; i++) {
            history.set(i * 7, "name", "changed " + i).set(499 - i, "amount", i * 0.25).commit();
          }
          change(history, 500);
        });
  }

  private static void defaults(final List<CorpusMember> members) {
    members.add(new CorpusMember("json-defaults", CorpusProfile.DEFAULT,
        Set.of(CorpusVariation.SALT, CorpusVariation.CLOCK), member -> {
          try (JsonHistory history =
              new JsonHistory(member, ResourceConfiguration.newBuilder(CorpusHistory.RESOURCE)
                                                           .resourceUuid(CorpusHistory.identity("json-defaults")))) {
            history.load(records(300)).commit();
            change(history, 300);
          }
        }));
  }

  // ---------------------------------------------------------------------------------- extremes

  private static void extremes(final List<CorpusMember> members) {
    members.add(json("json-empty-resource", settings -> settings, history -> {
      // No revision at all: what a user finds after creating a resource.
    }));
    members.add(json("json-empty-array", settings -> settings, history -> {
      history.load(new JsonArray()).commit();
    }));
    members.add(json("json-emptied", settings -> settings, history -> {
      history.load(records(3)).commit();
      history.remove(2).remove(1).remove(0).commit();
    }));
    members.add(json("json-values", settings -> settings, history -> {
      history.load(slotted(values(), 1)).commit();
      history.set(0, "double", -0.0d)
             .set(0, "float", 1.5f)
             .set(0, "integer", Integer.MIN_VALUE)
             .set(0, "long", Long.MIN_VALUE)
             .set(0, "bigInteger", BigInteger.TWO.pow(200).negate())
             .set(0, "bigDecimal", new BigDecimal("-1.000000000000000000000000000000000000000000001"))
             .commit();
      history.set(0, "string", "y".repeat(100_000)).commit();
      history.removeField(0, "string").commit();
      history.repeatName(0, "long").commit();
    }));
    members.add(json("json-rows", settings -> settings.storeDiffs(false), history -> {
      history.load(rows(400)).commit();
      // Fragments of a few rows out of order, and rows whose revisions differ.
      for (int i = 0; i < 30; i++) {
        history.set(i * 13, "id", -i);
        if (i % 10 == 9) {
          history.commit();
        }
      }
      history.set(5, "real", 0.1d).set(6, "real", -0.0d).commit();
      history.remove(200).remove(120).remove(119).commit();
      history.set(17, "text", "y".repeat(100_000)).set(18, "id", BigInteger.TWO.pow(20_000)).commit();
      history.append(JsonHistory.record("{\"id\":1,\"another\":{\"list\":[[],{},[true,null,2,\"three\"]]}}")).commit();
      history.set(396, "group", "changed").commit();
    }));
    members.add(json("json-packed-texts", settings -> settings, history -> {
      history.load(packable(300)).commit();
      history.set(7, "account", "10000000000007").set(8, "digest", "00112233445566778899aabbccddeeff").commit();
      history.set(9, "account", "no number").set(10, "digest", "short").commit();
      history.set(9, "account", "10000000000009").set(10, "digest", "ffeeddccbbaa99887766554433221100").commit();
    }));
    // Without change files: their reader refuses a number of more than 1,024 digits.
    members.add(json("json-huge-number", settings -> settings.storeDiffs(false), history -> {
      history.load(records(3)).commit();
      history.set(1, "id", BigInteger.TWO.pow(150_000)).commit();
    }));
    members.add(json("json-overlong-names", settings -> settings, history -> {
      final JsonArray records = new JsonArray();
      for (int i = 0; i < 40; i++) {
        final JsonObject record = new JsonObject();
        record.addProperty("n".repeat(700) + i, i);
        record.addProperty("\u00e4\u4e16\ud83d\ude00-" + i, "\u00e4\u4e16\ud83d\ude00");
        records.add(record);
      }
      history.load(records)
             .index(IndexDefs.createNameIdxDef(0, JSON), IndexDefs.createCASIdxDef(false, Type.STR, Set.of(), 0, JSON))
             .commit();
      history.append(JsonHistory.record("{\"" + "n".repeat(5_000) + "\":\"" + "v".repeat(3_000) + "\"}")).commit();
    }));
    members.add(json("json-real-numbers", settings -> settings, history -> {
      final SplittableRandom random = new SplittableRandom(SEED);
      final JsonArray records = new JsonArray();
      for (int i = 0; i < 600; i++) {
        final JsonObject record = new JsonObject();
        record.addProperty("real", (1.0 + random.nextDouble()) * 1.0e-30);
        records.add(record);
      }
      history.load(slotted(records, 200))
             .index(
                 IndexDefs.createProjectionIdxDef(path("/[]"), List.of(path("/[]/real")), List.of(Type.DBL), 0, JSON))
             .commit();
      history.set(3, "real", 0.1).commit();
    }));
    members.add(json("json-wide-index-keys", settings -> settings, history -> {
      history.load(wideKeys())
             .index(IndexDefs.createCASIdxDef(false, Type.STR, Set.of(path("/[]/key")), 0, JSON),
                 IndexDefs.createCASIdxDef(false, Type.STR, Set.of(path("/[]/same")), 1, JSON))
             .commit();
      for (int i = 0; i < 4; i++) {
        history.append(wideKeys().get(i)).commit();
      }
    }));
    members.add(json("json-many-revisions", settings -> settings, history -> {
      history.load(records(20)).commit();
      for (int i = 0; i < 60; i++) {
        history.set(i % 20, "id", i).commit();
      }
    }));
    members.add(json("json-node-histories", settings -> settings, CorpusMembers::histories));
    members.add(json("json-reverted", settings -> settings, history -> {
      history.load(records(50)).commit();
      history.set(1, "name", "second").commit();
      history.remove(0).commit();
      history.revertTo(1);
      history.set(2, "name", "after the revert").commit();
    }));
    members.add(json("json-truncated", settings -> settings, history -> {
      history.load(records(50)).commit();
      history.set(1, "name", "second").commit();
      history.set(1, "name", "third").commit();
      history.truncateTo(1);
      history.set(2, "name", "after the truncate").commit();
    }));
    members.add(json("json-wide", settings -> settings.storeNodeHistory(false).storeDiffs(false), history -> {
      // More pages than one inner page lists one by one, and more row groups than one summary covers.
      final JsonArray records = new JsonArray();
      final JsonObject record = JsonHistory.record("{\"a\":1,\"b\":\"same\",\"c\":true}");
      for (int i = 0; i < 264_000; i++) {
        records.add(record);
      }
      for (int i = 0; i < 2_000; i += 200) {
        final JsonObject wide = record.deepCopy();
        wide.add("note", unusual());
        records.set(i, wide);
      }
      history.load(records)
             .index(IndexDefs.createProjectionIdxDef(path("/[]"), List.of(path("/[]/b")), List.of(Type.STR), 0, JSON))
             .commit();
    }));
  }

  /**
   * Fields that change together, some of them now and then alone, one in every revision, one at
   * regular intervals and one with a long pause. At the end one field of every record changes.
   */
  private static void histories(final JsonHistory history) {
    final int together = 8;
    final int regular = 20;
    final int always = 21;
    final int paused = 22;
    final SplittableRandom random = new SplittableRandom(SEED);
    history.load(records(200)).commit();
    for (int revision = 2; revision < 150; revision++) {
      if (random.nextInt(3) == 0) {
        for (int recordIndex = 0; recordIndex < together; recordIndex++) {
          history.set(recordIndex, "id", revision);
        }
      } else if (random.nextInt(4) == 0) {
        history.set(random.nextInt(together), "id", -revision);
      }
      if (revision > 9 && revision % 4 == 0) {
        history.set(regular, "id", revision);
      }
      if (revision < 20 + random.nextInt(3) || revision > 130) {
        history.set(paused, "id", revision);
      }
      history.set(always, "id", revision).commit();
    }
    for (int recordIndex = 0; recordIndex < 200; recordIndex++) {
      history.set(recordIndex, "amount", recordIndex + 0.5);
    }
    history.commit();
  }

  /** Keys that differ in few characters far apart, and one key most records share. */
  private static JsonArray wideKeys() {
    final SplittableRandom random = new SplittableRandom(SEED);
    final JsonArray records = new JsonArray();
    for (int i = 0; i < 2_000; i++) {
      final JsonObject record = new JsonObject();
      record.addProperty("key", "abc".charAt(random.nextInt(3)) + "k".repeat(60) + "abc".charAt(random.nextInt(3))
          + "k".repeat(60) + random.nextInt(1_000));
      record.addProperty("same", "shared");
      records.add(record);
    }
    return records;
  }

  /** One record with every kind of value and number, and an array with the same outside an object. */
  private static JsonArray values() {
    final JsonArray values = new JsonArray();
    final JsonObject record = new JsonObject();
    record.addProperty("string", "x".repeat(70_000));
    record.addProperty("short", "\u0000\u001f\"\\\u00e4\u4e16\ud83d\ude00");
    record.addProperty("empty", "");
    record.addProperty("double", 1.0e-300);
    record.addProperty("float", 0.1f);
    record.addProperty("integer", Integer.MAX_VALUE);
    record.addProperty("long", Long.MAX_VALUE);
    record.addProperty("bigInteger", BigInteger.TWO.pow(200));
    record.addProperty("bigDecimal", new BigDecimal("1.000000000000000000000000000000000000000000001"));
    record.addProperty("true", true);
    record.addProperty("false", false);
    record.add("null", null);
    record.add("object", new JsonObject());
    record.add("array", new JsonArray());
    values.add(record);
    final JsonArray plain = new JsonArray();
    plain.add("text");
    plain.add("z".repeat(9_000));
    plain.add(1);
    plain.add(2.5);
    plain.add(true);
    plain.add((String) null);
    plain.add(new JsonArray());
    plain.add(new JsonObject());
    values.add(plain);
    JsonArray deep = new JsonArray();
    for (int i = 0; i < 40; i++) {
      final JsonArray outer = new JsonArray();
      outer.add(deep);
      deep = outer;
    }
    values.add(deep);
    return values;
  }

  // ---------------------------------------------------------------------------------- settings

  private static CorpusMember setting(final String name, final UnaryOperator<ResourceConfiguration.Builder> settings) {
    return setting(name, Set.of(), settings);
  }

  private static CorpusMember setting(final String name, final Set<CorpusVariation> variations,
      final UnaryOperator<ResourceConfiguration.Builder> settings) {
    return json(name, CorpusProfile.DEFAULT, variations, settings, history -> {
      history.load(records(300)).commit();
      change(history, 300);
    });
  }

  private static CorpusMember slottedSetting(final String name,
      final UnaryOperator<ResourceConfiguration.Builder> settings) {
    return json(name, settings, history -> {
      history.load(slotted(records(300), 100)).commit();
      change(history, 300);
    });
  }

  private static void settings(final List<CorpusMember> members) {
    members.add(
        setting("json-counts-without-hashes", settings -> settings.hashType(HashType.NONE).descendantCounts(true)));
    members.add(
        setting("json-counts-with-hashes", settings -> settings.hashType(HashType.ROLLING).descendantCounts(true)));
    members.add(setting("json-without-counts", settings -> settings.hashType(HashType.NONE).descendantCounts(false)));
    members.add(json("json-dewey-ids", settings -> settings.useDeweyIDs(true).deweyIdSiblingDistance(32), history -> {
      history.load(records(300)).commit();
      change(history, 300);
      // A text in an overflow page, whose label goes beside the rows of its page. Then another with a text that keeps
      // the page in the slotted form, where the labels of both stand beside its heap.
      final JsonArray large = new JsonArray();
      large.add("w".repeat(5_000));
      history.append(large).commit();
      final JsonArray slotted = arrayOfText(UNUSUAL_LENGTH_WITH_LABEL);
      slotted.add("v".repeat(5_000));
      history.append(slotted).commit();
    }));
    members.add(slottedSetting("json-without-extras",
        settings -> settings.buildPathSummary(false)
                            .storeChildCount(false)
                            .storeDiffs(false)
                            .storeNodeHistory(false)
                            .verifyChecksumsOnRead(false)
                            .regionCompressionType(RegionCompressionType.NONE)));
    members.add(slottedSetting("json-with-extras",
        settings -> settings.buildPathStatistics(true)
                            .requirePreconditions(true)
                            .repairBulkInsertHashes(true)
                            .useTextCompression(true)
                            .validTimePaths("validFrom", "validTo")));
    members.add(setting("json-memory-mapped", settings -> settings.storageType(StorageType.MEMORY_MAPPED)));
    members.add(json("json-fsst", settings -> settings.stringCompressionType(StringCompressionType.FSST), history -> {
      history.load(texts(300)).commit();
      history.set(5, "text", "the quick brown fox jumps over another lazy dog and over the text number 5").commit();
      history.set(6, "text", "short").remove(9).commit();
    }));
    members.add(setting("json-lz4", Set.of(CorpusVariation.PLATFORM_COMPRESSOR),
        settings -> settings.byteHandlerPipeline(new ByteHandlerPipeline(new FFILz4Compressor()))));
    members.add(setting("json-deflate", Set.of(CorpusVariation.PLATFORM_COMPRESSOR),
        settings -> settings.byteHandlerPipeline(new ByteHandlerPipeline(new DeflateCompressor()))));
    members.add(
        new CorpusMember("json-encrypted", CorpusProfile.DEFAULT, Set.of(CorpusVariation.ENCRYPTION), member -> {
          final File resource =
              member.resolve(CorpusHistory.STORE).resolve("resources").resolve(CorpusHistory.RESOURCE).toFile();
          try (JsonHistory history = new JsonHistory(member,
              CorpusHistory.settings("json-encrypted")
                           .byteHandlerPipeline(new ByteHandlerPipeline(new Encryptor(resource.toPath()))))) {
            history.load(records(300)).commit();
            change(history, 300);
          }
        }));
  }

  // ----------------------------------------------------------------------------------- indexes

  private static Path<QNm> path(final String path) {
    return Path.parse(path, PathParser.Type.JSON);
  }

  private static void editTyped(final JsonHistory history) {
    history.set(5, "city", "another city").set(6, "count", -5).set(7, "price", 0.5).commit();
    history.remove(9).commit();
  }

  private static void changeTyped(final JsonHistory history) {
    editTyped(history);
    final JsonArray more = typedRecords(4);
    more.forEach(history::append);
    history.commit();
  }

  private static IndexDef projection(final int number, final @Nullable ProjectionSortedSpec sorted) {
    final List<Path<QNm>> fields = new ArrayList<>();
    for (final String field : List.of("id", "group", "city", "unique", "count", "price", "ratio", "noise", "real",
        "active", "at", "day", "tags/[]", "validFrom", "validTo", "tenant", "labels/[]")) {
      fields.add(path("/[]/" + field));
    }
    final List<Type> types = List.of(Type.LON, Type.STR, Type.STR, Type.STR, Type.LON, Type.DBL, Type.DBL, Type.LON,
        Type.DBL, Type.BOOL, Type.DATI, Type.DATE, Type.STR, Type.STR, Type.STR, Type.STR, Type.STR);
    return sorted == null
        ? IndexDefs.createProjectionIdxDef(path("/[]"), fields, types, number, JSON)
        : IndexDefs.createProjectionIdxDef(path("/[]"), fields, types, number, JSON, sorted);
  }

  private static void indexes(final List<CorpusMember> members) {
    members.add(json("json-path-and-name-index", settings -> settings, history -> {
      history.load(typedRecords(300))
             .index(IndexDefs.createPathIdxDef(Set.of(), 0, JSON),
                 IndexDefs.createPathIdxDef(Set.of(path("/[]/tags/[]")), 1, JSON), IndexDefs.createNameIdxDef(0, JSON))
             .commit();
      changeTyped(history);
    }));
    members.add(json("json-value-index", settings -> settings, history -> {
      history.load(typedRecords(300))
             .index(IndexDefs.createCASIdxDef(false, Type.STR, Set.of(path("/[]/city"), path("/[]/group")), 0, JSON),
                 IndexDefs.createCASIdxDef(true, Type.STR, Set.of(path("/[]/unique")), 1, JSON),
                 IndexDefs.createCASIdxDef(false, Type.INR, Set.of(path("/[]/count")), 2, JSON),
                 IndexDefs.createCASIdxDef(false, Type.DBL, Set.of(path("/[]/price")), 3, JSON),
                 IndexDefs.createCASIdxDef(false, Type.FLO, Set.of(path("/[]/ratio")), 4, JSON),
                 IndexDefs.createCASIdxDef(false, Type.DEC, Set.of(path("/[]/price")), 5, JSON),
                 IndexDefs.createCASIdxDef(false, Type.BOOL, Set.of(path("/[]/active")), 6, JSON),
                 IndexDefs.createCASIdxDef(false, Type.DATI, Set.of(path("/[]/at")), 7, JSON),
                 IndexDefs.createCASIdxDef(false, Type.DATE, Set.of(path("/[]/day")), 8, JSON),
                 IndexDefs.createCASIdxDef(false, Type.TIME, Set.of(path("/[]/clock")), 9, JSON),
                 IndexDefs.createCASIdxDef(false, Type.GYE, Set.of(path("/[]/year")), 10, JSON))
             .commit();
      changeTyped(history);
    }));
    members.add(json("json-valid-time-index", settings -> settings.validTimePaths("validFrom", "validTo"), history -> {
      history.load(typedRecords(300))
             .index(IndexDefs.createValidTimeIdxDef(Set.of(path("/[]/validFrom"), path("/[]/validTo")), 0, JSON))
             .commit();
      changeTyped(history);
    }));
    members.add(json("json-projection", settings -> settings, history -> {
      history.load(typedRecords(1_100)).index(projection(0, null)).commit();
      changeTyped(history);
      // Values that do not fit the type of their column, and records out of the order of their keys.
      history.append(JsonHistory.record("{\"id\":0.5,\"count\":\"many\",\"price\":7,\"at\":\"2020-01-01T00:00:00\"}"))
             .commit();
      history.insert(40, JsonHistory.record("{\"id\":2000,\"group\":\"between\"}")).commit();
    }));
    members.add(json("json-projection-of-inserts", settings -> settings, history -> {
      // The initial run has synthesized labels. Split the same gap in separate revisions so
      // the writer cannot spread the whole batch evenly and front coding wins in later revisions.
      history.load(slotted(codes(3), 9)).index(codeProjection()).commit();
      for (int i = 0; i < 16; i++) {
        history.insert(1, codes(1).get(0)).commit();
      }
    }));
    members.add(json("json-projection-of-few-numbers", settings -> settings, history -> {
      final long[] levels = {-7, 3, 1_000, 70_001, 123_456_789};
      final SplittableRandom random = new SplittableRandom(SEED);
      final JsonArray records = new JsonArray();
      for (int i = 0; i < 1_100; i++) {
        final JsonObject recordObject = new JsonObject();
        recordObject.addProperty("level", levels[random.nextInt(levels.length)]);
        records.add(recordObject);
      }
      history.load(records)
             .index(
                 IndexDefs.createProjectionIdxDef(path("/[]"), List.of(path("/[]/level")), List.of(Type.LON), 0, JSON))
             .commit();
      history.set(3, "level", 4).commit();
    }));
    members.add(json("json-indexes-of-nothing", settings -> settings, history -> {
      history.load(new JsonArray())
             .index(IndexDefs.createPathIdxDef(Set.of(), 0, JSON), IndexDefs.createNameIdxDef(0, JSON),
                 IndexDefs.createCASIdxDef(false, Type.STR, Set.of(), 0, JSON))
             .commit();
      history.append(JsonHistory.record("{\"id\":1}")).commit();
      history.remove(0).commit();
    }));
    members.add(json("json-sorted-projection", settings -> settings, history -> {
      history.load(typedRecords(300)).index(projection(0, new ProjectionSortedSpec(List.of(15, 4)))).commit();
      changeTyped(history);
    }));
    members.add(json("json-vector-index", CorpusProfile.DEFAULT, Set.of(CorpusVariation.VECTOR_LEVEL),
        settings -> settings, history -> {
          history.load(records(20));
          final JsonVectorIndexImpl vectors = new JsonVectorIndexImpl();
          final SplittableRandom random = new SplittableRandom(SEED);
          for (final IndexDef definition : vectorDefinitions()) {
            history.uses("insert-vector");
            history.uses("delete-vector");
            vectors.createIndex(history.trx().getStorageEngineWriter(), definition, DatabaseType.JSON);
            for (int i = 0; i < 40; i++) {
              vectors.insertVector(history.trx().getStorageEngineWriter(), definition, i,
                  new float[] {random.nextInt(100), random.nextInt(100), random.nextInt(100), 1 + random.nextInt(100)});
            }
            vectors.deleteVector(history.trx().getStorageEngineWriter(), definition, 2L);
          }
          history.commit();
        }));
    members.add(new CorpusMember("json-temporal-aggregate", CorpusProfile.DEFAULT,
        Set.of(CorpusVariation.PUBLICATION_IDENTITY), member -> {
          try (JsonHistory history = new JsonHistory(member,
              CorpusHistory.settings("json-temporal-aggregate").validTimePaths("validFrom", "validTo"))) {
            history.load(shuffled(typedRecords(300))).index(projection(0, null));
            temporalAggregate(history);
            history.commit();
            changeTyped(history);
          }
        }));
    members.add(new CorpusMember("json-sparse-aggregate", CorpusProfile.DEFAULT,
        Set.of(CorpusVariation.PUBLICATION_IDENTITY), member -> {
          try (JsonHistory history = new JsonHistory(member,
              CorpusHistory.settings("json-sparse-aggregate").validTimePaths("validFrom", "validTo"))) {
            history.load(sparseRecords(400)).index(sparseProjection());
            temporalAggregate(history);
            history.commit();
            history.set(1, "count", 7).remove(2).commit();
          }
        }));
  }

  /** Records with one of many sparse columns, whose value often has not the type of its column. */
  private static JsonArray sparseRecords(final int count) {
    final SplittableRandom random = new SplittableRandom(SEED);
    final JsonArray records = new JsonArray(count);
    for (int i = 0; i < count; i++) {
      final JsonObject recordObject = JsonHistory.record("{\"group\":\"group-" + i % 3 + "\",\"count\":"
          + random.nextInt(1_000) + ",\"validFrom\":\"2020-01-01T00:00:00Z\",\"validTo\":\"2022-01-01T00:00:00Z\"}");
      recordObject.add(SPARSE + random.nextInt(SPARSE_COLUMNS), switch (random.nextInt(3)) {
        case 0 -> new JsonPrimitive("no number");
        case 1 -> new JsonPrimitive(i + 0.5);
        default -> new JsonPrimitive(i);
      });
      records.add(recordObject);
    }
    return records;
  }

  private static IndexDef sparseProjection() {
    final List<Path<QNm>> fields =
        new ArrayList<>(List.of(path("/[]/group"), path("/[]/count"), path("/[]/validFrom"), path("/[]/validTo")));
    final List<Type> types = new ArrayList<>(List.of(Type.STR, Type.LON, Type.STR, Type.STR));
    for (int column = 0; column < SPARSE_COLUMNS; column++) {
      fields.add(path("/[]/" + SPARSE + column));
      types.add(Type.LON);
    }
    return IndexDefs.createProjectionIdxDef(path("/[]"), fields, types, 0, JSON);
  }

  static List<IndexDef> vectorDefinitions() {
    final List<IndexDef> definitions = new ArrayList<>(3);
    for (final String distance : List.of("L2", "COSINE", "INNER_PRODUCT")) {
      definitions.add(IndexDefs.createVectorIdxDef(4, distance, Set.of(path("/[]/vector")), definitions.size(), JSON));
    }
    return List.copyOf(definitions);
  }

  private static void temporalAggregate(final JsonHistory history) {
    history.uses("declare-aggregate");
    TemporalAggregateDeclarations.declare(history.session().getWtxIndexController(history.trx().getRevisionNumber()),
        history.trx(), "/[]", List.of("group"), List.of("sum(count)", "max(count)"));
  }

  // ---------------------------------------------------------------------------------- profiles

  private static void profiles(final List<CorpusMember> members) {
    members.add(
        json("json-stale-projection", CorpusProfile.EXHAUSTED_DICTIONARY, Set.of(), settings -> settings, history -> {
          history.bulkLoad(outgrownCodes(), codeProjection(), -1).commit();
        }));
    members.add(json("json-segment-dictionary", CorpusProfile.CHUNKED, Set.of(),
        settings -> settings.versioningApproach(VersioningType.FULL).hashType(HashType.NONE).storeNodeHistory(false),
        history -> {
          history.bulkLoad(outgrownCodes(), codeProjection(), -1).commit();
        }));
    for (final CorpusProfile profile : CorpusProfile.values()) {
      if (profile == CorpusProfile.DEFAULT || profile == CorpusProfile.EXHAUSTED_DICTIONARY) {
        continue;
      }
      final String name = "json-profile-" + profile.name().toLowerCase(Locale.ROOT).replace('_', '-');
      if (profile == CorpusProfile.RANKED_DICTIONARY) {
        members.add(ranked(name));
        continue;
      }
      final Set<CorpusVariation> variations = profile == CorpusProfile.NATIVE_CODEC
          ? Set.of(CorpusVariation.PLATFORM_COMPRESSOR)
          : Set.of();
      members.add(json(name, profile, variations, settings -> settings, history -> {
        history.load(shuffled(typedRecords(300))).index(projection(0, null)).commit();
        if (profile == CorpusProfile.PLAIN_COLUMNS) {
          // No appended record: a reader with other switches refuses an open row group of this profile. The
          // inventory lists that combination as open.
          editTyped(history);
        } else {
          changeTyped(history);
          final JsonObject few = JsonHistory.record("{\"id\":7,\"count\":3}");
          few.add("note", unusual());
          history.append(few).commit();
          shuffled(recordsWithLongArrays()).forEach(history::append);
          history.commit();
        }
      }));
    }
  }

  /** Sixteen row groups that make a dictionary worthwhile, then more text than its budget admits. */
  private static JsonArray outgrownCodes() {
    final JsonArray records = new JsonArray(18_000);
    for (int i = 0; i < 18_000; i++) {
      final JsonObject record = new JsonObject();
      record.addProperty("code", i < 16_500
          ? "code " + i % 2_000
          : i + "x".repeat(1_000));
      records.add(record);
    }
    return records;
  }

  /** The members whose dictionaries only a bulk load or the rank pass writes. */
  private static CorpusMember ranked(final String name) {
    return json(name, CorpusProfile.RANKED_DICTIONARY, Set.of(CorpusVariation.CLOCK),
        settings -> settings.customCommitTimestamps(false), history -> {
          final JsonArray records = codes(900);
          // Longer than a block of a dictionary holds.
          records.get(17).getAsJsonObject().addProperty("code", "z".repeat(70_000));
          history.load(records).index(codeProjection()).commit();
          history.maintain(trx -> ProjectionRankPass.run(trx, 0, 0, history.scratch(), 0));
          history.set(3, "code", "after the pass").commit();
        });
  }

  /** Distinct strings in descending order, each on three records in a row. */
  private static JsonArray codes(final int distinct) {
    final JsonArray records = new JsonArray(3 * distinct);
    for (int i = 0; i < 3 * distinct; i++) {
      final JsonObject record = new JsonObject();
      record.addProperty("code", String.format(Locale.ROOT, "code-%05d", distinct - i / 3));
      records.add(record);
    }
    return records;
  }

  private static IndexDef codeProjection() {
    return IndexDefs.createProjectionIdxDef(path("/[]"), List.of(path("/[]/code")), List.of(Type.STR), 0, JSON);
  }

  // --------------------------------------------------------------------------------------- XML

  private static final String XML_ROOT = "<corpus xmlns:a=\"urn:sirix:corpus\" version=\"1.0\">";

  private static List<String> xmlRecords(final int count) {
    final List<String> records = new ArrayList<>(count);
    for (int i = 0; i < count; i++) {
      records.add(XmlHistory.record(i, "text " + i));
    }
    records.add("<a:other a:key=\"&lt;value&gt;\"><!-- a comment --><?target instruction?>mixed<b/>text</a:other>");
    return records;
  }

  private static void changeXml(final XmlHistory history) {
    history.setText(4, "changed").commit();
    history.remove(2).commit();
    history.append(XmlHistory.record(-1, "late")).commit();
  }

  private static void xml(final List<CorpusMember> members) {
    for (final VersioningType versioning : VersioningType.values()) {
      members.add(xml("xml-" + versioning.name().toLowerCase(Locale.ROOT).replace('_', '-'),
          settings -> settings.versioningApproach(versioning), history -> {
            history.load(XML_ROOT, xmlRecords(400)).commit();
            changeXml(history);
            history.setText(1, "z".repeat(20_000)).commit();
            changeXml(history);
          }));
    }
    members.add(xml("xml-empty-resource", settings -> settings, history -> {
    }));
    members.add(xml("xml-dewey-ids", settings -> settings.useDeweyIDs(true), history -> {
      history.load(XML_ROOT, xmlRecords(100)).commit();
      changeXml(history);
      // A text in an overflow page, whose label goes beside the rows of its page.
      history.setText(1, "z".repeat(20_000)).remove(2).commit();
      // And one that keeps the page in the slotted form, where that label stands beside the heap.
      history.setText(1, "x".repeat(20_000)).setText(3, "y".repeat(UNUSUAL_LENGTH_WITH_LABEL)).remove(4).commit();
      changeXml(history);
    }));
    members.add(xml("xml-without-hashes",
        settings -> settings.hashType(HashType.NONE).descendantCounts(false).useTextCompression(true), history -> {
          history.load(XML_ROOT, xmlRecords(100)).commit();
          changeXml(history);
        }));
    members.add(xml("xml-indexes", settings -> settings, history -> {
      history.load(XML_ROOT, xmlRecords(200))
             .index(IndexDefs.createPathIdxDef(Set.of(), 0, XML), IndexDefs.createNameIdxDef(0, XML),
                 IndexDefs.createCASIdxDef(false, Type.STR, Set.of(), 0, XML))
             .commit();
      changeXml(history);
    }));
    members.add(xml("xml-reverted", settings -> settings, history -> {
      history.load(XML_ROOT, xmlRecords(20)).commit();
      history.remove(0).commit();
      history.revertTo(1);
    }));
  }
}
