/*
 * Copyright (c) 2027, SirixDB. All rights reserved.
 */
package io.sirix.query.losssearch;

import io.brackit.query.Query;
import io.sirix.api.Database;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.query.SirixCompileChain;
import io.sirix.query.SirixQueryContext;
import io.sirix.query.json.BasicJsonDBStore;
import io.sirix.service.json.serialize.JsonSerializer;
import io.sirix.settings.VersioningType;

import java.io.PrintWriter;
import java.io.StringWriter;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

/**
 * A JSON resource that is changed by updating queries only, one commit for each, beside a plain tree that is changed in
 * the same way. Every revision has to read as the tree was, and filters over the newest one have to count what the tree
 * holds, with the indexes that there are.
 *
 * <p>
 * Arguments: an empty directory and the seeds. {@code -Dloss.steps} sets the number of queries.
 */
public final class UpdateQuerySearch {

  private static final String DOCUMENT = "jn:doc('db','r')";
  private static final Pattern ESCAPE = Pattern.compile("\\\\u([0-9A-F]{4})");
  private static final String[] NAMES = {"a", "b", "c", "name", "é", "long field name"};
  private static final String[] TEXTS = {"", "x", "1", "true", "a text that is longer than sixteen bytes", "ü€", "🙂", "a b"};
  /** The fields of a record that have one type and are indexed: a number, a text and a truth value. */
  private static final String[] FIELDS = {"n", "s", "t"};

  /** A field of an object. */
  private static final class Field {
    private String name;
    private Object value;

    private Field(final String name, final Object value) {
      this.name = name;
      this.value = value;
    }
  }

  private static final class JsonObject {
    private final List<Field> fields = new ArrayList<>();

    private boolean has(final String name) {
      return fields.stream().anyMatch(field -> field.name.equals(name));
    }
  }

  private static final class JsonArray {
    private final List<Object> items = new ArrayList<>();
  }

  /** What holds a value, where in it, and the path that a query takes there. */
  private record Place(Object holder, int at, String path) {
    private Object value() {
      return holder instanceof final JsonObject object
          ? object.fields.get(at).value
          : ((JsonArray) holder).items.get(at);
    }
  }

  private final Random random;
  private final SirixCompileChain chain;
  private final SirixQueryContext context;
  private final List<String> revisions = new ArrayList<>();
  private final List<String> queries = new ArrayList<>();
  private final boolean trace = Boolean.getBoolean("loss.trace");
  private JsonObject root;
  private int counted;

  private UpdateQuerySearch(final Random random, final SirixCompileChain chain, final SirixQueryContext context) {
    this.random = random;
    this.chain = chain;
    this.context = context;
  }

  public static void main(final String[] args) throws Exception {
    boolean failed = false;
    for (int i = 1; i < args.length; i++) {
      final long seed = Long.parseLong(args[i]);
      final Path directory = Files.createDirectories(Path.of(args[0], "u" + seed));
      final Random random = new Random(seed * 0x9E3779B97F4A7C15L + 3);
      final VersioningType versioning = VersioningType.valueOf(System.getProperty("loss.versioning",
          VersioningType.values()[random.nextInt(4)].name()));
      UpdateQuerySearch search = null;
      try (var store = BasicJsonDBStore.newBuilder()
                                       .location(directory)
                                       .versioningType(versioning)
                                       .buildPathSummary(random.nextInt(6) != 0)
                                       .build();
          var context = SirixQueryContext.createWithJsonStore(store);
          var chain = SirixCompileChain.createWithJsonStore(store)) {
        search = new UpdateQuerySearch(random, chain, context);
        search.live(Integer.getInteger("loss.steps", 60));
        final Database<JsonResourceSession> database = store.lookup("db").getDatabase();
        try (JsonResourceSession session = database.beginResourceSession("r")) {
          search.compare(session);
        }
        System.out.println("OK updatequeries histories=1 commits=" + search.revisions.size() + " queries="
            + search.queries.size() + " counted=" + search.counted + " | seed " + seed + ' ' + versioning);
      } catch (final Exception | AssertionError e) {
        failed = true;
        final StringWriter text = new StringWriter();
        e.printStackTrace(new PrintWriter(text));
        System.out.println("FAILED updatequeries | seed " + seed + ' ' + versioning + "\nlast queries:\n"
            + (search == null
                ? ""
                : String.join("\n", search.queries.subList(Math.max(0, search.queries.size() - 4), search.queries.size())))
            + '\n' + text);
      }
    }
    System.exit(failed
        ? 1
        : 0);
  }

  private void live(final int steps) throws Exception {
    root = new JsonObject();
    final JsonArray records = new JsonArray();
    for (int i = random.nextInt(8); i >= 0; i--) {
      records.items.add(record());
    }
    root.fields.add(new Field("rows", records));
    root.fields.add(new Field("other", value(3)));
    run("jn:store('db','r','" + print(root) + "')", false);
    revisions.add(print(root));
    for (int i = 0; i < steps; i++) {
      final int kind = random.nextInt(20);
      if (kind == 0) {
        index();
      } else if (kind < 4) {
        count();
      } else {
        update();
      }
    }
  }

  /** An index over the records, whose creation is a commit of its own. */
  private void index() throws Exception {
    final String made = switch (random.nextInt(4)) {
      case 0 -> "jn:create-cas-index($d,'xs:string','/rows/[]/s')";
      case 1 -> "jn:create-path-index($d,'/rows/[]/n')";
      case 2 -> "jn:create-name-index($d,'s')";
      default -> "jn:create-projection-index($d,'/rows/[]',('/rows/[]/n','/rows/[]/s','/rows/[]/t'),('long','string','boolean'))";
    };
    final int before = newest();
    try {
      run("let $d := " + DOCUMENT + " return {\"made\": " + made + "}", false);
    } catch (final RuntimeException e) {
      final String message = String.valueOf(e.getMessage());
      if (!message.contains("path summary") && !message.contains("already") && !message.contains("PathSummary")) {
        throw e;
      }
    }
    while (revisions.size() < newest()) {
      revisions.add(print(root));
    }
    if (newest() < before) {
      throw new AssertionError("a revision is gone");
    }
  }

  private int newest() throws Exception {
    return Integer.parseInt(run("sdb:most-recent-revision(" + DOCUMENT + ")", false));
  }

  /** Counts the records with one value of a field, and a range of numbers. */
  private void count() throws Exception {
    final List<Object> records = ((JsonArray) root.fields.get(0).value).items;
    final String field = FIELDS[random.nextInt(FIELDS.length)];
    final Object wanted = scalar(field);
    final boolean range = field.equals("n") && random.nextBoolean();
    long expected = 0;
    for (final Object record : records) {
      if (record instanceof final JsonObject object) {
        for (final Field one : object.fields) {
          if (one.name.equals(field) && one.value.getClass() != wanted.getClass()) {
            return; // Values of other types cannot be compared, and the query would say so.
          }
          if (one.name.equals(field) && (range
              ? one.value instanceof final Integer number && number > (Integer) wanted
              : wanted.equals(one.value))) {
            expected++;
          }
        }
      }
    }
    final String found = run("count(for $r in " + DOCUMENT + ".rows[] where $r." + field + (range
        ? " gt "
        : " eq ") + literal(wanted) + " return $r)", false);
    if (!String.valueOf(expected).equals(found)) {
      throw new AssertionError("counted " + found + " and not " + expected);
    }
    counted++;
  }

  /** One query with one or two changes, the second one in another field of the root. */
  private void update() throws Exception {
    final List<String> changes = new ArrayList<>();
    final int parts = random.nextInt(4) == 0
        ? 2
        : 1;
    final int first = random.nextInt(2);
    for (int i = 0; i < parts; i++) {
      changes.add(change((first + i) % 2));
    }
    run("let $d := " + DOCUMENT + " return " + (changes.size() == 1
        ? changes.getFirst()
        : changes.stream().collect(Collectors.joining(", ", "(", ")"))), true);
    revisions.add(print(root));
  }

  /** Changes the tree below one field of the root, and gives the expression that does the same. */
  private String change(final int field) {
    final List<Place> places = new ArrayList<>();
    places.add(new Place(root, field, "$d." + root.fields.get(field).name));
    for (int i = 0; i < places.size(); i++) {
      final Place place = places.get(i);
      if (place.value() instanceof final JsonObject object) {
        for (int k = 0; k < object.fields.size(); k++) {
          places.add(new Place(object, k, place.path + ".\"" + object.fields.get(k).name + '"'));
        }
      } else if (place.value() instanceof final JsonArray array) {
        for (int k = 0; k < array.items.size(); k++) {
          places.add(new Place(array, k, place.path + '[' + k + ']'));
        }
      }
    }
    for (;;) {
      final Place place = places.get(random.nextInt(places.size()));
      final Object value = place.value();
      final boolean top = place.holder == root;
      switch (random.nextInt(7)) {
        case 0 -> {
          if (top && place.at == 0) {
            continue;
          }
          final Object fresh = fresh(place);
          set(place, fresh);
          return "replace json value of " + place.path + " with " + literal(fresh);
        }
        case 1 -> {
          if (top) {
            continue;
          }
          if (place.holder instanceof final JsonObject object) {
            object.fields.remove(place.at);
          } else {
            ((JsonArray) place.holder).items.remove(place.at);
          }
          return "delete json " + place.path;
        }
        case 2 -> {
          if (top || !(place.holder instanceof final JsonObject object)) {
            continue;
          }
          final String name = name(object);
          object.fields.get(place.at).name = name;
          return "rename json " + place.path + " as \"" + name + '"';
        }
        case 3 -> {
          if (!(value instanceof final JsonObject object)) {
            continue;
          }
          final JsonObject more = new JsonObject();
          final JsonObject both = new JsonObject();
          both.fields.addAll(object.fields);
          for (int i = random.nextInt(2); i >= 0; i--) {
            final String name = name(both);
            final Field one = new Field(name, field(name));
            more.fields.add(one);
            both.fields.add(one);
          }
          object.fields.addAll(more.fields);
          return "insert json " + literal(more) + " into " + place.path;
        }
        case 4, 5 -> {
          if (!(value instanceof final JsonArray array)) {
            continue;
          }
          final Object one = item(array);
          array.items.add(one);
          return "append json " + literal(one) + " into " + place.path;
        }
        default -> {
          if (!(value instanceof final JsonArray array)) {
            continue;
          }
          final Object one = item(array);
          final int at = random.nextInt(array.items.size() + 1);
          array.items.add(at, one);
          return "insert json " + literal(one) + " into " + place.path + " at position " + at;
        }
      }
    }
  }

  private Object item(final JsonArray array) {
    return array == root.fields.getFirst().value
        ? record()
        : value(2);
  }

  private Object fresh(final Place place) {
    if (place.holder == root.fields.getFirst().value) {
      return record();
    }
    return place.holder instanceof final JsonObject object
        ? field(object.fields.get(place.at).name)
        : value(2);
  }

  private static void set(final Place place, final Object value) {
    if (place.holder instanceof final JsonObject object) {
      object.fields.get(place.at).value = value;
    } else {
      ((JsonArray) place.holder).items.set(place.at, value);
    }
  }

  /** A name that the object does not have. */
  private String name(final JsonObject object) {
    final String name = random.nextInt(3) == 0
        ? FIELDS[random.nextInt(FIELDS.length)]
        : NAMES[random.nextInt(NAMES.length)];
    return object.has(name)
        ? "f" + random.nextInt(1_000_000)
        : name;
  }

  private JsonObject record() {
    final JsonObject record = new JsonObject();
    for (final String field : FIELDS) {
      if (random.nextInt(8) != 0) {
        record.fields.add(new Field(field, scalar(field)));
      }
    }
    if (random.nextInt(4) == 0) {
      record.fields.add(new Field("o", value(2)));
    }
    return record;
  }

  private Object field(final String name) {
    return random.nextInt(6) != 0 && List.of(FIELDS).contains(name)
        ? scalar(name)
        : value(2);
  }

  private Object scalar(final String field) {
    return switch (field) {
      case "n" -> random.nextInt(20) - 5;
      case "s" -> TEXTS[random.nextInt(TEXTS.length)];
      default -> random.nextBoolean();
    };
  }

  private Object value(final int depth) {
    final int kind = random.nextInt(depth == 0
        ? 5
        : 9);
    return switch (kind) {
      case 0, 1 -> TEXTS[random.nextInt(TEXTS.length)];
      case 2 -> random.nextInt(4) == 0
          ? Integer.MAX_VALUE
          : random.nextInt(100) - 50;
      case 3 -> random.nextBoolean();
      case 4 -> Null.NULL;
      case 5, 6 -> {
        final JsonObject object = new JsonObject();
        for (int i = random.nextInt(4); i > 0; i--) {
          final String name = name(object);
          object.fields.add(new Field(name, value(depth - 1)));
        }
        yield object;
      }
      default -> {
        final JsonArray array = new JsonArray();
        for (int i = random.nextInt(4); i > 0; i--) {
          array.items.add(value(depth - 1));
        }
        yield array;
      }
    };
  }

  private enum Null {
    NULL
  }

  /** The value in a query, where the names of truth values and null are functions. */
  private static String literal(final Object value) {
    return text(value, true);
  }

  private static String print(final Object value) {
    return text(value, false);
  }

  private static String text(final Object value, final boolean query) {
    return switch (value) {
      case final JsonObject object -> object.fields.stream()
                                                   .map(field -> '"' + field.name + "\":" + text(field.value, query))
                                                   .collect(Collectors.joining(",", "{", "}"));
      case final JsonArray array -> array.items.stream()
                                               .map(item -> text(item, query))
                                               .collect(Collectors.joining(",", "[", "]"));
      case final String string -> '"' + string + '"';
      case final Boolean truth -> query
          ? truth + "()"
          : truth.toString();
      case Null.NULL -> query
          ? "jn:null()"
          : "null";
      default -> value.toString();
    };
  }

  private String run(final String query, final boolean update) throws Exception {
    queries.add(query);
    if (trace) {
      System.err.println(query);
    }
    final StringWriter text = new StringWriter();
    try (PrintWriter out = new PrintWriter(text)) {
      new Query(chain, query).serialize(context, out);
    }
    return text.toString();
  }

  private void compare(final JsonResourceSession session) throws Exception {
    if (session.getMostRecentRevisionNumber() != revisions.size()) {
      throw new AssertionError(session.getMostRecentRevisionNumber() + " revisions and not " + revisions.size());
    }
    for (int revision = 1; revision <= revisions.size(); revision++) {
      final StringWriter text = new StringWriter();
      JsonSerializer.newBuilder(session, text, revision).build().call();
      // The serializer writes some characters as escapes, the tree does not.
      final String found = ESCAPE.matcher(text.toString())
                                 .replaceAll(escape -> String.valueOf((char) Integer.parseInt(escape.group(1), 16)));
      if (!revisions.get(revision - 1).equals(found)) {
        throw new AssertionError("revision " + revision + "\n expected " + revisions.get(revision - 1) + "\n found    "
            + found);
      }
    }
  }
}
