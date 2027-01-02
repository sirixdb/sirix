/*
 * Copyright (c) 2027, SirixDB. All rights reserved.
 */
package io.sirix.losssearch;

import io.brackit.query.atomic.QNm;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.AbstractResourceSession;
import io.sirix.api.Database;
import io.sirix.api.NodeTrx;
import io.sirix.api.ResourceCreation;
import io.sirix.api.ResourceReplacement;
import io.sirix.api.ResourceSession;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.index.aggregate.DerivedIndexMaintainer;
import io.sirix.io.StorageType;
import io.sirix.page.ForcedForms;
import io.sirix.service.json.serialize.JsonSerializer;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.service.xml.shredder.XmlShredder;

import java.io.IOException;
import java.io.StringWriter;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.TreeMap;
import java.util.stream.Stream;

/**
 * Random histories of whole resources: replaced, created several at once, given up half way, removed,
 * and written to in between. {@code write <dir> <seed>} runs one below the recorder, {@code power <dir>
 * <seed>} builds states that a power loss may leave of it ({@link PowerLoss}), {@code both} runs it
 * alone. {@code -Dloss.json=false} makes the resources XML, {@code -Dloss.rows} sets the form of their pages
 * ({@link PageForms}). What a call did has to be there once it returned. Of a call in which the power failed all or
 * nothing has to be there (TXN-405, TXN-407), no internal resource may be left, and a writer goes on.
 */
public final class ResourceLossSearch {
  private static final String[] NAMES = {"a", "b", "c", "d e", "\u00e4"};
  private static final boolean JSON = Boolean.parseBoolean(System.getProperty("loss.json", "true"));
  private static final int STEPS = Integer.getInteger("loss.steps", 12);

  /** The revisions of each resource, as their texts. */
  private final Map<String, List<List<String>>> model = new TreeMap<>();
  private final Path store;
  private final Random random;
  private int planned;
  private int replaced;
  private int created;
  private int removed;
  private int givenUp;
  /** Companions seen without their resource: a power loss in a removal leaves one, and nothing looks at it. */
  private int alone;

  private ResourceLossSearch(final Path store, final long seed) {
    this.store = store;
    random = new Random(seed);
  }

  /**
   * Runs the histories; a difference ends the process with 1 after all of them.
   *
   * @param args what to do, the directory and the seeds
   */
  public static void main(final String[] args) throws IOException {
    boolean failed = false;
    final Path directory = Path.of(args[1]);
    for (int i = 2; i < args.length; i++) {
      final long seed = Long.parseLong(args[i]);
      final Path store = directory.resolve("s" + seed);
      try (ForcedForms _ = PageForms.of(seed).force(seed)) {
        final String counts;
        if (args[0].equals("power")) {
          counts = power(directory, store, seed);
        } else {
          LossSearch.delete(store);
          Files.createDirectories(store);
          final DatabaseConfiguration database = new DatabaseConfiguration(store.resolve("db"));
          if (JSON) {
            Databases.createJsonDatabase(database);
          } else {
            Databases.createXmlDatabase(database);
          }
          Files.createFile(store.resolve("created"));
          final ResourceLossSearch search = new ResourceLossSearch(store, seed);
          search.live(STEPS);
          counts = search.counts();
        }
        System.out.println("OK resources " + args[0] + ' ' + seed + ' ' + counts);
      } catch (final Exception | Error failure) {
        failed = true;
        System.out.println("FAILED resources " + args[0] + ' ' + seed);
        failure.printStackTrace(System.out);
      }
    }
    System.exit(failed
        ? 1
        : 0);
  }

  private String counts() {
    return "replaced=" + replaced + " created=" + created + " removed=" + removed + " givenUp=" + givenUp + " steps="
        + planned;
  }

  private static String power(final Path directory, final Path store, final long seed) throws IOException {
    final PowerLoss losses = new PowerLoss(directory, Path.of(System.getProperty("loss.log")), null);
    final int states = Integer.getInteger("loss.states", 40);
    int before = 0;
    int between = 0;
    int alone = 0;
    for (int state = Math.max(0, Integer.getInteger("loss.state", 0)); state < states; state++) {
      final Random random = new Random(seed * 1_000_003 + state);
      if (state % 3 == 0) {
        losses.loseAfterACall(random, "d");
      } else {
        losses.lose(random);
      }
      Databases.clearGlobalCaches();
      try {
        final ResourceLossSearch search = new ResourceLossSearch(store, random.nextLong());
        if (search.settle()) {
          between++;
        } else {
          before++;
        }
        search.live(5);
        alone += search.alone > 0
            ? 1
            : 0;
      } catch (final Exception | Error failure) {
        throw new IllegalStateException("state " + state + ' ' + losses.last, failure);
      }
      if (Integer.getInteger("loss.state") != null) {
        break;
      }
    }
    return "states=" + states + " afterACall=" + before + " inACall=" + between + " companionAlone=" + alone;
  }

  /** Finds out which of the two possible states is there, and whether the power failed in a call. */
  private boolean settle() throws IOException {
    while (Files.exists(store.resolve("p" + (planned + 1) + ".model"))) {
      planned++;
    }
    final boolean done = planned == 0 || Files.exists(store.resolve("d" + planned + ".model"));
    final Map<String, List<List<String>>> after = read(planned);
    final Map<String, List<List<String>>> found = new TreeMap<>();
    try (Database<?> database = open()) {
      found.putAll(stored(database));
    }
    if (!found.equals(after) && (done || !found.equals(read(planned - 1)))) {
      throw new IllegalStateException((done
          ? "after call "
          : "in call ") + planned + ' ' + Files.readString(store.resolve("p" + planned + ".model")).lines().findFirst()
          + " there is " + shape(found) + " instead of " + shape(after) + (done
              ? ""
              : " or " + shape(read(planned - 1))));
    }
    model.putAll(found);
    return !done;
  }

  private static String shape(final Map<String, List<List<String>>> resources) {
    final StringBuilder shape = new StringBuilder("{");
    resources.forEach((name, revisions) -> {
      shape.append(name).append(':');
      revisions.forEach(revision -> shape.append(' ').append(revision.size()).append('/')
          .append(Integer.toHexString(revision.hashCode())));
      shape.append("; ");
    });
    return shape.append('}').toString();
  }

  /** What a call is about to make of the store; the recorder takes this file as written at once. */
  private void plan(final String call, final Map<String, List<List<String>>> next) throws IOException {
    final StringBuilder text = new StringBuilder(call).append('\n');
    next.forEach((name, revisions) -> {
      text.append("R ").append(name).append('\n');
      revisions.forEach(revision -> text.append("V ").append(String.join("\t", revision)).append('\n'));
    });
    planned++;
    Files.writeString(store.resolve("p" + planned + ".model"), text);
  }

  private void done() throws IOException {
    Files.createFile(store.resolve("d" + planned + ".model"));
  }

  private Map<String, List<List<String>>> read(final int number) throws IOException {
    final Map<String, List<List<String>>> resources = new TreeMap<>();
    if (number > 0) {
      List<List<String>> revisions = null;
      for (final String line : Files.readString(store.resolve("p" + number + ".model")).lines().skip(1).toList()) {
        if (line.startsWith("R ")) {
          revisions = new ArrayList<>();
          resources.put(line.substring(2), revisions);
        } else {
          revisions.add(List.of(line.substring(2).split("\t")));
        }
      }
    }
    return resources;
  }

  private Database<?> open() {
    final Path path = store.resolve("db");
    return JSON
        ? Databases.openJsonDatabase(path)
        : Databases.openXmlDatabase(path);
  }

  /** The items of a revision of a JSON resource, newest first. */
  private static List<String> items(final JsonResourceSession session, final int revision) {
    final StringWriter out = new StringWriter();
    new JsonSerializer.Builder(session, out, revision).build().call();
    final String text = out.toString();
    return List.of(text.substring(1, text.length() - 1).split(",(?=[\"{\\d])(?!\"hi\")"));
  }

  /** The same of an XML resource, whose root has an element for each. */
  private static List<String> items(final XmlResourceSession session, final int revision) {
    final List<String> items = new ArrayList<>();
    try (XmlNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx(revision)) {
      reader.moveToFirstChild();
      for (boolean more = reader.moveToFirstChild(); more; more = reader.moveToRightSibling()) {
        reader.moveToFirstChild();
        items.add(reader.getValue());
        reader.moveToParent();
      }
    }
    return items;
  }

  /** Every revision of every resource, and nothing that only the store may see. */
  private Map<String, List<List<String>>> stored(final Database<?> database) throws IOException {
    final Map<String, List<List<String>>> resources = new TreeMap<>();
    for (final Path path : database.listResources()) {
      final String name = path.getFileName().toString();
      final List<List<String>> revisions = new ArrayList<>();
      try (ResourceSession<?, ?> session = database.beginResourceSession(name)) {
        final int last = session.getMostRecentRevisionNumber();
        for (int revision = 1; revision <= last; revision++) {
          revisions.add(session instanceof final XmlResourceSession xml
              ? items(xml, revision)
              : items((JsonResourceSession) session, revision));
        }
      }
      resources.put(name, revisions);
    }
    try (Stream<Path> directories = Files.list(store.resolve("db").resolve("resources"))) {
      for (final Path directory : directories.toList()) {
        final String name = directory.getFileName().toString();
        if (resources.containsKey(name)) {
          continue;
        }
        final String source = name.endsWith(DerivedIndexMaintainer.SUFFIX)
            ? name.substring(0, name.length() - DerivedIndexMaintainer.SUFFIX.length())
            : "";
        if (source.isEmpty() || source.startsWith("$")) {
          throw new IllegalStateException("left behind: " + name);
        }
        if (!resources.containsKey(source)) {
          alone++;
        }
      }
    }
    return resources;
  }

  private void live(final int steps) throws IOException {
    Database<?> database = open();
    try {
      for (int step = 0; step < steps; step++) {
        step(database);
        if (random.nextInt(3) == 0) {
          check(database);
        }
        if (random.nextInt(4) == 0) {
          database.close();
          Databases.clearGlobalCaches();
          database = open();
        }
      }
      check(database);
    } finally {
      database.close();
    }
  }

  private void check(final Database<?> database) throws IOException {
    final Map<String, List<List<String>>> found = stored(database);
    if (!found.equals(model)) {
      throw new IllegalStateException("there is " + shape(found) + " instead of " + shape(model));
    }
  }

  private void step(final Database<?> database) throws IOException {
    final Map<String, List<List<String>>> next = new TreeMap<>(model);
    final String some = model.isEmpty()
        ? null
        : List.copyOf(model.keySet()).get(random.nextInt(model.size()));
    final int what = random.nextInt(10);
    if (some != null && what < 4) {
      final List<List<String>> content = content();
      final boolean publish = random.nextInt(5) > 0;
      if (publish) {
        next.put(some, content);
      }
      plan("replace " + some + ' ' + publish, next);
      try (ResourceReplacement replacement = database.beginResourceReplacement(some)) {
        write(database, replacement.stagedResourceName(), content, true);
        if (publish) {
          replacement.publish();
          replaced++;
        } else {
          givenUp++;
        }
      }
    } else if (what < 8 && model.size() < NAMES.length) {
      final Map<String, List<List<String>>> fresh = new TreeMap<>();
      for (int i = 1 + random.nextInt(3); i > 0; i--) {
        final String name = NAMES[random.nextInt(NAMES.length)];
        if (!model.containsKey(name)) {
          fresh.put(name, content());
        }
      }
      final boolean publish = random.nextInt(5) > 0;
      if (publish) {
        next.putAll(fresh);
      }
      plan("create " + fresh.keySet() + ' ' + publish, next);
      try (ResourceCreation creation = database.beginResourceCreation()) {
        for (final Map.Entry<String, List<List<String>>> resource : fresh.entrySet()) {
          final boolean companion = JSON && random.nextBoolean();
          write(database, creation.stage(resource.getKey(), name -> configuration(name, companion)), resource.getValue(),
              false);
        }
        if (publish && !fresh.isEmpty()) {
          creation.publish();
          created += fresh.size();
        } else {
          givenUp++;
        }
      }
    } else if (some != null && what == 8) {
      next.remove(some);
      plan("remove " + some, next);
      database.removeResource(some);
      removed++;
    } else if (some != null) {
      final List<String> revision = new ArrayList<>(model.get(some).getLast());
      final int number = random.nextInt(1_000);
      revision.addFirst(Integer.toString(number));
      final List<List<String>> revisions = new ArrayList<>(model.get(some));
      revisions.add(revision);
      next.put(some, revisions);
      plan("write " + some, next);
      try (ResourceSession<?, ?> session = database.beginResourceSession(some); NodeTrx writer = session.beginNodeTrx()) {
        insert(writer, number);
      }
    } else {
      return;
    }
    done();
    model.clear();
    model.putAll(next);
  }

  private static ResourceConfiguration configuration(final String name, final boolean companion) {
    final ResourceConfiguration.Builder builder =
        ResourceConfiguration.newBuilder(name).storageType(StorageType.FILE_CHANNEL);
    return companion
        ? builder.validTimePaths("lo", "hi").build()
        : builder.build();
  }

  private void write(final Database<?> database, final String name, final List<List<String>> content,
      final boolean create) {
    if (create) {
      database.createResource(configuration(name, JSON && random.nextBoolean()));
    }
    try (ResourceSession<?, ?> session = database.beginResourceSession(name)) {
      try (NodeTrx writer = session.beginNodeTrx()) {
        if (writer instanceof final XmlNodeTrx xml) {
          xml.insertSubtreeAsFirstChild(
              XmlShredder.createStringReader("<r><v>" + String.join("</v><v>", content.getFirst()) + "</v></r>"));
        } else {
          ((JsonNodeTrx) writer).insertSubtreeAsFirstChild(
              JsonShredder.createStringReader('[' + String.join(",", content.getFirst()) + ']'));
        }
        for (int revision = 1; revision < content.size(); revision++) {
          insert(writer, Integer.parseInt(content.get(revision).getFirst()));
        }
      }
      if (session.getResourceConfig().getValidTimeConfig() != null && random.nextBoolean()) {
        ((AbstractResourceSession<?, ?>) session).enableDerivedIndexes();
      }
    }
  }

  private static void insert(final NodeTrx writer, final int number) {
    if (writer instanceof final XmlNodeTrx xml) {
      xml.moveToDocumentRoot();
      xml.moveToFirstChild();
      xml.insertElementAsFirstChild(new QNm("v"));
      xml.insertTextAsFirstChild(Integer.toString(number));
    } else {
      final JsonNodeTrx json = (JsonNodeTrx) writer;
      json.moveToDocumentRoot();
      json.moveToFirstChild();
      json.insertNumberValueAsFirstChild(number);
    }
    writer.commit();
  }

  private List<List<String>> content() {
    final List<String> first = new ArrayList<>();
    final int count = 1 + random.nextInt(random.nextInt(4) == 0
        ? 3_000
        : 40);
    for (int i = 0; i < count; i++) {
      first.add(switch (random.nextInt(3)) {
        case 0 -> Integer.toString(random.nextInt(100_000));
        case 1 -> "\"s" + random.nextInt(100_000) + '"';
        default -> "{\"lo\":\"20" + (10 + random.nextInt(10)) + "-01-01T00:00:00Z\",\"hi\":\"20" + (20 + random.nextInt(10))
            + "-01-01T00:00:00Z\"}";
      });
    }
    final List<List<String>> revisions = new ArrayList<>();
    revisions.add(first);
    for (int i = random.nextInt(3); i > 0; i--) {
      final List<String> revision = new ArrayList<>(revisions.getLast());
      revision.addFirst(Integer.toString(random.nextInt(1_000)));
      revisions.add(revision);
    }
    return revisions;
  }
}
