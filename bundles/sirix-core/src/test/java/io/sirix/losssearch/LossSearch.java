/*
 * Copyright (c) 2027, SirixDB. All rights reserved.
 */
package io.sirix.losssearch;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.api.Database;
import io.sirix.api.NodeCursor;
import io.sirix.api.NodeReadOnlyTrx;
import io.sirix.api.NodeTrx;
import io.sirix.api.ResourceSession;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.io.StorageType;
import io.sirix.losssearch.Model.In;
import io.sirix.losssearch.Model.Revision;

import java.io.BufferedInputStream;
import java.io.DataInputStream;
import java.io.IOException;
import java.io.PrintWriter;
import java.io.StringWriter;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.BitSet;
import java.util.List;
import java.util.Random;
import java.util.stream.Stream;

/**
 * The search for lost or wrong data. {@code write <dir> <seed>...} lives through the histories of the
 * seeds, {@code verify <dir> <seed>...} reads them in another process, {@code both <dir> <seed>...}
 * does both in one, {@code shrink <dir> <seed>} looks for the steps a failure needs. See
 * {@code LOSS-SEARCH.md}.
 */
public final class LossSearch {

  /** The steps to take, for a shortened history. */
  private static final BitSet KEEP = keep(System.getProperty("loss.keep"));
  private static final int FIRST_STEP = Integer.getInteger("loss.first", 0);

  private LossSearch() {}

  /** Runs a command line as the class comment says. */
  public static void main(final String[] args) throws IOException {
    final Path directory = Path.of(args[1]);
    boolean failed = false;
    for (int i = 2; i < args.length; i++) {
      final Scenario plan = new Scenario(Long.parseLong(args[i]));
      final Path store = directory.resolve("s" + plan.seed);
      if (args[0].equals("shrink")) {
        shrink(plan, store);
        continue;
      }
      if (args[0].equals("verify") && !Files.exists(store.resolve("written"))) {
        continue;
      }
      final long start = System.nanoTime();
      try {
        final String counts;
        if (args[0].equals("verify")) {
          counts = verify(plan, store);
          delete(store);
        } else {
          delete(store);
          counts = run(plan, store, KEEP, args[0].equals("both") || plan.storage == StorageType.IN_MEMORY);
        }
        System.out.println("OK " + args[0] + ' ' + counts + " ms=" + (System.nanoTime() - start) / 1_000_000 + " | "
            + plan);
      } catch (final Throwable e) {
        failed = true;
        final StringWriter trace = new StringWriter();
        e.printStackTrace(new PrintWriter(trace));
        System.out.println("FAILED " + args[0] + " | " + plan + "\n" + trace);
        delete(store);
      }
    }
    System.exit(failed
        ? 1
        : 0);
  }

  private static BitSet keep(final String text) {
    if (text == null) {
      return null;
    }
    final BitSet keep = new BitSet();
    for (final String part : text.split(",")) {
      final int dash = part.indexOf('-');
      if (dash < 0) {
        keep.set(Integer.parseInt(part));
      } else {
        keep.set(Integer.parseInt(part.substring(0, dash)), Integer.parseInt(part.substring(dash + 1)) + 1);
      }
    }
    return keep;
  }

  static void delete(final Path directory) {
    if (!Files.exists(directory)) {
      return;
    }
    try (Stream<Path> paths = Files.walk(directory)) {
      for (final Path path : paths.sorted((a, b) -> b.compareTo(a)).toList()) {
        Files.deleteIfExists(path);
      }
    } catch (final IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  private static Random random(final Scenario plan, final long step) {
    long mixed = plan.seed * 1_000_003L + step * 0x9E3779B97F4A7C15L + 7;
    mixed = (mixed ^ mixed >>> 30) * 0xBF58476D1CE4E5B9L;
    mixed = (mixed ^ mixed >>> 27) * 0x94D049BB133111EBL;
    return new Random(mixed ^ mixed >>> 31);
  }

  // --------------------------------------------------------------------------------- one history

  private static Database<?> database(final Scenario plan, final Path store) {
    final Path path = store.resolve("db");
    return plan.json
        ? Databases.openJsonDatabase(path)
        : Databases.openXmlDatabase(path);
  }

  private static String run(final Scenario plan, final Path store, final BitSet keep, final boolean verify)
      throws IOException {
    Files.createDirectories(store);
    final Path path = store.resolve("db");
    if (plan.json) {
      Databases.createJsonDatabase(new DatabaseConfiguration(path));
    } else {
      Databases.createXmlDatabase(new DatabaseConfiguration(path));
    }
    final List<Story<?, ?>> stories = new ArrayList<>();
    Database<?> database = database(plan, store);
    String counts = null;
    try {
      for (int i = 0; i < plan.resources; i++) {
        final String name = "r" + i;
        database.createResource(plan.settings(name));
        stories.add(story(plan, store, name, new Model()));
        stories.getLast().open(database);
      }
      for (int step = FIRST_STEP; step < FIRST_STEP + plan.steps; step++) {
        if (keep != null && !keep.get(step - FIRST_STEP)) {
          continue;
        }
        final Random random = random(plan, step);
        if (Story.TRACE) {
          System.out.print("step " + step + ": ");
        }
        if (random.nextInt(150) == 0 && plan.storage != StorageType.IN_MEMORY) {
          Story.trace("reopen the database");
          stories.forEach(Story::close);
          database.close();
          if (random.nextBoolean()) {
            Databases.clearGlobalCaches();
          }
          database = database(plan, store);
          for (final Story<?, ?> story : stories) {
            story.open(database);
          }
          continue;
        }
        stories.get(random.nextInt(stories.size())).step(random);
      }
      long commits = 0;
      long edits = 0;
      long readings = 0;
      for (final Story<?, ?> story : stories) {
        story.commit(random(plan, -1));
        commits += story.commits;
        edits += story.edits;
        readings += story.readings;
      }
      counts = "histories=1 resources=" + stories.size() + " commits=" + commits + " edits=" + edits + " midReads="
          + readings;
      if (plan.storage == StorageType.IN_MEMORY) {
        for (final Story<?, ?> story : stories) {
          counts += ' ' + everything(story.session, story.model, plan.seed);
        }
      }
    } finally {
      boolean done = counts != null;
      for (final Story<?, ?> story : stories) {
        try {
          story.close();
        } catch (final RuntimeException e) {
          if (done) {
            throw e;
          }
        }
        story.finish();
      }
      database.close();
    }
    if (plan.storage == StorageType.IN_MEMORY) {
      delete(store);
    } else if (verify) {
      counts += ' ' + verify(plan, store);
      delete(store);
    } else {
      Files.createFile(store.resolve("written"));
    }
    return counts;
  }

  private static Story<?, ?> story(final Scenario plan, final Path store, final String name, final Model model)
      throws IOException {
    final var file = Files.newOutputStream(store.resolve(name + ".model"));
    return plan.json
        ? new JsonStory(plan, name, file, model)
        : new XmlStory(plan, name, file, model);
  }

  static In model(final Path store, final String name) throws IOException {
    try (DataInputStream in =
        new DataInputStream(new BufferedInputStream(Files.newInputStream(store.resolve(name + ".model")), 1 << 16))) {
      return new In(in).read();
    }
  }

  private static String verify(final Scenario plan, final Path store) throws IOException {
    Databases.clearGlobalCaches();
    final StringBuilder counts = new StringBuilder();
    try (Database<?> database = database(plan, store)) {
      for (int i = 0; i < plan.resources; i++) {
        final In in = model(store, "r" + i);
        final Revision pending = in.pending;
        if (pending != null) {
          throw new IllegalStateException("the model ends in the middle of revision " + pending.number());
        }
        if (plan.json) {
          try (JsonResourceSession session = (JsonResourceSession) database.beginResourceSession("r" + i)) {
            counts.append(everything(session, in.model, plan.seed)).append(' ');
          }
        } else {
          try (XmlResourceSession session = (XmlResourceSession) database.beginResourceSession("r" + i)) {
            counts.append(everything(session, in.model, plan.seed)).append(' ');
          }
        }
      }
    }
    return counts.toString().strip();
  }

  static <R extends NodeReadOnlyTrx & NodeCursor, W extends NodeTrx & NodeCursor> String everything(
      final ResourceSession<R, W> session, final Model model, final long seed) {
    final Checker<R, W> checker = new Checker<>(session, model, seed);
    checker.everything();
    return "revisions=" + checker.comparedRevisions + " records=" + checker.comparedRecords + " indexes="
        + checker.comparedIndexes + " diffs=" + checker.comparedDiffs + " projections=" + checker.servedProjections
        + " stale=" + checker.staleProjections;
  }

  // ------------------------------------------------------------------------------------ shrinking

  /** What kind of failure this is: the first line without its numbers, and where it was thrown. */
  private static String failure(final Scenario plan, final Path store, final BitSet keep) {
    try {
      delete(store);
      run(plan, store, keep, true);
      return null;
    } catch (final Throwable e) {
      Throwable root = e;
      while (root.getCause() != null) {
        root = root.getCause();
      }
      final String text = String.valueOf(root.getMessage()).replaceAll("[0-9]+", "#");
      return root.getClass().getSimpleName() + ' ' + text.substring(0, Math.min(40, text.length())) + ' ' + (e.getStackTrace().length > 0
          ? e.getStackTrace()[0].getMethodName()
          : "");
    } finally {
      delete(store);
    }
  }

  private static void shrink(final Scenario plan, final Path store) {
    BitSet keep = new BitSet();
    if (KEEP == null) {
      keep.set(0, plan.steps);
    } else {
      keep = (BitSet) KEEP.clone();
    }
    final String wanted = failure(plan, store, keep);
    System.out.println(plan + "\nfailure: " + wanted);
    if (wanted == null) {
      return;
    }
    final long end = System.nanoTime() + Long.getLong("loss.shrinkSeconds", 150) * 1_000_000_000L;
    // The shortest beginning that fails, then parts of it.
    for (int fails = keep.length(), holds = 0; fails - holds > 1 && System.nanoTime() < end;) {
      final int middle = (fails + holds) / 2;
      final BitSet trial = (BitSet) keep.clone();
      trial.clear(middle, trial.length());
      if (trial.cardinality() > 0 && wanted.equals(failure(plan, store, trial))) {
        keep = trial;
        fails = middle;
      } else {
        holds = middle;
      }
    }
    System.out.println("beginning: " + keep.cardinality() + " steps");
    for (int part = Math.max(1, keep.cardinality() / 2); part > 0 && System.nanoTime() < end;) {
      boolean less = false;
      for (int from = keep.length(); from > 0 && System.nanoTime() < end;) {
        final BitSet trial = (BitSet) keep.clone();
        int dropped = 0;
        while (from > 0 && dropped < part) {
          from = trial.previousSetBit(from - 1);
          if (from < 0) {
            break;
          }
          trial.clear(from);
          dropped++;
        }
        if (dropped > 0 && wanted.equals(failure(plan, store, trial))) {
          keep = trial;
          less = true;
        }
      }
      System.out.println("with parts of " + part + ": " + keep.cardinality() + " steps");
      if (part == 1 && !less) {
        break;
      }
      part = Math.max(1, part / 2);
    }
    System.out.println("-Dloss.keep=" + keep.toString().replaceAll("[{} ]", ""));
  }
}
