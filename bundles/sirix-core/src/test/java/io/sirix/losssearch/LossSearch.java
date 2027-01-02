/*
 * Copyright (c) 2027, SirixDB. All rights reserved.
 */
package io.sirix.losssearch;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.trx.page.StorageEpochTestSupport;
import io.sirix.api.Database;
import io.sirix.api.NodeCursor;
import io.sirix.api.NodeReadOnlyTrx;
import io.sirix.api.NodeTrx;
import io.sirix.api.ResourceSession;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.backup.BackupManager;
import io.sirix.cache.FrameSlotAllocator;
import io.sirix.io.StorageType;
import io.sirix.losssearch.Model.In;
import io.sirix.losssearch.Model.Revision;
import io.sirix.transfer.HistoryExport;
import io.sirix.transfer.HistoryImport;

import java.io.BufferedInputStream;
import java.io.DataInputStream;
import java.io.IOException;
import java.io.PrintWriter;
import java.io.StringWriter;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.BitSet;
import java.util.List;
import java.util.Random;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;

/**
 * The search for lost or wrong data. {@code write <dir> <seed>...} lives through the histories of the
 * seeds, {@code live <dir> <seed>} lives one life of a writer that may be killed and that goes on where
 * the one before was interrupted, {@code settle <dir> <seed>} checks what is left of it, {@code power
 * <dir> <seed>} checks what power losses leave, {@code lose <dir> <seed>} leaves one such state, from which
 * a recorded writer can go on and lose the power again ({@code -Dloss.base}), {@code moved <dir> <seed>...} takes the
 * finished store through a backup and, for JSON, through an export, compares the new one and goes on writing in it, {@code beside <dir> <seed>…} runs
 * {@code -Dloss.threads} histories at a time in one process, {@code flip
 * <dir> <seed>} turns single bits of a finished store, {@code verify <dir> <seed>...} reads them in another process, {@code both <dir> <seed>...}
 * does both in one, {@code shrink <dir> <seed>} looks for the steps a failure needs. With
 * {@code -Dloss.flush} plain transactions flush like imports, and with {@code -Dloss.pin} a flush leaves
 * the pages of long values in the log. See {@code LOSS-SEARCH.md}.
 */
public final class LossSearch {

  /** The steps to take, for a shortened history. */
  private static final BitSet KEEP = keep(System.getProperty("loss.keep"));
  private static final int FIRST_STEP = Integer.getInteger("loss.first", 0);

  private LossSearch() {}

  /** A store that is opened next has to be read from its files, unless other histories run beside it. */
  private static void clearCaches() {
    if (Scenario.THREADS == 1) {
      Databases.clearGlobalCaches();
    }
  }

  /** Whole histories beside each other, each in a database of its own. */
  private static boolean beside(final Path directory, final List<Long> seeds) {
    final ConcurrentLinkedQueue<Long> waiting = new ConcurrentLinkedQueue<>(seeds);
    final AtomicBoolean failed = new AtomicBoolean();
    final List<Thread> threads = new ArrayList<>();
    for (int i = 0; i < Scenario.THREADS; i++) {
      threads.add(Thread.ofPlatform().name("history-" + i).start(() -> {
        for (Long seed = waiting.poll(); seed != null; seed = waiting.poll()) {
          final Scenario plan = new Scenario(seed);
          final Path store = directory.resolve("s" + seed);
          final long start = System.nanoTime();
          try {
            delete(store);
            final String counts = run(plan, store, null, true);
            System.out.println("OK beside " + counts + " ms=" + (System.nanoTime() - start) / 1_000_000 + " | " + plan);
          } catch (final Throwable e) {
            failed.set(true);
            final StringWriter trace = new StringWriter();
            e.printStackTrace(new PrintWriter(trace));
            System.out.println("FAILED beside | " + plan + '\n' + trace);
          }
        }
      }));
    }
    for (final Thread thread : threads) {
      try {
        thread.join();
      } catch (final InterruptedException e) {
        Thread.currentThread().interrupt();
      }
    }
    return failed.get();
  }

  /**
   * Whether memory of a page is overwritten once the page is given back. A record that is read after that
   * is then wrong every time, and not only when another page took the memory. Every second seed runs so.
   */
  private static boolean overwriteReleased(final long seed) {
    final String wanted = System.getProperty("loss.overwrite");
    return wanted == null
        ? (seed & 1) == 0
        : Boolean.parseBoolean(wanted);
  }

  /** Runs a command line as the class comment says. */
  public static void main(final String[] args) throws IOException {
    final Path directory = Path.of(args[1]);
    if (Boolean.getBoolean("loss.flush")) {
      // Plain transactions write out in the background as soon as an import does.
      StorageEpochTestSupport.setPlainTransactionBound(StorageEpochTestSupport.IMPORT_BOUND);
    }
    if (Boolean.getBoolean("loss.pin")) {
      // A flush leaves the pages of long values in the log, and the transaction goes on with them.
      StorageEpochTestSupport.setLongValuesAheadOfTheCommit(false);
    }
    if (args[0].equals("beside")) {
      final List<Long> seeds = Arrays.stream(args).skip(2).map(Long::valueOf).toList();
      System.exit(beside(directory, seeds)
          ? 1
          : 0);
    }
    boolean failed = false;
    for (int i = 2; i < args.length; i++) {
      final Scenario plan = new Scenario(Long.parseLong(args[i]));
      FrameSlotAllocator.setPoisonOnReleaseForTesting(overwriteReleased(plan.seed));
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
        if (args[0].equals("live")) {
          counts = live(plan, store);
        } else if (args[0].equals("lose")) {
          // One state is left behind, for a writer that goes on and loses the power once more.
          final String base = System.getProperty("loss.base");
          final PowerLoss losses = new PowerLoss(directory, Path.of(System.getProperty("loss.log")), base == null
              ? null
              : Path.of(base));
          losses.lose(random(plan, 2_000_000_000L + Integer.getInteger("loss.state", 0)));
          counts = losses.last;
        } else if (args[0].equals("power")) {
          counts = power(plan, directory, store);
        } else if (args[0].equals("flip")) {
          delete(store);
          counts = run(plan, store, KEEP, false) + ' ' + verify(plan, store) + ' '
              + new BitFlips(store.resolve("db")).run(Integer.getInteger("loss.flips", 40), random(plan, -7),
                  () -> verify(plan, store));
          delete(store);
        } else if (args[0].equals("moved")) {
          counts = moved(plan, directory, store);
        } else if (args[0].equals("settle")) {
          final StringBuilder found = new StringBuilder();
          settle(plan, store, found);
          counts = found.toString().strip();
        } else if (args[0].equals("verify")) {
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
        if (!List.of("live", "settle", "power", "lose").contains(args[0])) {
          delete(store);
        }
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

  /** All steps of all resources, each resource in a thread of its own. */
  private static void apart(final Scenario plan, final List<Story<?, ?>> stories, final BitSet keep) {
    final AtomicReference<Throwable> failure = new AtomicReference<>();
    final List<Thread> threads = new ArrayList<>();
    for (int i = 0; i < stories.size(); i++) {
      final Story<?, ?> story = stories.get(i);
      final long salt = (i + 1) * 10_000_000_000L;
      threads.add(Thread.ofPlatform().name("writer-" + i).start(() -> {
        try {
          for (int step = FIRST_STEP; step < FIRST_STEP + plan.steps && failure.get() == null; step++) {
            if (keep == null || keep.get(step - FIRST_STEP)) {
              story.step(random(plan, salt + step));
            }
          }
        } catch (final Throwable e) {
          failure.compareAndSet(null, e);
        }
      }));
    }
    for (final Thread thread : threads) {
      try {
        thread.join();
      } catch (final InterruptedException e) {
        Thread.currentThread().interrupt();
      }
    }
    if (failure.get() != null) {
      throw new IllegalStateException("a writer beside another one failed", failure.get());
    }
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
    Readers readers = null;
    final Copies copies = Copies.RATE > 0 && !Scenario.APART && plan.storage != StorageType.IN_MEMORY
        ? new Copies(store, plan.resources)
        : null;
    try {
      if (copies != null) {
        // A backup copies these first and waits after each, so that the others change before their turn.
        for (int i = 0; i < 3; i++) {
          database.createResource(plan.settings("a" + i, store.resolve("db")));
        }
      }
      for (int i = 0; i < plan.resources; i++) {
        final String name = "r" + i;
        database.createResource(plan.settings(name, store.resolve("db")));
        stories.add(story(plan, store, name, new Model()));
        stories.getLast().open(database);
      }
      if (Scenario.READERS > 0) {
        readers = new Readers(stories, plan.seed);
      }
      if (Scenario.APART) {
        apart(plan, stories, keep);
      }
      for (int step = FIRST_STEP; step < FIRST_STEP + plan.steps && !Scenario.APART; step++) {
        if (keep != null && !keep.get(step - FIRST_STEP)) {
          continue;
        }
        final Random random = random(plan, step);
        if (Story.TRACE) {
          System.out.print("step " + step + ": ");
        }
        if (readers != null) {
          readers.publish();
        }
        if (copies != null && readers == null && random.nextInt(Copies.RATE) == 0) {
          Story.trace("backup");
          stories.forEach(Story::close);
          copies.start(random);
          for (final Story<?, ?> story : stories) {
            story.copies = copies;
            story.open(database);
          }
          continue;
        }
        if (random.nextInt(150) == 0 && readers == null && plan.storage != StorageType.IN_MEMORY) {
          Story.trace("reopen the database");
          stories.forEach(Story::close);
          database.close();
          if (random.nextBoolean() && (copies == null || !copies.running())) {
            clearCaches();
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
      long bulks = 0;
      for (final Story<?, ?> story : stories) {
        story.commit(random(plan, -1));
        commits += story.commits;
        edits += story.edits;
        readings += story.readings;
        bulks += story.bulks;
      }
      if (readers != null) {
        readings += readers.stop();
      }
      counts = "histories=1 resources=" + stories.size() + " commits=" + commits + " edits=" + edits + " midReads="
          + readings + " bulkImports=" + bulks;
      if (plan.storage == StorageType.IN_MEMORY) {
        for (final Story<?, ?> story : stories) {
          counts += ' ' + everything(story.session, story.model, plan.seed);
        }
      }
    } finally {
      boolean done = counts != null;
      if (readers != null && !done) {
        readers.abandon();
      }
      if (copies != null) {
        try {
          copies.await();
        } catch (final RuntimeException e) {
          if (done) {
            throw e;
          }
        }
      }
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
    if (copies != null) {
      counts += checked(plan, copies.restored());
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
    clearCaches();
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
        + checker.comparedIndexes + " diffs=" + checker.comparedDiffs + " recorded=" + checker.comparedRecordedDiffs + " recordedRefused="
        + checker.refusedRecords + " travels=" + checker.comparedTravels + " columnsStored="
        + checker.columns.stored + " symbolColumns=" + checker.columns.withSymbols + " compressedTexts="
        + checker.columns.compressed + " columns=" + checker.columns.built + " columnValues=" + checker.columns.values
        + " xmlTexts="
        + checker.xmlText.texts + " xmlWithoutText=" + checker.xmlText.without + " projections="
        + checker.projections.served + " splitProjections=" + checker.projections.split + " stale="
        + checker.projections.stale + " cells=" + checker.projections.cells + " segmentCells="
        + checker.projections.segmentCells + " sortedViews=" + checker.projections.sortedViews + " sortedRows="
        + checker.projections.sortedRows + " withoutView=" + checker.projections.withoutView;
  }

  // -------------------------------------------------------------------------- interrupted writing

  /**
   * Opens a store whose writer was interrupted, decides for each resource whether the commit that had
   * not returned is there, and compares everything. TXN-303: that commit is there completely or not at
   * all; each one that had returned is there.
   */
  static List<Model> settle(final Scenario plan, final Path store, final StringBuilder counts) throws IOException {
    final List<Model> models = new ArrayList<>();
    try (Database<?> database = database(plan, store)) {
      for (int i = 0; i < plan.resources; i++) {
        final In in = model(store, "r" + i);
        final Model model = in.model;
        if (plan.json) {
          try (JsonResourceSession session = (JsonResourceSession) database.beginResourceSession("r" + i)) {
            settle(in, session.getMostRecentRevisionNumber(), counts);
            counts.append(everything(session, model, plan.seed)).append(' ');
          }
        } else {
          try (XmlResourceSession session = (XmlResourceSession) database.beginResourceSession("r" + i)) {
            settle(in, session.getMostRecentRevisionNumber(), counts);
            counts.append(everything(session, model, plan.seed)).append(' ');
          }
        }
        models.add(model);
      }
    }
    return models;
  }

  /**
   * Takes the record of a writer's life, builds states a power loss may leave, and for each one checks
   * the store, goes on with the history and checks again.
   */
  private static String power(final Scenario plan, final Path directory, final Path store) throws IOException {
    final String base = System.getProperty("loss.base");
    final PowerLoss losses = new PowerLoss(directory, Path.of(System.getProperty("loss.log")), base == null
        ? null
        : Path.of(base));
    final int only = Integer.getInteger("loss.state", -1);
    final int states = Integer.getInteger("loss.states", 20);
    final StringBuilder counts = new StringBuilder();
    for (int state = 0; state < states; state++) {
      if (only >= 0 && state != only) {
        continue;
      }
      losses.lose(random(plan, 1_000_000_000L + state));
      try {
        clearCaches();
        counts.append(live(plan, store)).append(' ');
        clearCaches();
        settle(plan, store, counts);
      } catch (final RuntimeException | Error e) {
        throw new IllegalStateException("state " + state + ' ' + losses.last, e);
      }
    }
    delete(store);
    return counts + "states=" + states;
  }

  /** Backups that were made beside the writers: each holds the history up to its start; in the last a writer goes on. */
  private static String checked(final Scenario plan, final List<Path> copies) throws IOException {
    final StringBuilder counts = new StringBuilder(" copies=" + copies.size());
    for (final Path copy : copies) {
      try {
        counts.append(' ').append(verify(plan, copy));
        if (copy.equals(copies.getLast())) {
          clearCaches();
          counts.append(' ').append(live(plan, copy)).append(' ');
          clearCaches();
          settle(plan, copy, counts);
        }
      } catch (final RuntimeException | Error e) {
        throw new IllegalStateException("in " + copy.getFileName() + ", made beside the writers", e);
      }
      delete(copy);
    }
    return counts.toString();
  }

  /** What a backup and an export make of a finished store: the same history, in which a writer goes on. */
  private static String moved(final Scenario plan, final Path directory, final Path store) throws IOException {
    delete(store);
    final StringBuilder counts = new StringBuilder(run(plan, store, KEEP, false)).append(' ');
    if (plan.storage == StorageType.IN_MEMORY) {
      return counts + "moves=0";
    }
    final Path copy = directory.resolve("m" + plan.seed);
    for (final String way : plan.json
        ? List.of("backup", "export")
        : List.of("backup")) {
      delete(copy);
      Files.createDirectories(copy);
      for (int i = 0; i < plan.resources; i++) {
        Files.copy(store.resolve("r" + i + ".model"), copy.resolve("r" + i + ".model"));
      }
      Files.createFile(copy.resolve("created"));
      try {
        if (way.equals("backup")) {
          BackupManager.backupDatabase(store.resolve("db"), copy.resolve("backup"));
          BackupManager.restoreDatabase(copy.resolve("backup"), copy.resolve("db"));
          delete(copy.resolve("backup"));
        } else {
          final Path export = copy.resolve("export");
          try (Database<?> database = database(plan, store); var out = Files.newOutputStream(export)) {
            new HistoryExport(database).allowPlaintext().write(out);
          }
          try (var in = Files.newInputStream(export)) {
            new HistoryImport(in).into(copy.resolve("db"));
          }
          Files.delete(export);
        }
        counts.append(verify(plan, copy)).append(' ');
        clearCaches();
        counts.append(live(plan, copy)).append(' ');
        clearCaches();
        settle(plan, copy, counts);
      } catch (final RuntimeException | Error e) {
        throw new IllegalStateException("moved by " + way, e);
      }
    }
    delete(copy);
    delete(store);
    return counts + "moves=" + (plan.json
        ? 2
        : 1);
  }

  private static void settle(final In in, final int head, final StringBuilder counts) {
    final Model model = in.model;
    if (head == model.head()) {
      counts.append(in.pending == null
          ? "quiet=1 "
          : "pendingGone=1 ");
    } else if (in.pending != null && head == model.head() + 1) {
      model.add(in.pending);
      model.restore(head);
      counts.append("pendingThere=1 ");
    } else if (in.truncating == head) {
      model.truncate(head);
      counts.append("truncated=1 ");
    } else {
      throw new Checker.Wrong("the store ends at revision " + head + ", acknowledged is " + model.head() + ", pending "
          + (in.pending == null
              ? "none"
              : in.pending.number())
          + ", truncating to " + in.truncating);
    }
  }

  /**
   * One life of a writer: begins a history or goes on with an interrupted one, says "writing" once the
   * store is there, and takes {@code plan.steps} steps or is killed before.
   */
  static String live(final Scenario plan, final Path store) throws IOException {
    final StringBuilder counts = new StringBuilder();
    final boolean fresh = !Files.exists(store.resolve("created"));
    final List<Model> models = new ArrayList<>();
    if (fresh) {
      delete(store);
      Files.createDirectories(store);
      if (plan.json) {
        Databases.createJsonDatabase(new DatabaseConfiguration(store.resolve("db")));
      } else {
        Databases.createXmlDatabase(new DatabaseConfiguration(store.resolve("db")));
      }
    } else {
      models.addAll(settle(plan, store, counts));
    }
    final List<Story<?, ?>> stories = new ArrayList<>();
    Database<?> database = database(plan, store);
    try {
      for (int i = 0; i < plan.resources; i++) {
        final String name = "r" + i;
        if (fresh) {
          database.createResource(plan.settings(name, store.resolve("db")));
          models.add(new Model());
        }
        final Path next = store.resolve(name + ".next");
        final var file = Files.newOutputStream(next);
        final Story<?, ?> story = plan.json
            ? new JsonStory(plan, name, file, models.get(i))
            : new XmlStory(plan, name, file, models.get(i));
        Files.move(next, store.resolve(name + ".model"), StandardCopyOption.ATOMIC_MOVE,
            StandardCopyOption.REPLACE_EXISTING);
        story.resumed();
        story.open(database);
        stories.add(story);
      }
      if (fresh) {
        Files.createFile(store.resolve("created"));
      }
      System.out.println("writing");
      System.out.flush();
      if (Scenario.APART) {
        apart(plan, stories, null);
      }
      for (int step = FIRST_STEP; step < FIRST_STEP + plan.steps && !Scenario.APART; step++) {
        final Random random = random(plan, step);
        stories.get(random.nextInt(stories.size())).step(random);
      }
    } finally {
      boolean first = true;
      for (final Story<?, ?> story : stories) {
        try {
          story.close();
        } catch (final RuntimeException e) {
          if (first) {
            System.err.println("closing: " + e);
            first = false;
          }
        }
        story.finish();
      }
      database.close();
    }
    return counts.append("lives=1").toString();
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
