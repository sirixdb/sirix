/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.benchmark;

import io.sirix.access.Databases;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.TearDown;
import org.openjdk.jmh.annotations.Warmup;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.TimeUnit;

/**
 * Queries and commits over the store of {@link ProjectionFormsStore}; {@code
 * projection-forms-timing.sh} runs it. The store lies below {@code -Dsirix.formsBench.dir} and is
 * built by the first run that finds none.
 */
@OutputTimeUnit(TimeUnit.MICROSECONDS)
@Fork(value = 1,
    jvmArgs = {"--add-modules=jdk.incubator.vector", "--enable-preview", "--enable-native-access=ALL-UNNAMED"})
public class ProjectionFormsBenchmark {

  /** The store on disk, without an open handle. */
  @State(Scope.Benchmark)
  public static class Store {

    @Param({"100000"})
    public int rows;

    Path root;

    Path path;

    @Setup(Level.Trial)
    public void locate() throws IOException {
      final String directory = System.getProperty("sirix.formsBench.dir");
      if (directory == null) {
        throw new IllegalStateException("name the directory of the stores with -Dsirix.formsBench.dir");
      }
      root = Path.of(directory);
      path = ProjectionFormsStore.locate(root, rows);
    }
  }

  /** A query and the revision it reads, {@code first} or {@code last}. */
  @State(Scope.Benchmark)
  public static class Question {

    @Param({"sum-time"})
    public String query;

    @Param({"last"})
    public String revision;

    String text;

    @Setup(Level.Trial)
    public void find(final Store store) {
      text = ProjectionFormsStore.queries(store.rows).get(query);
      if (text == null) {
        throw new IllegalArgumentException("no query " + query);
      }
    }

    ProjectionFormsStore.Reading open(final Store store) {
      return new ProjectionFormsStore.Reading(store.path, revision.equals("last"));
    }
  }

  /** The open revision. */
  @State(Scope.Benchmark)
  public static class Open {

    ProjectionFormsStore.Reading reading;

    @Setup(Level.Trial)
    public void open(final Store store, final Question question) {
      reading = question.open(store);
    }

    @TearDown(Level.Trial)
    public void close() {
      reading.close();
    }
  }

  /** A copy of the store with an open write transaction. */
  @State(Scope.Benchmark)
  public static class Copy {

    /** {@code field:records} of a commit; the field {@code all} changes every field but the number. */
    @Param({"all:1"})
    public String change;

    private Path copy;

    ProjectionFormsStore.Writer writer;

    String field;

    int records;

    @Setup(Level.Trial)
    public void open(final Store store) throws IOException {
      field = change.substring(0, change.indexOf(':'));
      records = Integer.parseInt(change.substring(field.length() + 1));
      copy = ProjectionFormsStore.copy(store.path);
      writer = new ProjectionFormsStore.Writer(copy);
    }

    @TearDown(Level.Trial)
    public void close() throws IOException {
      writer.close();
      ProjectionFormsStore.dropCaches();
      ProjectionFormsStore.delete(copy);
    }
  }

  /** An empty place for one load. */
  @State(Scope.Benchmark)
  public static class Place {

    @Param({"20000"})
    public int loadedRows;

    private Path parent;

    Path database;

    @Setup(Level.Iteration)
    public void make() throws IOException {
      final Path root = Path.of(System.getProperty("sirix.formsBench.dir"));
      Files.createDirectories(root);
      parent = Files.createTempDirectory(root, "load");
      database = parent.resolve("records");
    }

    @TearDown(Level.Iteration)
    public void remove() throws IOException {
      ProjectionFormsStore.dropCaches();
      Databases.removeDatabase(database);
      ProjectionFormsStore.delete(parent);
    }
  }

  /** A query over resident pages and segments. */
  @Benchmark
  @BenchmarkMode(Mode.AverageTime)
  @Warmup(iterations = 3, time = 1)
  @Measurement(iterations = 5, time = 1)
  public String warm(final Open open, final Question question) {
    return open.reading.answer(question.text);
  }

  /** The first query of a process: open, compile, read, answer, close. */
  @Benchmark
  @BenchmarkMode(Mode.SingleShotTime)
  @Warmup(iterations = 0)
  @Measurement(iterations = 1)
  public String cold(final Store store, final Question question) {
    try (ProjectionFormsStore.Reading reading = question.open(store)) {
      return reading.answer(question.text);
    }
  }

  @Benchmark
  @BenchmarkMode(Mode.SingleShotTime)
  @Warmup(iterations = 100)
  @Measurement(iterations = 200)
  public long commit(final Copy copy) {
    return copy.writer.commit(copy.field, copy.records);
  }

  /** Load the records, build the projection and commit. */
  @Benchmark
  @BenchmarkMode(Mode.SingleShotTime)
  @Warmup(iterations = 2)
  @Measurement(iterations = 3)
  public long load(final Place place) {
    ProjectionFormsStore.load(place.database, place.loadedRows);
    return place.loadedRows;
  }
}
