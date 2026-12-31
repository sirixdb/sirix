/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.cache;

import java.io.IOException;
import java.io.Writer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeSet;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Runs scripted operations of several threads on real objects and writes what each operation
 * returned with the interval in which it ran. One line is one trace.
 */
final class TraceRecorder implements AutoCloseable {

  /** One operation; {@code argument} and {@code result} are what the model compares. */
  record Event(String op, int argument, int result, long start, long end) {
  }

  /** A thread's part of a trace. */
  @FunctionalInterface
  interface Script {
    void run(Log log) throws Exception;
  }

  /** An operation on the real object. */
  @FunctionalInterface
  interface Operation {
    int run();
  }

  /** The events of one thread. */
  static final class Log {
    private final List<Event> events = new ArrayList<>();

    int record(final String op, final int argument, final Operation operation) {
      final long start = System.nanoTime();
      final int result = operation.run();
      events.add(new Event(op, argument, result, start, System.nanoTime()));
      return result;
    }
  }

  private final Writer out;

  TraceRecorder(final Path file) throws IOException {
    out = Files.newBufferedWriter(file);
  }

  /** Starts all scripts at the same moment and returns their events when all have ended. */
  static Map<String, Log> run(final Map<String, Script> scripts) throws Exception {
    // Spinning, so that all scripts leave the start within the time of one operation.
    final AtomicInteger waiting = new AtomicInteger(scripts.size());
    final Map<String, Log> logs = new LinkedHashMap<>();
    final List<Thread> threads = new ArrayList<>();
    final List<Throwable> failures = new ArrayList<>();
    for (final Map.Entry<String, Script> script : scripts.entrySet()) {
      final Log log = new Log();
      logs.put(script.getKey(), log);
      threads.add(new Thread(() -> {
        try {
          waiting.decrementAndGet();
          while (waiting.get() > 0) {
            Thread.onSpinWait();
          }
          script.getValue().run(log);
        } catch (final Throwable failure) {
          synchronized (failures) {
            failures.add(failure);
          }
        }
      }, script.getKey()));
    }
    for (final Thread thread : threads) {
      thread.start();
    }
    for (final Thread thread : threads) {
      thread.join();
    }
    if (!failures.isEmpty()) {
      throw new IllegalStateException("a script failed", failures.getFirst());
    }
    return logs;
  }

  /** Writes one trace; times become ranks, which keep every order and every overlap. */
  void write(final Map<String, Log> logs, final String finalState) throws IOException {
    final TreeSet<Long> times = new TreeSet<>();
    for (final Log log : logs.values()) {
      for (final Event event : log.events) {
        times.add(event.start());
        times.add(event.end());
      }
    }
    final Map<Long, Integer> ranks = new LinkedHashMap<>();
    for (final Long time : times) {
      ranks.put(time, ranks.size());
    }
    final StringBuilder line = new StringBuilder("{\"threads\":{");
    String separator = "";
    for (final Map.Entry<String, Log> log : logs.entrySet()) {
      line.append(separator).append('"').append(log.getKey()).append("\":[");
      String comma = "";
      for (final Event event : log.getValue().events) {
        line.append(comma).append("{\"op\":\"").append(event.op()).append("\",\"arg\":").append(event.argument())
            .append(",\"ret\":").append(event.result()).append(",\"start\":").append(ranks.get(event.start()))
            .append(",\"end\":").append(ranks.get(event.end())).append('}');
        comma = ",";
      }
      line.append(']');
      separator = ",";
    }
    out.append(line.append("},\"final\":").append(finalState).append("}\n"));
  }

  @Override
  public void close() throws IOException {
    out.close();
  }
}
