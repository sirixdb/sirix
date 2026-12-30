/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.io.fault;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Events of a real execution in the form that the trace specifications below docs/model-checking
 * read.
 */
public final class ModelTrace {

  private ModelTrace() {
    throw new AssertionError("static utility");
  }

  /**
   * One event.
   *
   * @param name what happened
   * @param state what was read from the implementation right after it
   * @return the event
   */
  public static Map<String, Object> event(final String name, final Map<String, Object> state) {
    final Map<String, Object> event = new LinkedHashMap<>();
    event.put("name", name);
    event.put("state", state);
    return event;
  }

  /**
   * Writes one trace, one line per event, below the directory that {@code SIRIX_MODEL_TRACES} names.
   *
   * @param model the model the trace belongs to
   * @param name the name of the trace
   * @param events its events in their order
   * @throws IOException if the file cannot be written
   */
  public static void write(final String model, final String name, final List<Map<String, Object>> events)
      throws IOException {
    final Path directory =
        Files.createDirectories(Path.of(System.getenv("SIRIX_MODEL_TRACES")).resolve(model).resolve("traces"));
    final List<String> lines = new ArrayList<>(events.size());
    int number = 0;
    for (final Map<String, Object> event : events) {
      final StringBuilder line = new StringBuilder("{\"tag\":\"trace\",\"ts\":").append(++number).append(",\"event\":");
      append(line, event);
      lines.add(line.append('}').toString());
    }
    Files.write(directory.resolve(name + ".ndjson"), lines);
  }

  private static void append(final StringBuilder out, final Object value) {
    switch (value) {
      case final Map<?, ?> map -> {
        out.append('{');
        for (final Iterator<? extends Map.Entry<?, ?>> entries = map.entrySet().iterator(); entries.hasNext();) {
          final Map.Entry<?, ?> entry = entries.next();
          out.append('"').append(entry.getKey()).append("\":");
          append(out, entry.getValue());
          out.append(entries.hasNext()
              ? ","
              : "");
        }
        out.append('}');
      }
      case final List<?> list -> {
        out.append('[');
        for (final Iterator<?> values = list.iterator(); values.hasNext();) {
          append(out, values.next());
          out.append(values.hasNext()
              ? ","
              : "");
        }
        out.append(']');
      }
      case final String text -> out.append('"').append(text).append('"');
      default -> out.append(value);
    }
  }
}
