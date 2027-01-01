/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.io.fault;

import com.github.benmanes.caffeine.cache.Caffeine;
import io.sirix.access.ResourceConfiguration;
import io.sirix.io.IOStorage;
import io.sirix.io.RevisionFileData;
import io.sirix.io.bytepipe.ByteHandlerPipeline;
import io.sirix.io.filechannel.FileChannelReader;
import io.sirix.page.PagePersister;
import io.sirix.page.SerializationType;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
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
    final Path file = file(model, name);
    Files.createDirectories(file.getParent());
    final List<String> lines = new ArrayList<>(events.size());
    int number = 0;
    for (final Map<String, Object> event : events) {
      final StringBuilder line = new StringBuilder("{\"tag\":\"trace\",\"ts\":").append(++number).append(",\"event\":");
      append(line, event);
      lines.add(line.append('}').toString());
    }
    Files.write(file, lines);
  }

  /**
   * Where {@link #write(String, String, List)} writes a trace.
   *
   * @param model the model the trace belongs to
   * @param name the name of the trace
   * @return the file
   */
  public static Path file(final String model, final String name) {
    return Path.of(System.getenv("SIRIX_MODEL_TRACES")).resolve(model).resolve("traces").resolve(name + ".ndjson");
  }

  /**
   * The data file of a resource.
   *
   * @param configuration the configuration of the resource
   * @return the path of the file
   */
  public static Path dataFile(final ResourceConfiguration configuration) {
    return configuration.getResource()
                        .resolve(ResourceConfiguration.ResourcePaths.DATA.getPath())
                        .resolve("sirix.data");
  }

  /**
   * The newest revision that a beacon in the data file names, read with the reader of the product.
   *
   * @param configuration the configuration of the resource
   * @return the revision, or -1 if neither beacon is whole
   */
  public static int newestBeacon(final ResourceConfiguration configuration) {
    final Path data = dataFile(configuration);
    try (final FileChannel dataChannel = FileChannel.open(data, StandardOpenOption.READ);
        final FileChannel revisionsChannel =
            FileChannel.open(data.resolveSibling(IOStorage.REVISIONS_FILENAME), StandardOpenOption.READ)) {
      final var reader = new FileChannelReader(dataChannel, revisionsChannel,
          new ByteHandlerPipeline(configuration.byteHandlePipeline), SerializationType.DATA, new PagePersister(),
          Caffeine.newBuilder().executor(Runnable::run).<Integer, RevisionFileData>build());
      return Math.max(reader.beaconRevisionOrMinusOne(IOStorage.PRIMARY_BEACON_OFFSET),
          reader.beaconRevisionOrMinusOne(IOStorage.SECONDARY_BEACON_OFFSET));
    } catch (final IOException failed) {
      throw new UncheckedIOException(failed);
    }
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
