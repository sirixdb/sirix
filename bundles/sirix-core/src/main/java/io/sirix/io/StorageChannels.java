/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.io;

import org.jspecify.annotations.Nullable;

import java.nio.channels.FileChannel;
import java.nio.file.Path;

import static java.util.Objects.requireNonNull;

/**
 * The channels a storage writer writes and forces through. Production code gets the channel it
 * opened; a test installs a {@link Decorator} to put its own channel in front, because a failing
 * {@code fsync} cannot be produced on a real file system on demand and no in-process observer can
 * see one otherwise. The decorator is consulted once per channel that is opened, never per write.
 */
public final class StorageChannels {

  /** Puts a test's channel in front of a writer's channel. */
  @FunctionalInterface
  public interface Decorator {

    /**
     * Decorates one writer channel.
     *
     * @param file the file the channel belongs to
     * @param channel the channel the storage opened
     * @param writeThrough whether each write through this channel is durable when it returns
     * @return the channel the writer shall use
     */
    FileChannel decorate(Path file, FileChannel channel, boolean writeThrough);
  }

  private static volatile @Nullable Decorator decorator;

  private StorageChannels() {
    throw new AssertionError("static utility");
  }

  /**
   * Installs the decorator of writer channels opened from now on, or removes it.
   *
   * @param newDecorator the decorator, or {@code null} for none
   */
  public static void decorateWriterChannels(final @Nullable Decorator newDecorator) {
    decorator = newDecorator;
  }

  /**
   * The channel a writer shall use for a channel its storage has just opened.
   *
   * @param file the file the channel belongs to
   * @param channel the opened channel
   * @param writeThrough whether each write through this channel is durable when it returns
   * @return {@code channel}, or what the installed decorator put in front of it
   */
  public static FileChannel writerChannel(final Path file, final FileChannel channel, final boolean writeThrough) {
    requireNonNull(file, "file");
    requireNonNull(channel, "channel");
    final Decorator current = decorator;
    return current == null
        ? channel
        : requireNonNull(current.decorate(file, channel, writeThrough), "decorated channel");
  }
}
