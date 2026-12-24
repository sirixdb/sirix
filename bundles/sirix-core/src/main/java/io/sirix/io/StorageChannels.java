/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.io;

import org.jspecify.annotations.Nullable;

import java.nio.channels.FileChannel;
import java.nio.file.Path;
import java.util.concurrent.atomic.AtomicReference;

import static java.util.Objects.requireNonNull;

/**
 * The channels a storage writer writes and forces through. Each is guarded by the
 * {@link DurabilityFence} of its resource, so that no durability barrier is issued once one failed
 * ({@code spec: TXN-705}). A test installs a {@link Decorator} to put its own channel behind the
 * guard, because a failing {@code fsync} cannot be produced on a real file system on demand and no
 * in-process observer can see one otherwise. Guard and decorator are set up once per channel that
 * is opened, never per write.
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

  private static final AtomicReference<@Nullable Decorator> DECORATOR = new AtomicReference<>();

  private StorageChannels() {
    throw new AssertionError("static utility");
  }

  /**
   * Installs the decorator of writer channels opened from now on, or removes it.
   *
   * @param newDecorator the decorator, or {@code null} for none
   */
  public static void decorateWriterChannels(final @Nullable Decorator newDecorator) {
    DECORATOR.set(newDecorator);
  }

  /**
   * The channel a writer shall use for a channel its storage has just opened.
   *
   * @param file the file the channel belongs to
   * @param channel the opened channel
   * @param writeThrough whether each write through this channel is durable when it returns
   * @return {@code channel}, or what the installed decorator put in its place, guarded by the fence
   *         of the resource whose directory holds {@code file}
   */
  public static FileChannel writerChannel(final Path file, final FileChannel channel, final boolean writeThrough) {
    requireNonNull(channel, "channel");
    final Path directory = requireNonNull(file, "file").toAbsolutePath().normalize().getParent();
    final Decorator current = DECORATOR.get();
    final FileChannel opened = current == null
        ? channel
        : requireNonNull(current.decorate(file, channel, writeThrough), "decorated channel");
    return DurabilityFence.of(directory).guard(opened, writeThrough);
  }
}
