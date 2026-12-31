/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.io.fault;

import io.sirix.access.ResourceConfiguration;
import io.sirix.api.ResourceSession;
import io.sirix.io.bytepipe.ByteHandler;
import io.sirix.io.bytepipe.ByteHandlerPipeline;
import io.sirix.io.bytepipe.FFILz4Compressor;

import java.io.InputStream;
import java.io.OutputStream;
import java.lang.foreign.MemorySegment;
import java.lang.reflect.Field;

/**
 * A byte handler that runs an action before each page it compresses, on the thread that encodes the
 * page.
 *
 * @param handler does the work
 * @param before the action; what it throws is the failure of the page
 */
public record ObservedHandler(ByteHandler handler, Runnable before) implements ByteHandler {

  /**
   * Observes the pages that writers of an open session encode from now on. The resource must have
   * been created with the pipeline that {@link #pipeline()} returns.
   *
   * @param session the open session
   * @param before the action
   */
  public static void observe(final ResourceSession<?, ?> session, final Runnable before) {
    try {
      final Field field = ResourceConfiguration.class.getDeclaredField("byteHandlePipeline");
      field.setAccessible(true);
      field.set(session.getResourceConfig(),
          new ByteHandlerPipeline(new ObservedHandler(new FFILz4Compressor(), before)));
    } catch (final ReflectiveOperationException absent) {
      throw new IllegalStateException(absent);
    }
  }

  /** {@return the pipeline of a resource whose pages can be observed} */
  public static ByteHandlerPipeline pipeline() {
    return new ByteHandlerPipeline(new FFILz4Compressor());
  }

  @Override
  public OutputStream serialize(final OutputStream toSerialize) {
    before.run();
    return handler.serialize(toSerialize);
  }

  @Override
  public InputStream deserialize(final InputStream toDeserialize) {
    return handler.deserialize(toDeserialize);
  }

  @Override
  public ByteHandler getInstance() {
    return new ObservedHandler(handler.getInstance(), before);
  }

  @Override
  public MemorySegment compress(final MemorySegment source) {
    before.run();
    return handler.compress(source);
  }

  @Override
  public DecompressionResult decompressScoped(final MemorySegment compressed) {
    return handler.decompressScoped(compressed);
  }

  @Override
  public boolean supportsMemorySegments() {
    return handler.supportsMemorySegments();
  }
}
