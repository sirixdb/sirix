/*
 * Copyright (c) 2027, SirixDB. All rights reserved.
 */
package io.sirix.cache;

import io.sirix.access.Databases;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.extension.AfterEachCallback;
import org.junit.jupiter.api.extension.BeforeEachCallback;
import org.junit.jupiter.api.extension.ExtensionContext;

/**
 * For a test class that builds a {@link BufferManagerImpl} of its own. Such a manager registers
 * itself as the one that the page pool asks for frames and for compact images. After each test, the
 * manager of the process answers again. Without this, its caches keep every page they ever held,
 * because nothing else empties them, and the tests that follow run out of frames.
 *
 * <p>
 * A test that replaces the manager of the process is left alone: the new one has registered itself,
 * and the one before is closed.
 * </p>
 */
public final class PoolReliefRestored implements BeforeEachCallback, AfterEachCallback {

  private @Nullable BufferManager ofTheProcess;
  private FrameSlotAllocator.@Nullable PressureListener frames;
  private CompactImagePool.@Nullable Relief images;

  @Override
  public void beforeEach(final ExtensionContext context) {
    remember();
  }

  @Override
  public void afterEach(final ExtensionContext context) {
    giveBack();
  }

  void remember() {
    ofTheProcess = Databases.peekGlobalBufferManager();
    frames = FrameSlotAllocator.pressureListener();
    images = CompactImagePool.engineRelief();
  }

  void giveBack() {
    if (Databases.peekGlobalBufferManager() == ofTheProcess) {
      FrameSlotAllocator.setPressureListener(frames);
      CompactImagePool.setEngineRelief(images);
    }
  }
}
