package io.sirix.page;

import java.lang.foreign.MemorySegment;

/** The cursor of a writer, which reads a record where it lies in the page. */
public interface PageCursor {

  /**
   * The page got a larger frame, and the former one is released when this method returns. Every byte
   * of the former frame is at the same offset of the new one. Called on the thread of the writer.
   *
   * @param former the frame that the page had
   * @param frame the frame that the page has now
   */
  void frameReplaced(MemorySegment former, MemorySegment frame);
}
