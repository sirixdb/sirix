package io.sirix.crash;

import io.sirix.crash.PowerLossRecorder.OpKind;
import io.sirix.crash.PowerLossRecorder.TargetFile;

import java.nio.channels.FileChannel;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongConsumer;

/** Lets tests of other packages see where a writer of the product writes. */
public final class WriteObserver {

  private WriteObserver() {
    throw new AssertionError("static utility");
  }

  /**
   * Wraps a channel.
   *
   * @param channel the channel of the writer
   * @param afterWrite gets the position of each write after it was made
   * @return the channel to hand to the writer
   */
  public static FileChannel observe(final FileChannel channel, final LongConsumer afterWrite) {
    final PowerLossRecorder recorder = new PowerLossRecorder(new AtomicLong());
    recorder.setOpListener(op -> {
      if (op.kind == OpKind.WRITE) {
        afterWrite.accept(op.offset);
      }
    });
    return new RecordingFileChannel(channel, recorder, TargetFile.DATA);
  }
}
