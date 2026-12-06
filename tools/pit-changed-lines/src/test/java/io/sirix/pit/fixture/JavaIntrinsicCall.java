package io.sirix.pit.fixture;

import kotlin.jvm.internal.Intrinsics;

/** Control: the same intrinsic called from Java source is not the Kotlin compiler's machinery. */
public final class JavaIntrinsicCall {

  private JavaIntrinsicCall() {
  }

  /** Returns the length of {@code text} after a null check written in Java. */
  public static int checked(final Object text) {
    Intrinsics.checkNotNull(text);
    return text.toString().length();
  }
}
