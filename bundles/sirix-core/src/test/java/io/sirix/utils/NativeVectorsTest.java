package io.sirix.utils;

import io.sirix.spec.Verifies;
import jdk.incubator.vector.ByteVector;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import static org.junit.jupiter.api.Assertions.assertEquals;

/** The decision about the processor's vector width (CONV-310 clause 1). */
@Verifies("CONV-310")
final class NativeVectorsTest {

  @ParameterizedTest
  @CsvSource({"64, 128, false", "128, 128, true", "256, 128, true", "128, 256, false", "256, 256, true",
      "512, 256, true"})
  void aSpeciesIsNativeWhereTheProcessorIsAtLeastAsWide(final int nativeBits, final int pinnedBits,
      final boolean isNative) {
    assertEquals(isNative, NativeVectors.covers(nativeBits, pinnedBits));
  }

  /** Runs at the machine's width and with 16-byte vectors, so both answers are seen. */
  @Test
  void theConstantsFollowThisProcessor() {
    final int nativeBytes = ByteVector.SPECIES_PREFERRED.length();
    assertEquals(nativeBytes >= 32, NativeVectors.WIDTH_256, nativeBytes + " bytes per vector");
    assertEquals(nativeBytes >= 16, NativeVectors.WIDTH_128, nativeBytes + " bytes per vector");
  }
}
