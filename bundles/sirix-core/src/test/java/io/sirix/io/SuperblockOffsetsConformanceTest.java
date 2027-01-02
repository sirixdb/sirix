package io.sirix.io;

import io.sirix.exception.SirixIOException;
import io.sirix.spec.Verifies;
import net.openhft.hashing.LongHashFunction;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** FMT-102: the offsets at 24 and 32 of a superblock are the ones of its file role. */
@Verifies("FMT-102")
final class SuperblockOffsetsConformanceTest {

  private static final long MSB = 0x0011223344556677L;
  private static final long LSB = 0x8899AABBCCDDEEFFL;

  @ParameterizedTest(name = "role {0}, field at {1}, stored {2}")
  @CsvSource({"0,24,0", "0,24,8192", "0,24,-1", "0,32,0", "0,32,4096", "1,24,4096", "1,24,1", "1,32,0", "1,32,64",
      "1,32,-4096"})
  @DisplayName("another offset is refused although the checksum of the superblock holds")
  void otherOffsetsAreRefused(final byte role, final int field, final long stored) {
    final ByteBuffer bytes = Superblock.build(role, MSB, LSB).order(ByteOrder.LITTLE_ENDIAN);
    assertDoesNotThrow(() -> Superblock.validate(bytes, role, "fixture"));
    assertNotEquals(stored, bytes.getLong(field), "the case changes the field");
    bytes.putLong(field, stored);
    bytes.putLong(56, LongHashFunction.xx3().hashBytes(bytes.array(), 0, 56));
    final SirixIOException refusal =
        assertThrows(SirixIOException.class, () -> Superblock.validate(bytes, role, "fixture"));
    assertTrue(refusal.getMessage().contains("fixture") && refusal.getMessage().contains("offsets"),
        refusal.getMessage());
  }
}
