package io.sirix.service.validtime;

import static org.junit.jupiter.api.Assertions.assertEquals;

import io.sirix.spec.Verifies;
import java.util.Arrays;
import java.util.List;
import org.junit.jupiter.api.Test;

/** The codes are the ones of the table of VTP-603; a user and every surface see these names. */
@Verifies("VTP-603")
final class ValidTimeSplitErrorTest {

  @Test
  void theCodesAreTheOnesOfTheTable() {
    assertEquals(List.of("VTP0001", "VTP0002", "VTP0003", "VTP0004", "VTP0005", "VTP0006", "VTP0007", "VTP0008"),
        Arrays.stream(ValidTimeSplitError.values()).map(Enum::name).toList());
  }
}
