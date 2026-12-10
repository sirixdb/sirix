package io.sirix.query.function.xml.io;

import io.brackit.query.jdm.Signature;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

/** The public signature factories advertise the arities in docs/STORE_LOAD_FUNCTIONS_SPEC.md. */
final class StoreLoadSignatureTest {
  @Test
  void supportedFormsPublishTheirFlagFreeArities() {
    assertArity(3, Store.baseSignature());
    assertArity(4, Store.commitMessageSignature());
    assertArity(5, Store.commitTimestampSignature());
    assertArity(3, Load.baseSignature());
    assertArity(4, Load.commitMessageSignature());
    assertArity(5, Load.commitTimestampSignature());
  }

  private static void assertArity(final int expected, final Signature signature) {
    assertNotNull(signature, "every public form must advertise a usable signature");
    assertEquals(expected, signature.getParams().length);
  }

}
