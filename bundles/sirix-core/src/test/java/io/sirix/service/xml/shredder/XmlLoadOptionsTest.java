package io.sirix.service.xml.shredder;

import static org.junit.jupiter.api.Assertions.assertEquals;

import io.sirix.spec.Verifies;
import org.junit.jupiter.api.Test;

/** JAPI-318 and JAPI-320: the choices of a load are independent, and both are off by default. */
final class XmlLoadOptionsTest {

  @Test
  @Verifies("JAPI-318")
  @Verifies("JAPI-320")
  void eachChoiceLeavesTheOtherAsItWas() {
    assertEquals(new XmlLoadOptions(false, false), XmlLoadOptions.DEFAULT);
    for (final boolean drop : new boolean[] {false, true}) {
      for (final boolean ignore : new boolean[] {false, true}) {
        final XmlLoadOptions options = new XmlLoadOptions(drop, ignore);
        assertEquals(new XmlLoadOptions(!drop, ignore), options.withDropWhitespaceOnlyText(!drop));
        assertEquals(new XmlLoadOptions(drop, !ignore), options.withIgnoreExternalDefinitions(!ignore));
      }
    }
  }
}
