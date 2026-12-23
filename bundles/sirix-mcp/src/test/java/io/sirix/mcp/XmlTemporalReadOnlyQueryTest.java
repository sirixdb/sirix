package io.sirix.mcp;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.sirix.query.function.sdb.SDBFun;
import io.sirix.query.function.xml.XMLFun;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** The XML temporal functions are reads, so the read-only query tool admits them (QRY-910). */
@Verifies("QRY-910")
final class XmlTemporalReadOnlyQueryTest {

  @BeforeAll
  static void registerFunctions() {
    XMLFun.register();
    SDBFun.register();
  }

  @ParameterizedTest
  @ValueSource(strings = {"xn:valid-at('db','r',xs:dateTime('2026-01-01T00:00:00Z'))",
      "xn:open-bitemporal('db','r',xs:dateTime('2026-01-01T00:00:00Z'),xs:dateTime('2026-01-01T00:00:00Z'))",
      "sdb:valid-from(xn:doc('db','r'))", "sdb:valid-to(xn:doc('db','r'))"})
  void theReadsAreAdmitted(final String query) {
    assertFalse(ReadOnlyQuery.updating(query), query);
  }

  @Test
  void aStoreWithValidTimePathsStaysAWrite() {
    assertTrue(ReadOnlyQuery.updating("xn:store('db','r',<a/>,{'useConventionalValidTime':true()})"));
  }
}
