/*
 * Copyright (c) 2027, SirixDB. All rights reserved.
 */
package io.sirix.access.trx.page;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.sirix.api.StorageEngineWriter;
import io.sirix.node.NodeKind;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.Test;

/** A writer around another one enters names where the other one keeps them. */
final class ForwardingStorageEngineWriterTest {

  private final StorageEngineWriter inner = mock(StorageEngineWriter.class);

  private final StorageEngineWriter outer = new AbstractForwardingStorageEngineWriter() {
    @Override
    protected StorageEngineWriter delegate() {
      return inner;
    }
  };

  @Test
  @Verifies("FMT-504")
  void theNameOfAPathClassHasTheKeyOfTheInnerWriter() {
    when(inner.reserveNameKey("a", NodeKind.ATTRIBUTE)).thenReturn(4711);

    assertEquals(4711, outer.reserveNameKey("a", NodeKind.ATTRIBUTE));
  }

  @Test
  @Verifies("FMT-505")
  void theFirstNameEntersTheInnerWriter() {
    outer.enterFirstName("type", NodeKind.NAMESPACE);

    verify(inner).enterFirstName("type", NodeKind.NAMESPACE);
  }
}
