/*
 * Copyright (c) 2027, SirixDB. All rights reserved.
 */
package io.sirix.query.scan;

import io.sirix.spec.Verifies;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Isolated;

/** Fixed TXN-914 histories, independently executable without randomized jqwik exploration. */
@Isolated
@Verifies("TXN-914")
final class LiveWriterArrayFieldRegressionTest {
  @Test
  void doubleProjectionServesTheSameLiveFieldCountAsTheDocument() throws Exception {
    new LiveWriterArrayFieldPropertyTest().aDoubleProjectionServesItsLiveWriterFieldCount();
  }

  @Test
  void emptyArrayNegatedCountsRemainServable() throws Exception {
    new LiveWriterArrayFieldPropertyTest().emptyArrayNegatedCountsRemainServable();
  }

  @Test
  void committedScopeKeepsSourceIdentityAndDeclinesAmbiguousMembership() throws Exception {
    new LiveWriterArrayFieldPropertyTest().committedScopesKeepAbsenceAndAmbiguityDistinct();
  }

  @Test
  void spiSeparatesServingFromRefusal() throws Exception {
    new LiveWriterArrayFieldPropertyTest().liveWriterSpiKeepsItsRefusalContract();
  }

  @Test
  void fractionalEditsPreserveDocumentAnswersAndErrors() throws Exception {
    new LiveWriterArrayFieldPropertyTest().aFractionalEditAnswersLikeTheDocument();
  }

  @Test
  void ordinaryCountKeepsItsStandardMeaning() throws Exception {
    new LiveWriterArrayFieldPropertyTest().anOrdinaryCountOnALiveWriterReturnsOne();
  }

  @Test
  void scalarEditsKeepProjectionServing() throws Exception {
    new LiveWriterArrayFieldPropertyTest().theProjectionAnswersALiveWriterWhoseFieldsHoldScalars();
  }

  @Test
  void arrayEditsPreserveDocumentAnswersAndErrors() throws Exception {
    new LiveWriterArrayFieldPropertyTest().anUncommittedArrayFieldAnswersLikeTheDocument();
  }

  @Test
  void sourceTransitionsPreserveDocumentAnswersAndErrors() throws Exception {
    new LiveWriterArrayFieldPropertyTest().aSourceWithoutRecordsAnswersLikeTheDocument();
  }
}
