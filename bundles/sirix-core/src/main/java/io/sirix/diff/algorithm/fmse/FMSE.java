/**
 * Copyright (c) 2011, University of Konstanz, Distributed Systems Group All rights reserved.
 *
 * Redistribution and use in source and binary forms, with or without modification, are permitted
 * provided that the following conditions are met: * Redistributions of source code must retain the
 * above copyright notice, this list of conditions and the following disclaimer. * Redistributions
 * in binary form must reproduce the above copyright notice, this list of conditions and the
 * following disclaimer in the documentation and/or other materials provided with the distribution.
 * * Neither the name of the University of Konstanz nor the names of its contributors may be used to
 * endorse or promote products derived from this software without specific prior written permission.
 *
 * THIS SOFTWARE IS PROVIDED BY THE COPYRIGHT HOLDERS AND CONTRIBUTORS "AS IS" AND ANY EXPRESS OR
 * IMPLIED WARRANTIES, INCLUDING, BUT NOT LIMITED TO, THE IMPLIED WARRANTIES OF MERCHANTABILITY AND
 * FITNESS FOR A PARTICULAR PURPOSE ARE DISCLAIMED. IN NO EVENT SHALL <COPYRIGHT HOLDER> BE LIABLE
 * FOR ANY DIRECT, INDIRECT, INCIDENTAL, SPECIAL, EXEMPLARY, OR CONSEQUENTIAL DAMAGES (INCLUDING,
 * BUT NOT LIMITED TO, PROCUREMENT OF SUBSTITUTE GOODS OR SERVICES; LOSS OF USE, DATA, OR PROFITS;
 * OR BUSINESS INTERRUPTION) HOWEVER CAUSED AND ON ANY THEORY OF LIABILITY, WHETHER IN CONTRACT,
 * STRICT LIABILITY, OR TORT (INCLUDING NEGLIGENCE OR OTHERWISE) ARISING IN ANY WAY OUT OF THE USE
 * OF THIS SOFTWARE, EVEN IF ADVISED OF THE POSSIBILITY OF SUCH DAMAGE.
 */
package io.sirix.diff.algorithm.fmse;

import io.brackit.query.atomic.QNm;
import io.sirix.access.trx.node.xml.InternalXmlNodeTrx;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.diff.algorithm.ImportDiff;
import io.sirix.exception.SirixUsageException;
import org.jspecify.annotations.Nullable;

import static java.util.Objects.requireNonNull;

/**
 * Imports a new version of an XML document as an edit script: {@link TreeMatcher} finds the stored
 * node for each new one and {@link EditScript} applies the difference. The division into a matching
 * and a script is that of the paper "Change Detection in Hierarchically Structured Information" by
 * Chawathe, Rajaraman, Garcia-Molina and Widom (FastMatch and EditScript, SIGMOD 1996).
 *
 * @author Johannes Lichtenberger, University of Konstanz
 */
public final class FMSE implements ImportDiff, AutoCloseable {

  private static final String NAME = "Fast Matching / Edit Script";

  /** Name of the attribute that identifies an element, if there is one. */
  private final @Nullable QNm idName;

  /** The transaction to commit, once there is one. */
  private @Nullable XmlNodeTrx wtx;

  /** Set once {@link #diff} completes without throwing; gates the commit in {@link #close}. */
  private boolean diffSucceeded;

  private FMSE(final @Nullable QNm idName) {
    this.idName = idName;
  }

  /**
   * Create a new instance with a unique identifier used to match element nodes.
   *
   * @param idName the unique identifier name
   * @return a new instance
   */
  public static FMSE createWithIdentifier(final QNm idName) {
    return new FMSE(requireNonNull(idName));
  }

  /**
   * Create a new instance.
   *
   * @return a new instance
   */
  public static FMSE createInstance() {
    return new FMSE(null);
  }

  @Override
  public void diff(final XmlNodeTrx wtx, final XmlNodeReadOnlyTrx rtx) {
    this.wtx = requireNonNull(wtx);
    requireNonNull(rtx);
    if (wtx.getKind() != rtx.getKind()) {
      throw new SirixUsageException("The import starts on two nodes of different kinds:", wtx.getKind().name(), "and",
          rtx.getKind().name());
    }
    final TreeSnapshot oldTree = TreeSnapshot.of(wtx, new XmlNodeContent(wtx, idName));
    final TreeSnapshot newTree = TreeSnapshot.of(rtx, new XmlNodeContent(rtx, idName));
    final XmlEditScript script = new XmlEditScript(oldTree, newTree, TreeMatcher.match(oldTree, newTree), wtx, rtx);
    ((InternalXmlNodeTrx) wtx).applyEditScript(script::apply);
    diffSucceeded = true;
  }

  @Override
  public String getName() {
    return NAME;
  }

  @Override
  public void close() {
    // Commit only a fully-applied edit script; a diff() that threw partway must roll back rather
    // than durably persist a half-applied revision (try-with-resources always calls close()).
    if (wtx != null) {
      if (diffSucceeded) {
        wtx.commit();
      } else {
        wtx.rollback();
      }
    }
  }
}
