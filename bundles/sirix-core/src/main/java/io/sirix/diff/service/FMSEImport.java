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
package io.sirix.diff.service;

import javax.xml.stream.XMLEventReader;
import javax.xml.stream.XMLStreamException;
import java.io.File;
import java.io.FileInputStream;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.function.Consumer;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.MutationGate;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.CommittedWriter;
import io.sirix.access.trx.node.InternalNodeTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.diff.algorithm.fmse.FMSE;
import io.sirix.exception.SirixIOException;
import io.sirix.service.InsertPosition;
import io.sirix.service.xml.shredder.XmlShredder;
import io.sirix.utils.SirixFiles;
import io.brackit.query.atomic.QNm;
import org.jspecify.annotations.Nullable;

import static java.util.Objects.requireNonNull;

/**
 * Import using the FMSE algorithm.
 *
 * @author Johannes Lichtenberger, University of Konstanz
 *
 */
public final class FMSEImport {

  /**
   * Shredder new revision as temporal resource.
   *
   * @param resNewRev {@link File} reference for new revision (XML resource)
   * @param newRev {@link File} reference for shreddered new revision (sirix resource)
   * @throws SirixIOException if sirix fails to shredder the file
   * @throws NullPointerException if {@code resNewRev} or {@code newRev} is {@code null}
   */
  public void shredder(final Path resNewRev, final Path newRev) {
    shredder(resNewRev, newRev, false);
  }

  private void shredder(final Path resNewRev, final Path newRev, final boolean dropWhitespaceOnlyText) {
    requireNonNull(resNewRev, "resNewRev");
    try (final var input = new FileInputStream(resNewRev.toFile())) {
      final XMLEventReader reader = XmlShredder.createFileReader(input);
      try {
        shredder(dropWhitespaceOnlyText
            ? XmlShredder.dropWhitespaceOnlyText(reader)
            : reader, newRev);
      } finally {
        reader.close();
      }
    } catch (final IOException | XMLStreamException failure) {
      throw new SirixIOException(failure);
    }
  }

  /** Shred caller-owned XML content into a temporary database; does not close the reader. */
  public void shredder(final XMLEventReader reader, final Path newRev) {
    requireNonNull(reader, "reader");
    requireNonNull(newRev, "newRev");
    final var conf = new DatabaseConfiguration(newRev);
    Databases.removeDatabase(newRev);
    Databases.createXmlDatabase(conf);
    try (final var db = Databases.openXmlDatabase(newRev)) {
      db.createResource(
          new ResourceConfiguration.Builder(StagedDatabase.RESOURCE).buildPathSummary(true).useDeweyIDs(true).build());
      try (final var session = db.beginResourceSession(StagedDatabase.RESOURCE);
          final var writer = session.beginNodeTrx()) {
        new XmlShredder.Builder(writer, reader, InsertPosition.AS_FIRST_CHILD).commitAfterwards().build().call();
      }
    } catch (final RuntimeException failure) {
      throw StagedDatabase.settle(newRev, failure);
    }
  }

  /**
   * Import the data.
   *
   * @param resOldRev {@link File} for old revision (sirix resource)
   * @param resNewRev {@link File} for new revision (XML resource)
   * @param idName the QName of the ID to use for matching elements
   */
  public void xmlDataImport(final Path resOldRev, final Path resNewRev, final QNm idName) {
    importData(resOldRev, resNewRev, idName);
  }

  /**
   * Import the data.
   *
   * @param resOldRev {@link File} for old revision (sirix resource)
   * @param resNewRev {@link File} for new revision (XML resource)
   */
  private void xmlDataImport(final Path resOldRev, final Path resNewRev) {
    importData(resOldRev, resNewRev, null);
  }

  private void importData(final Path resOldRev, final Path resNewRev, final @Nullable QNm idName) {
    requireNonNull(resOldRev, "resOldRev");
    requireNonNull(resNewRev, "resNewRev");
    try (final var database = Databases.openXmlDatabase(resOldRev);
        final var session = database.beginResourceSession(StagedDatabase.RESOURCE)) {
      importNewVersion(session, resNewRev, idName);
    } catch (final IOException failure) {
      throw new SirixIOException(failure);
    }
  }

  /**
   * Compares an XML document with the newest revision of {@code target} and commits the edits that
   * turn one into the other as exactly one revision. If that fails, nothing is committed and no write
   * transaction stays open. The call fails only if the revision is not stored or its commit has an
   * unknown outcome (JAPI-310, rule 6).
   *
   * @param target the session of the resource; stays open
   * @param document the new document; stays open
   * @param idName the name of the id attribute by which elements are matched, or {@code null}
   * @return the number of the new revision; the document was compared with the one before it
   * @throws IOException if the document cannot be staged beside the resource
   */
  public int importNewVersion(final XmlResourceSession target, final XMLEventReader document,
      final @Nullable QNm idName) throws IOException {
    requireNonNull(document, "document");
    return importNewVersion(target, staged -> shredder(document, staged), idName);
  }

  /**
   * Imports a file as {@link #importNewVersion(XmlResourceSession, XMLEventReader, QNm)} does.
   *
   * @param target the session of the resource; stays open
   * @param document the file with the new document
   * @param idName the name of the id attribute by which elements are matched, or {@code null}
   * @return the number of the new revision
   * @throws IOException if the document cannot be staged beside the resource
   */
  public int importNewVersion(final XmlResourceSession target, final Path document, final @Nullable QNm idName)
      throws IOException {
    return importNewVersion(target, document, idName, false);
  }

  /**
   * Imports a file as {@link #importNewVersion(XmlResourceSession, XMLEventReader, QNm)} does.
   *
   * @param target the session of the resource; stays open
   * @param document the file with the new document
   * @param idName the name of the id attribute by which elements are matched, or {@code null}
   * @param dropWhitespaceOnlyText whether texts of white space only are left out, as
   *        {@link XmlShredder#dropWhitespaceOnlyText(XMLEventReader)} does it
   * @return the number of the new revision
   * @throws IOException if the document cannot be staged beside the resource
   */
  public int importNewVersion(final XmlResourceSession target, final Path document, final @Nullable QNm idName,
      final boolean dropWhitespaceOnlyText) throws IOException {
    requireNonNull(document, "document");
    return importNewVersion(target, staged -> shredder(document, staged, dropWhitespaceOnlyText), idName);
  }

  private static int importNewVersion(final XmlResourceSession target, final Consumer<Path> staging,
      final @Nullable QNm idName) throws IOException {
    final ResourceConfiguration resource = requireNonNull(target, "target").getResourceConfig();
    final Path databasePath = resource.getResource().getParent().getParent();
    // The database must not be replaced or removed while its directory holds the staged document.
    try (final var _ = MutationGate.acquireResource(databasePath, resource.getName())) {
      // Keep the private parent intact while the shredder replaces its database directory.
      final Path temporary = Files.createTempDirectory(databasePath, ".sirix-xml-import-");
      try {
        final Path staged = temporary.resolve("database");
        staging.accept(staged);
        return importStaged(target, staged, idName);
      } finally {
        StagedDatabase.release(() -> SirixFiles.recursiveRemove(temporary));
      }
    }
  }

  private static int importStaged(final XmlResourceSession target, final Path staged, final @Nullable QNm idName) {
    final var database = Databases.openXmlDatabase(staged);
    try {
      final var session = database.beginResourceSession(StagedDatabase.RESOURCE);
      try {
        final var reader = session.beginNodeReadOnlyTrx();
        final XmlNodeTrx writer = target.beginNodeTrx();
        try {
          try (final var fmse = idName == null
              ? FMSE.createInstance()
              : FMSE.createWithIdentifier(idName)) {
            fmse.diff(writer, reader); // committed when fmse is closed
          }
          return CommittedWriter.close(writer);
        } catch (final RuntimeException | Error failure) {
          abort(writer, failure);
          throw failure;
        }
      } finally {
        // Finish session teardown independently: its close can report failure after ending it.
        StagedDatabase.release(session::close);
      }
    } finally {
      StagedDatabase.release(database::close);
    }
  }

  /**
   * Closes a writer whose commit may have failed. A plain close refuses that while edits are pending.
   */
  @SuppressWarnings("java:S1181")
  private static void abort(final XmlNodeTrx writer, final Throwable primary) {
    try {
      ((InternalNodeTrx<?>) writer).abort();
    } catch (final RuntimeException | Error failure) {
      if (failure != primary) {
        primary.addSuppressed(failure);
      }
    }
  }

  /**
   * Main entry point.
   *
   * @param args
   *        <p>
   *        arguments:
   *        </p>
   *        <ul>
   *        <li>args[0] - path to resource to update</li>
   *        <li>args[1] - path to new XML document</li>
   *        </ul>
   */
  public static void main(final String[] args) {
    if (args.length < 2 || args.length > 4) {
      throw new IllegalArgumentException("Usage: FSME oldResource newXMLDocument [startNodeKeyOld] [startNodeKeyNew]");
    }

    final var resOldRev = Paths.get(args[0]);
    final var resNewRev = Paths.get(args[1]);

    if (args.length == 3)
      new FMSEImport().xmlDataImport(resOldRev, resNewRev, new QNm(args[2]));
    else
      new FMSEImport().xmlDataImport(resOldRev, resNewRev);
  }
}
