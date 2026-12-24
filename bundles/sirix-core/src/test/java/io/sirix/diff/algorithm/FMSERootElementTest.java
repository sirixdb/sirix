package io.sirix.diff.algorithm;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.diff.algorithm.fmse.DefaultNodeComparisonFactory;
import io.sirix.diff.algorithm.fmse.FMSE;
import io.sirix.service.xml.shredder.XmlShredder;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.nio.file.Path;

import static io.sirix.access.node.xml.XmlSubtreeDescription.describe;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * The difference import turns a stored document into another one whose root element is a different
 * one. The new root element takes the place of the old one, so the document never holds two
 * (JAPI-304).
 */
@Verifies("JAPI-304")
final class FMSERootElementTest {

  private static final String OLD = "old";
  private static final String NEW = "new";

  @TempDir
  Path directory;

  @ParameterizedTest
  @CsvSource(delimiter = '|',
      value = {"<r/>|<s/>", "<r><a>x</a></r>|<s k=\"v\"><b>y</b></s>", "<b>t</b>|<a><b>t</b></a>", "<!--c--><r/>|<s/>",
          "<!--c--><?p x?><r><q/></r>|<s><q/></s>", "<r><x>1</x><y>2</y></r>|<s><x>1</x><y>2</y></s>", "|<s><a/></s>",
          "<r/>|<a a=\"1\" b=\"2\"><b b=\"3\" c=\"4\"/></a>",
          "<r xmlns:p=\"u\"/>|<s xmlns:p=\"u\" xmlns:q=\"v\"><p:t xmlns:p=\"w\"/><q:t/></s>"})
  void theImportedDocumentReplacesTheStoredOne(final String before, final String after) {
    assertImported(before, after);
  }

  /** The new root element is taken for an element that stands inside the old root element. */
  @ParameterizedTest
  @CsvSource(delimiter = '|',
      value = {"<a><b>t</b></a>|<b>t</b>", "<a><x/><b/></a>|<b/>", "<r><a/>text</r>|<r/>",
          "<a><b><c>t</c><d>u</d></b><q/></a>|<b><c>t</c><d>u</d></b>",
          "<!--c--><a><q/><b><c>t</c><d>u</d></b></a>|<b><c>t</c><d>u</d></b>"})
  void anElementOfTheStoredDocumentBecomesTheRootElement(final String before, final String after) {
    assertImported(before, after);
  }

  /**
   * The root element stays and its content moves; texts that come to stand side by side are merged.
   */
  @ParameterizedTest
  @CsvSource(delimiter = '|', value = {"<r/>|<r xmlns:q=\"v\"/>", "<r k=\"1\"/>|<r k=\"2\"/>",
      "<r><a/>one<d>four</d>two</r>|<r>one<b/>two<d>four</d></r>", "<r>one<a/><c/>two</r>|<r><c/><a/>one</r>",
      "<r><a/>three<d>four</d>one</r>|<r>one<d>four</d>three<b/></r>", "<r><a/>one<b/>two</r>|<r><b/>one<a/>two</r>",
      "<r><b k=\"0\">one<a k=\"1\"/>two<c/></b><a>x</a></r>|<r><a>x</a><b k=\"0\">one<a k=\"1\"/>two<c/></b></r>"})
  void theContentOfAKeptRootElementIsImported(final String before, final String after) {
    assertImported(before, after);
  }

  private void assertImported(final String before, final String after) {
    Databases.createXmlDatabase(new DatabaseConfiguration(directory));
    try (final Database<XmlResourceSession> database = Databases.openXmlDatabase(directory)) {
      store(database, OLD, before);
      store(database, NEW, after);
      try (final XmlResourceSession newSession = database.beginResourceSession(NEW);
          final XmlNodeReadOnlyTrx expected = newSession.beginNodeReadOnlyTrx();
          final XmlResourceSession oldSession = database.beginResourceSession(OLD)) {
        try (final XmlNodeTrx writer = oldSession.beginNodeTrx();
            final FMSE difference = FMSE.createInstance(new DefaultNodeComparisonFactory())) {
          difference.diff(writer, expected);
        }
        try (final XmlNodeReadOnlyTrx actual = oldSession.beginNodeReadOnlyTrx()) {
          assertEquals(describe(expected, 0L), describe(actual, 0L));
        }
      }
    }
  }

  private static void store(final Database<XmlResourceSession> database, final String name, final String document) {
    database.createResource(ResourceConfiguration.newBuilder(name).build());
    if (document != null) {
      try (final XmlResourceSession session = database.beginResourceSession(name);
          final XmlNodeTrx writer = session.beginNodeTrx()) {
        writer.insertSubtreeAsFirstChild(XmlShredder.createStringReader(document), XmlNodeTrx.Commit.No);
        writer.commit();
      }
    }
  }
}
