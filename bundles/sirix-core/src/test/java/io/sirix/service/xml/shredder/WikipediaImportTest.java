/*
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

package io.sirix.service.xml.shredder;

import io.sirix.access.Databases;
import io.sirix.api.Database;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.exception.SirixException;
import io.sirix.service.xml.content.XmlContent;
import io.sirix.exception.SirixIOException;
import io.sirix.service.xml.serialize.XmlSerializer;
import org.junit.After;
import org.junit.Before;
import org.junit.Ignore;
import org.junit.Test;
import io.sirix.XmlTestHelper;
import io.sirix.XmlTestHelper.PATHS;

import javax.xml.XMLConstants;
import javax.xml.namespace.QName;
import javax.xml.stream.XMLEventFactory;
import javax.xml.stream.events.StartElement;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.LinkedList;
import java.util.List;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

/**
 * Test WikipediaImport.
 *
 * @author Johannes Lichtenberger, University of Konstanz
 *
 */
public class WikipediaImportTest {

  /** Wikipedia file. */
  public static final Path WIKIPEDIA = Paths.get("src", "test", "resources", "testWikipedia.xml");

  /** Wikipedia expected file. */
  public static final Path EXPECTED = Paths.get("src", "test", "resources", "testWikipediaExpected.xml");

  @Before
  public void setUp() throws SirixException {
    XmlTestHelper.deleteEverything();
  }

  @After
  public void tearDown() throws SirixException {
    XmlTestHelper.closeEverything();
  }

  /** A document type could name any file of this machine; its content must not reach the database. */
  @Test
  public void testAnInputCannotPullInAnotherFile() throws Exception {
    final Path directory = Files.createTempDirectory("wikipedia");
    final Path other = Files.writeString(directory.resolve("other.txt"), "content of another file");
    final Path input = Files.writeString(directory.resolve("input.xml"),
        "<!DOCTYPE m [<!ENTITY other SYSTEM \"" + other.toUri() + "\">]><m><page>&other;</page></m>");
    final Path target = directory.resolve("target");
    try {
      assertThrows(SirixIOException.class,
          () -> WikipediaImport.main(new String[] {input.toString(), target.toString()}));
      assertFalse(Files.exists(target));
    } finally {
      Databases.removeDatabase(target);
      Files.delete(input);
      Files.delete(other);
      Files.delete(directory);
    }
  }

  /** A parser may report one text in parts; a part of white space only is no text of its own. */
  @Test
  public void testATextInPartsKeepsEachPart() throws Exception {
    final Path directory = Files.createTempDirectory("wikipedia");
    final Path input = Files.writeString(directory.resolve("input.xml"), """
        <m xmlns="http://www.mediawiki.org/xml/export-0.5/">
          <page><title> a<![CDATA[ ]]>b </title><id>1</id>
            <revision><timestamp>2001-01-21T02:12:21Z</timestamp><text xml:space="preserve"> </text></revision>
          </page>
        </m>
        """);
    final Path target = directory.resolve("target");
    try {
      WikipediaImport.main(new String[] {input.toString(), target.toString()});
      try (final Database<XmlResourceSession> database = Databases.openXmlDatabase(target);
          final XmlResourceSession session = database.beginResourceSession("shredded")) {
        final List<String> stored = XmlContent.of(session);
        assertTrue(stored.toString(), stored.contains("text | a b |"));
        assertTrue(stored.toString(), stored.contains("text | |"));
        assertFalse(stored.toString(), stored.stream().anyMatch(item -> item.contains("\\n")));
      }
    } finally {
      Databases.removeDatabase(target);
      Files.delete(input);
      Files.delete(directory);
    }
  }

  @Ignore
  @Test
  public void testWikipediaImport() throws Exception {
    Databases.removeDatabase(PATHS.PATH2.getFile());

    // Create necessary element nodes.
    final String NSP_URI = "";
    final XMLEventFactory eventFactory = XMLEventFactory.newInstance();
    final StartElement timestamp =
        eventFactory.createStartElement(new QName(NSP_URI, "timestamp", XMLConstants.DEFAULT_NS_PREFIX), null, null);
    final StartElement page =
        eventFactory.createStartElement(new QName(NSP_URI, "page", XMLConstants.DEFAULT_NS_PREFIX), null, null);
    final StartElement rev =
        eventFactory.createStartElement(new QName(NSP_URI, "revision", XMLConstants.DEFAULT_NS_PREFIX), null, null);
    final StartElement id =
        eventFactory.createStartElement(new QName(NSP_URI, "id", XMLConstants.DEFAULT_NS_PREFIX), null, null);
    final StartElement text =
        eventFactory.createStartElement(new QName(NSP_URI, "text", XMLConstants.DEFAULT_NS_PREFIX), null, null);

    // Create list.
    final List<StartElement> list = new LinkedList<StartElement>();
    list.add(timestamp);
    list.add(page);
    list.add(rev);
    list.add(id);
    list.add(text);

    // Invoke import.
    new WikipediaImport(WIKIPEDIA, PATHS.PATH2.getFile()).importData(WikipediaImport.DateBy.HOURS, list);
    XmlSerializer.main(PATHS.PATH2.getFile().toAbsolutePath().toString(),
        PATHS.PATH3.getFile().toAbsolutePath().toString());

    final StringBuilder actual = XmlTestHelper.readFile(PATHS.PATH3.getFile().toAbsolutePath(), false);
    final StringBuilder expected = XmlTestHelper.readFile(EXPECTED, false);
    assertEquals("XML files match", expected.toString(), actual.toString());
  }
}
