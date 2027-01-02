package io.sirix.durability;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.node.NodeKind;
import io.sirix.page.NamePage;
import io.sirix.service.xml.shredder.XmlShredder;
import io.sirix.settings.VersioningType;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

/**
 * FMT-505: a store in which each step must leave the type name alone. It starts with the empty
 * revision only, so that its first commit can be stopped as well, and goes back to that revision by
 * a revert and by a truncation.
 */
public final class XmlTypeNameHistory implements ModelledHistory {

  /** How many different steps there are. */
  public static final int STEPS = 7;

  private static final String RESOURCE = "resource";
  private static final String TYPE = "xs:untyped";
  private static final List<NodeKind> DICTIONARIES =
      List.of(NodeKind.ELEMENT, NodeKind.ATTRIBUTE, NodeKind.NAMESPACE, NodeKind.PROCESSING_INSTRUCTION);

  private final VersioningType versioning;
  private final int window;
  private final Path location;

  /** The text of each revision, the empty one first. */
  private final List<String> texts = new ArrayList<>(List.of(""));

  private int step;

  public XmlTypeNameHistory(final VersioningType versioning, final int window, final Path location) {
    this(versioning, window, location, 0);
  }

  private XmlTypeNameHistory(final VersioningType versioning, final int window, final Path location, final int steps) {
    this.versioning = versioning;
    this.window = window;
    this.location = location;
    step = steps;
  }

  @Override
  public void create() {
    Databases.createXmlDatabase(new DatabaseConfiguration(location));
    try (final Database<XmlResourceSession> database = Databases.openXmlDatabase(location)) {
      database.createResource(ResourceConfiguration.newBuilder(RESOURCE)
                                                   .versioningApproach(versioning)
                                                   .maxNumberOfRevisionsToRestore(window)
                                                   .build());
    }
  }

  @Override
  public String step() {
    try (final Database<XmlResourceSession> database = Databases.openXmlDatabase(location);
        final XmlResourceSession session = database.beginResourceSession(RESOURCE);
        final XmlNodeTrx writer = session.beginNodeTrx()) {
      final String text = "text " + step;
      switch (step++ % STEPS) {
        case 3 -> {
          writer.revertTo(0);
          load(writer, text);
          return "revert to the empty revision and load";
        }
        case 5 -> {
          writer.truncateTo(0);
          texts.subList(1, texts.size()).clear();
          return "truncate to the empty revision";
        }
        default -> {
          if (newestRevision() == 0) {
            load(writer, text);
            return "load";
          }
          writer.moveToFirstChild();
          writer.moveToFirstChild();
          writer.setValue(text);
          writer.commit();
          texts.add(text);
          return "change the text";
        }
      }
    }
  }

  private void load(final XmlNodeTrx writer, final String text) {
    writer.insertSubtreeAsFirstChild(XmlShredder.createStringReader("<r a='1' xmlns:p='u'>" + text + "<?t c?></r>"),
        XmlNodeTrx.Commit.No);
    writer.commit();
    texts.add(text);
  }

  @Override
  public void revertedElsewhere(final int revision) {
    texts.add(texts.get(revision));
  }

  @Override
  public int newestRevision() {
    return texts.size() - 1;
  }

  @Override
  public XmlTypeNameHistory continuedAt(final Path copy, final int newest) {
    final XmlTypeNameHistory continued = new XmlTypeNameHistory(versioning, window, copy, step);
    continued.texts.addAll(texts.subList(1, newest + 1));
    return continued;
  }

  @Override
  public int recoveredRevision(final Path crashed) {
    Databases.clearGlobalCaches();
    try (final Database<XmlResourceSession> database = Databases.openXmlDatabase(crashed);
        final XmlResourceSession session = database.beginResourceSession(RESOURCE)) {
      return session.getMostRecentRevisionNumber();
    }
  }

  /** Requires the one occurrence of the type name in revision 0, which has no node to ask. */
  public void typeNameOfTheEmptyRevision(final Path store) {
    try (final Database<XmlResourceSession> database = Databases.openXmlDatabase(store);
        final XmlResourceSession session = database.beginResourceSession(RESOURCE);
        final XmlNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx(0)) {
      final StorageEngineReader storage = reader.getStorageEngineReader();
      final NamePage names = storage.getNamePage(storage.getActualRevisionRootPage());
      for (final NodeKind kind : DICTIONARIES) {
        assertEquals(1, names.getCount(names.keyForName(TYPE, kind, storage), kind, storage), "names of " + kind);
      }
    }
  }

  @Override
  public long everyRevision(final Path store, final int newest, final String what, final boolean recovered) {
    Databases.clearGlobalCaches();
    try (final Database<XmlResourceSession> database = Databases.openXmlDatabase(store);
        final XmlResourceSession session = database.beginResourceSession(RESOURCE)) {
      assertEquals(newest, session.getMostRecentRevisionNumber(), what);
      for (int revision = 1; revision <= newest; revision++) {
        final String where = what + ", revision " + revision;
        try (final XmlNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx(revision)) {
          assertTrue(reader.moveToFirstChild(), where);
          assertEquals("r", reader.getName().getLocalName(), where);
          for (final NodeKind kind : DICTIONARIES) {
            assertEquals(1, reader.getNameCount(TYPE, kind), where + ", names of " + kind);
          }
          assertEquals(TYPE, reader.getType(), where);
          assertTrue(reader.moveToFirstChild(), where);
          assertEquals(texts.get(revision), reader.getValue(), where);
        }
      }
    }
    return newest;
  }

  @Override
  public Phrases.Use valuePageUse() {
    throw new UnsupportedOperationException("This store has no projection.");
  }
}
