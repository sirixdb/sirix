package io.sirix.service.validtime;

import static java.util.Objects.requireNonNull;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.service.xml.shredder.XmlShredder;
import io.sirix.spec.Verifies;
import io.sirix.utils.SirixFiles;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.lifecycle.AfterContainer;
import net.jqwik.api.lifecycle.BeforeContainer;
import org.jspecify.annotations.Nullable;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.TreeMap;

/**
 * Random elements and patches against a plain tree. The names come from a small pool, so that most
 * paths lead somewhere. The prefixes {@code p} and {@code q} are declared for the namespaces
 * {@code urn:p} and {@code urn:q} outside the record.
 */
@Verifies("VTP-203")
final class XmlValidTimeSplitPatchProperty {
  private static final List<String> NAMES = List.of("a", "b", "p:a");
  private static final List<String> VALUES = List.of("", "x", "y", "1 2");
  private static final List<String> OPERATIONS = List.of("add", "add", "replace", "remove", "test");
  // jqwik calls open() before the properties; NullAway does not recognize that lifecycle.
  @SuppressWarnings("NullAway.Init")
  private static Path directory;
  @SuppressWarnings("NullAway.Init")
  private static XmlRecords records;

  @BeforeContainer
  static void open() throws IOException {
    directory = Files.createTempDirectory("valid-time-split-xml-patch");
    records = new XmlRecords(directory.resolve("database"), "<r xmlns:p='urn:p'><q:x xmlns:q='urn:q'/></r>");
  }

  @AfterContainer
  static void close() {
    records.close();
    SirixFiles.recursiveRemove(directory);
  }

  /** An element of the model; a text child is a {@link String}, and no two of them are neighbours. */
  private static final class Element {
    private final String name;
    private final TreeMap<String, String> attributes = new TreeMap<>();
    private final List<Object> children = new ArrayList<>();

    Element(final String name) {
      this.name = name;
    }

    List<Element> named(final String step) {
      final List<Element> found = new ArrayList<>();
      for (final Object child : children) {
        if (child instanceof final Element element && element.name.equals(step)) {
          found.add(element);
        }
      }
      return found;
    }

    /** The text, or {@code null} if there is any other child. */
    @Nullable
    String text() {
      return children.isEmpty()
          ? ""
          : children.size() == 1 && children.getFirst() instanceof final String text
              ? text
              : null;
    }

    void setText(final String text) {
      children.clear();
      if (!text.isEmpty()) {
        children.add(text);
      }
    }

    void remove(final Element child) {
      final int index = children.indexOf(child);
      children.remove(index);
      if (index > 0 && index < children.size() && children.get(index - 1) instanceof final String before
          && children.get(index) instanceof final String after) {
        children.set(index - 1, before + after);
        children.remove(index);
      }
    }

    @Override
    public String toString() {
      final StringBuilder xml = new StringBuilder("<").append(name);
      attributes.forEach(
          (attribute, value) -> xml.append(' ').append(attribute).append("='").append(value).append('\''));
      xml.append('>');
      children.forEach(xml::append);
      return xml.append("</").append(name).append('>').toString();
    }
  }

  private static Element element(final Random random, final String name, final int depth) {
    final Element element = new Element(name);
    for (final String attribute : NAMES) {
      if (random.nextInt(3) == 0) {
        element.attributes.put(attribute, VALUES.get(random.nextInt(VALUES.size())));
      }
    }
    boolean isAfterText = false;
    for (int size = random.nextInt(4); size > 0; size--) {
      isAfterText = !isAfterText && random.nextInt(3) == 0;
      element.children.add(isAfterText
          ? "text"
          : depth == 0
              ? new Element("c")
              : element(random, NAMES.get(random.nextInt(NAMES.size())), depth - 1));
    }
    return element;
  }

  record Operation(String op, List<String> steps, String value) {
    /** The path as a patch spells it, by namespace instead of prefix. */
    String path() {
      return String.join("/", steps).replace("p:", "Q{urn:p}");
    }

    @Override
    public String toString() {
      return "{\"op\":\"" + op + "\",\"path\":\"" + path() + "\"" + (op.equals("remove")
          ? "}"
          : ",\"value\":\"" + value + "\"}");
    }
  }

  private static List<Operation> patch(final Random random) {
    final List<Operation> operations = new ArrayList<>();
    for (int size = 1 + random.nextInt(5); size > 0; size--) {
      final List<String> steps = new ArrayList<>();
      for (int length = 1 + random.nextInt(3); length > 0; length--) {
        steps.add((length == 1 && random.nextInt(3) == 0
            ? "@"
            : "") + NAMES.get(random.nextInt(NAMES.size())));
      }
      operations.add(new Operation(OPERATIONS.get(random.nextInt(OPERATIONS.size())), steps,
          VALUES.get(random.nextInt(VALUES.size()))));
    }
    return operations;
  }

  private static boolean apply(final Element record, final Operation operation) {
    Element parent = record;
    for (final String step : operation.steps.subList(0, operation.steps.size() - 1)) {
      final List<Element> found = parent.named(step);
      if (found.size() != 1) {
        return false;
      }
      parent = found.getFirst();
    }
    final String step = operation.steps.getLast();
    if (step.startsWith("@")) {
      final String name = step.substring(1);
      final String before = parent.attributes.get(name);
      return switch (operation.op) {
        case "test" -> operation.value.equals(before);
        case "remove" -> parent.attributes.remove(name) != null;
        default -> {
          final boolean applies = before != null || operation.op.equals("add");
          if (applies) {
            parent.attributes.put(name, operation.value);
          }
          yield applies;
        }
      };
    }
    final List<Element> found = parent.named(step);
    if (found.isEmpty() && operation.op.equals("add")) {
      final Element added = new Element(step);
      added.setText(operation.value);
      parent.children.add(added);
      return true;
    }
    if (found.size() != 1) {
      return false;
    }
    final Element only = found.getFirst();
    if (operation.op.equals("remove")) {
      parent.remove(only);
      return true;
    }
    if (only.text() == null) {
      return false;
    }
    if (operation.op.equals("test")) {
      return operation.value.equals(only.text());
    }
    only.setText(operation.value);
    return true;
  }

  /** Reads an element back into the model and remembers the node key of each. */
  private static Element read(final XmlNodeReadOnlyTrx rtx, final long nodeKey, final Map<Element, Long> keys) {
    rtx.moveTo(nodeKey);
    final Element element = new Element(name(rtx));
    keys.put(element, nodeKey);
    for (int i = 0, count = rtx.getAttributeCount(); i < count; i++) {
      rtx.moveToAttribute(i);
      element.attributes.put(name(rtx), rtx.getValue());
      rtx.moveTo(nodeKey);
    }
    for (final long child : StoredXml.childKeys(rtx, nodeKey)) {
      rtx.moveTo(child);
      element.children.add(rtx.isText()
          ? rtx.getValue()
          : read(rtx, child, keys));
    }
    return element;
  }

  private static String name(final XmlNodeReadOnlyTrx rtx) {
    assertEquals(rtx.getName().getPrefix().isEmpty()
        ? ""
        : "urn:p", rtx.getName().getNamespaceURI());
    return (rtx.getName().getPrefix().isEmpty()
        ? ""
        : rtx.getName().getPrefix() + ":") + rtx.getName().getLocalName();
  }

  @Property(tries = 1000)
  void aPatchDoesWhatItDoesToAPlainTree(@ForAll final long seed) {
    final Random random = new Random(seed);
    final String text = element(random, "c", 3).toString();
    final List<Operation> operations = patch(random);
    final XmlNodeTrx wtx = records.wtx;
    wtx.moveTo(1);
    wtx.insertSubtreeAsFirstChild(XmlShredder.createStringReader(text.replaceFirst("<c", "<c xmlns:p='urn:p'")),
        XmlNodeTrx.Commit.No);
    final long record = wtx.getNodeKey();
    try {
      final Map<Element, Long> keys = new IdentityHashMap<>();
      final Element model = read(wtx, record, keys);
      Operation refused = null;
      int number = 0;
      for (final Operation operation : operations) {
        number++;
        if (!apply(model, operation)) {
          refused = operation;
          break;
        }
      }
      final ValidTimeSplitPatch patch = ValidTimeSplitPatch.forXml(operations.toString());
      if (refused == null) {
        patch.applyTo(wtx, record);
      } else {
        final ValidTimeSplitException refusal =
            assertThrows(ValidTimeSplitException.class, () -> patch.applyTo(wtx, record));
        assertEquals(ValidTimeSplitError.VTP0007, refusal.getCode());
        assertTrue(String.valueOf(refusal.getMessage()).contains("operation " + number + " "), refusal.getMessage());
      }

      final Map<Element, Long> keysAfter = new IdentityHashMap<>();
      final Element stored = read(wtx, record, keysAfter);
      assertEquals(model.toString(), stored.toString());
      assertSameKeys(model, keys, stored, keysAfter);
    } finally {
      wtx.moveTo(record);
      wtx.remove();
    }
  }

  /** An element of the model that was there before has the node key that it had. */
  private static void assertSameKeys(final Element model, final Map<Element, Long> before, final Element stored,
      final Map<Element, Long> after) {
    if (before.containsKey(model)) {
      assertEquals(before.get(model), after.get(stored), model::toString);
    } else {
      assertTrue(requireNonNull(after.get(stored)) > Collections.max(before.values()), "a new element has a new key");
    }
    for (int i = 0; i < model.children.size(); i++) {
      if (model.children.get(i) instanceof final Element child) {
        assertSameKeys(child, before, (Element) stored.children.get(i), after);
      }
    }
  }
}
