/*
 * Copyright (c) 2027, SirixDB. All rights reserved.
 */
package io.sirix.losssearch;

import io.brackit.query.atomic.QNm;
import io.sirix.api.Database;
import io.sirix.api.Movement;
import io.sirix.api.ResourceSession;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.losssearch.Checker.Wrong;
import io.sirix.losssearch.Model.Node;
import io.sirix.losssearch.Model.Rec;
import io.sirix.service.xml.shredder.XmlShredder;

import java.io.OutputStream;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;

/** An XML history. */
final class XmlStory extends Story<XmlNodeReadOnlyTrx, XmlNodeTrx> {

  private static final String SPACE = "urn:p";
  /** URIs and prefixes: a prefix with two URIs, a URI with two prefixes, and the default namespace. */
  private static final String[] SPACES = {"{urn:p}p:", "{urn:p2}p:", "{urn:p}q:", "{http://www.example.com/a/long/space}x:",
      "{urn:d}:", "{urn:p2}w1:"};

  XmlStory(final Scenario plan, final String resource, final OutputStream file, final Model model) {
    super(plan, resource, file, model);
  }

  @Override
  ResourceSession<XmlNodeReadOnlyTrx, XmlNodeTrx> session(final Database<?> database) {
    return (XmlResourceSession) database.beginResourceSession(resource);
  }

  @Override
  void extraKeys(final Node element, final boolean anyOrder) {
    if (element.kind != Model.ELEMENT) {
      return;
    }
    int namespaces = 0;
    int attributes = 0;
    final List<Node> given = new ArrayList<>(element.extras);
    for (int i = 0; i < given.size(); i++) {
      w.moveTo(element.key);
      final boolean attribute = given.get(i).kind == Model.ATTRIBUTE;
      if (!(attribute
          ? w.moveToAttribute(attributes++)
          : w.moveToNamespace(namespaces++))) {
        throw new Wrong("element " + element.key + " lacks " + given.get(i).name);
      }
      Node extra = given.get(i);
      if (anyOrder && attribute) {
        final QNm stored = w.getName();
        final String name = '{' + stored.getNamespaceURI() + '}' + stored.getPrefix() + ':' + stored.getLocalName();
        extra = given.stream()
                     .filter(one -> one.name.equals(name))
                     .findFirst()
                     .orElseThrow(() -> new Wrong("element " + element.key + " has an attribute " + name));
        element.extras.set(i, extra);
      }
      extra.key = w.getNodeKey();
    }
    w.moveTo(element.key);
  }

  // -------------------------------------------------------------------------------------- new trees

  private static String plain(final String local) {
    return "{}:" + local;
  }

  private static QNm name(final String full) {
    final int end = full.indexOf('}');
    final int colon = full.indexOf(':', end);
    return new QNm(full.substring(1, end), full.substring(end + 1, colon), full.substring(colon + 1));
  }

  /** A new name, without a namespace unless the history has more than one. */
  private static String newName(final Random random, final boolean attribute) {
    final String local = Values.name(random, true);
    if (!Scenario.SPACES || random.nextInt(3) > 0) {
      return plain(local);
    }
    final String space = SPACES[random.nextInt(SPACES.length)];
    return attribute && prefix(space).isEmpty()
        ? plain(local)
        : space + local;
  }

  private static String uri(final String full) {
    return full.substring(1, full.indexOf('}'));
  }

  private static String prefix(final String full) {
    final int end = full.indexOf('}');
    return full.substring(end + 1, full.indexOf(':', end));
  }

  private static String local(final String full) {
    return full.substring(full.indexOf(':', full.indexOf('}')) + 1);
  }

  private static String written(final String full) {
    final String prefix = prefix(full);
    return prefix.isEmpty()
        ? local(full)
        : prefix + ':' + local(full);
  }

  /**
   * Whether an element can have this name of this kind, in the place of {@code old} or beside what it has: one start tag has
   * no expanded attribute name twice and no prefix with two URIs.
   */
  private static boolean fits(final Node element, final int kind, final String name, final Node old) {
    final boolean usesPrefix = kind != Model.ATTRIBUTE || !prefix(name).isEmpty();
    if (kind != Model.ELEMENT && usesPrefix && prefix(name).equals(prefix(element.name)) && !uri(name).equals(uri(element.name))) {
      return false;
    }
    for (final Node extra : element.extras) {
      if (extra == old) {
        continue;
      }
      if (extra.kind == Model.ATTRIBUTE) {
        if (kind == Model.ATTRIBUTE && uri(name).equals(uri(extra.name)) && local(name).equals(local(extra.name))) {
          return false;
        }
        if (usesPrefix && !prefix(extra.name).isEmpty() && prefix(name).equals(prefix(extra.name)) && !uri(name).equals(
            uri(extra.name))) {
          return false;
        }
      } else if (usesPrefix && prefix(name).equals(prefix(extra.name)) && (kind == Model.NAMESPACE || !uri(name).equals(
          uri(extra.name)))) {
        return false;
      }
    }
    return true;
  }

  /** Puts into a new tree the declarations that a parser needs, each at the element where it is not in force yet. */
  private static void declare(final Node element, final Map<String, String> outer) {
    final Map<String, String> spaces = new HashMap<>(outer);
    final List<Node> needed = new ArrayList<>();
    final List<Node> named = new ArrayList<>(element.extras);
    named.addFirst(element);
    for (final Node one : named) {
      final String prefix = prefix(one.name);
      final String uri = uri(one.name);
      if ((one.kind == Model.ELEMENT || !prefix.isEmpty()) && !uri.equals(spaces.put(prefix, uri))) {
        final Node declaration = new Node(Model.NAMESPACE, '{' + uri + '}' + prefix + ':', null);
        declaration.parent = element;
        needed.add(declaration);
      }
    }
    element.extras.addAll(0, needed);
    for (final Node child : element.children) {
      if (child.kind == Model.ELEMENT) {
        declare(child, spaces);
      }
    }
  }

  /** The text of a new tree. */
  private static String written(final Node tree) {
    if (Scenario.SPACES && tree.kind == Model.ELEMENT) {
      declare(tree, Map.of("", ""));
    }
    final StringBuilder text = new StringBuilder();
    write(tree, text);
    return text.toString();
  }

  private boolean big(final Random random) {
    return plan.scale == Scenario.Scale.TEXT && random.nextInt(4) == 0 || random.nextInt(400) == 0;
  }

  private static boolean text(final Node node) {
    return node != null && node.kind == Model.TEXT;
  }

  private static void add(final Node parent, final Node child) {
    child.parent = parent;
    parent.children.add(child);
  }

  private Node element(final Random random) {
    final Node node = new Node(Model.ELEMENT, newName(random, false), null);
    for (int i = random.nextInt(4); i > 1; i--) {
      final String name = newName(random, true);
      if (fits(node, Model.ATTRIBUTE, name, null)) {
        final Node attribute = new Node(Model.ATTRIBUTE, name, shortText(random).replaceAll("[\t\n]", "-"));
        attribute.parent = node;
        node.extras.add(attribute);
      }
    }
    return node;
  }

  private Node leaf(final Random random, final Node left) {
    final int kind = random.nextInt(12);
    if (kind < 6 && !text(left)) {
      return new Node(Model.TEXT, null, someText(random));
    }
    if (kind == 6) {
      return new Node(Model.COMMENT, null, "c" + random.nextInt(100));
    }
    if (kind == 7) {
      return new Node(Model.PI, plain("pi" + random.nextInt(4)), "d" + random.nextInt(100));
    }
    return element(random);
  }

  private Node tree(final Random random, final int size, final int depth) {
    final Node node = element(random);
    int left = size - 1;
    while (left > 0) {
      final int part = random.nextInt(4) == 0
          ? 1 + random.nextInt(left)
          : 1;
      add(node, part == 1 || depth > 12
          ? leaf(random, node.children.isEmpty()
              ? null
              : node.children.getLast())
          : tree(random, part, depth + 1));
      left -= part;
    }
    return node;
  }

  private static String escape(final String text) {
    return text.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;").replace("\"", "&quot;");
  }

  private static void write(final Node node, final StringBuilder text) {
    final String local = node.name == null
        ? null
        : written(node.name);
    switch (node.kind) {
      case Model.ELEMENT -> {
        text.append('<').append(local);
        for (final Node extra : node.extras) {
          final String name = written(extra.name);
          if (extra.kind == Model.NAMESPACE) {
            text.append(prefix(extra.name).isEmpty()
                ? " xmlns"
                : " xmlns:" + prefix(extra.name)).append("=\"").append(uri(extra.name)).append('"');
          } else {
            text.append(' ').append(name).append("=\"").append(escape((String) extra.value)).append('"');
          }
        }
        text.append('>');
        for (final Node child : node.children) {
          write(child, text);
        }
        text.append("</").append(local).append('>');
      }
      case Model.TEXT -> text.append(escape((String) node.value));
      case Model.COMMENT -> text.append("<!--").append(node.value).append("-->");
      default -> text.append("<?").append(local).append(' ').append(node.value).append("?>");
    }
  }

  private int size() {
    return switch (plan.scale) {
      case TINY -> 40;
      case MIDDLE -> 1_500;
      case ARRAY -> 10_000;
      case TEXT -> 120;
      case HUGE -> 6_000;
    };
  }

  @Override
  void begin(final Random random) {
    if (Scenario.FORMS) {
      final Node rows = new Node(Model.ELEMENT, plain("r"), null);
      for (int i = random.nextInt(size() / 6 + 1); i >= 0; i--) {
        add(rows, row(random));
      }
      importAt(random, rows, model.document, 0);
      return;
    }
    final Node root = tree(random, 2 + random.nextInt(size()), 0);
    importAt(random, root, model.document, 0);
  }

  // ----------------------------------------------------------------------------------- the changes

  /** An element with the fields that a projection index reads, as attributes and as elements with a text. */
  private Node row(final Random random) {
    final Node row = new Node(Model.ELEMENT, plain("e"), null);
    for (final String name : new String[] {"id", "s"}) {
      if (random.nextInt(8) != 0) {
        final Node attribute = new Node(Model.ATTRIBUTE, plain(name), name.equals("id")
            ? String.valueOf(random.nextInt(1_000))
            : "w" + random.nextInt(60));
        attribute.parent = row;
        row.extras.add(attribute);
      }
    }
    for (final String name : new String[] {"s", "b", "n", "d", "c"}) {
      final int chance = random.nextInt(24);
      for (int times = chance < 3
          ? 0
          : chance < 5
              ? 2
              : 1; times > 0; times--) {
        final Node field = new Node(Model.ELEMENT, plain(name), null);
        if (random.nextInt(20) != 0) {
          add(field, new Node(Model.TEXT, null, switch (name) {
            case "b" -> new String[] {"true", "false", "1", "0", "no"}[random.nextInt(5)];
            case "n" -> String.valueOf(Values.number(random));
            case "d", "c" -> String.valueOf(random.nextInt(4_000) * 0.25);
            default -> shortText(random);
          }));
        }
        add(row, field);
      }
    }
    return row;
  }

  @Override
  void edit(final Random random) {
    if (Scenario.FORMS && random.nextInt(4) == 0) {
      final Node root = model.document.children.getFirst();
      if (root.kind == Model.ELEMENT) {
        importAt(random, row(random), root, random.nextBoolean()
            ? root.children.size()
            : random.nextInt(root.children.size() + 1));
        return;
      }
    }
    if (Scenario.CALLS) {
      switch (random.nextInt(10)) {
        case 0, 1 -> {
          replace(random);
          return;
        }
        case 2 -> {
          trace("as one change:");
          w.beginAtomicOperation();
          for (int i = 1 + random.nextInt(4); i > 0; i--) {
            single(random);
          }
          w.endAtomicOperation();
          return;
        }
        default -> {
          // an edit as in the other histories
        }
      }
    }
    single(random);
  }

  /** An element in the place of another one, out of a text or out of an older revision. */
  private void replace(final Random random) {
    pending();
    w.awaitPendingAsyncCommit();
    final Node old = pick(random, at -> at.kind == Model.ELEMENT && at.parent != model.document && at.children.size() < 40);
    if (old == null) {
      return;
    }
    final int from = model.head() == 0
        ? 0
        : random.nextInt(2 * model.head()) + 1 - model.head();
    final Rec[] records = model.revisions.get(Math.max(0, from)).records();
    final Rec chosen = records.length == 0
        ? null
        : records[random.nextInt(records.length)];
    final Node fresh;
    final boolean parsed = chosen == null || chosen.kind() != Model.ELEMENT || chosen.descendants() > 300;
    if (parsed) {
      fresh = tree(random, 1 + random.nextInt(20), 1);
      final String text = written(fresh);
      trace("replace " + old.key + " by " + Model.brief(text));
      w.moveTo(old.key);
      w.replaceNode(XmlShredder.createStringReader(text));
    } else {
      fresh = subtree(records, chosen);
      trace("replace " + old.key + " by " + chosen.key() + " of revision " + from);
      w.moveTo(old.key);
      try (XmlNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx(from)) {
        reader.moveTo(chosen.key());
        w.replaceNode(reader);
      }
    }
    final int revision = pending();
    final Node parent = old.parent;
    arrived(fresh, parent, detach(old, revision), parsed);
  }

  private void single(final Random random) {
    switch (random.nextInt(16)) {
      case 0, 1, 2 -> insert(random);
      case 3, 4 -> {
        final Node parent = pick(random, at -> at.kind == Model.ELEMENT);
        if (parent != null) {
          final int most = plan.scale == Scenario.Scale.ARRAY
              ? 2_000
              : plan.scale == Scenario.Scale.TINY
                  ? 12
                  : 60;
          importAt(random, tree(random, 1 + random.nextInt(most), 1), parent,
              random.nextInt(parent.children.size() + 1));
        }
      }
      case 5, 6, 7 -> set(random);
      case 8 -> rename(random);
      case 9, 10 -> remove(random);
      case 11 -> move(random);
      case 12 -> copy(random);
      case 13, 14 -> attribute(random);
      default -> mergeText(random);
    }
  }

  private static final int FIRST = 0;
  private static final int RIGHT = 1;
  private static final int LEFT = 2;

  private int how(final Random random, final Node parent, final int at) {
    final int children = parent.children.size();
    if (at == 0 && (children == 0 || random.nextBoolean())) {
      w.moveTo(parent.key);
      return FIRST;
    }
    if (at > 0 && (at == children || random.nextBoolean())) {
      w.moveTo(parent.children.get(at - 1).key);
      return RIGHT;
    }
    w.moveTo(parent.children.get(at).key);
    return LEFT;
  }

  private void importAt(final Random random, final Node node, final Node parent, final int at) {
    final String text = written(node);
    final int how = how(random, parent, at);
    trace("import " + (text.length() < Integer.getInteger("loss.long", 3_000)
        ? text
        : Model.brief(text)) + " at " + at + " of " + parent.key + " as " + how);
    final var reader = XmlShredder.createStringReader(text);
    switch (how) {
      case FIRST -> w.insertSubtreeAsFirstChild(reader, XmlNodeTrx.Commit.No);
      case RIGHT -> w.insertSubtreeAsRightSibling(reader, XmlNodeTrx.Commit.No);
      default -> w.insertSubtreeAsLeftSibling(reader, XmlNodeTrx.Commit.No);
    }
    arrived(node, parent, at, true);
  }

  private void insert(final Random random) {
    final Node parent = pick(random, at -> at.kind == Model.ELEMENT);
    if (parent == null) {
      return;
    }
    final int at = random.nextInt(parent.children.size() + 1);
    Node node = leaf(random, null);
    if (node.kind == Model.TEXT && (at > 0 && text(parent.children.get(at - 1)) || at < parent.children.size() && text(
        parent.children.get(at)))) {
      node = new Node(Model.COMMENT, null, "instead");
    }
    if (node.kind == Model.ELEMENT) {
      node.extras.clear();
    }
    final int how = how(random, parent, at);
    trace("insert kind " + node.kind + ' ' + node.name + '=' + Model.brief(node.value) + " at " + at + " of "
        + parent.key + " as " + how);
    final String value = (String) node.value;
    switch (node.kind) {
      case Model.TEXT -> {
        switch (how) {
          case FIRST -> w.insertTextAsFirstChild(value);
          case RIGHT -> w.insertTextAsRightSibling(value);
          default -> w.insertTextAsLeftSibling(value);
        }
      }
      case Model.COMMENT -> {
        switch (how) {
          case FIRST -> w.insertCommentAsFirstChild(value);
          case RIGHT -> w.insertCommentAsRightSibling(value);
          default -> w.insertCommentAsLeftSibling(value);
        }
      }
      case Model.PI -> {
        final String target = name(node.name).getLocalName();
        switch (how) {
          case FIRST -> w.insertPIAsFirstChild(target, value);
          case RIGHT -> w.insertPIAsRightSibling(target, value);
          default -> w.insertPIAsLeftSibling(target, value);
        }
      }
      default -> {
        final QNm name = name(node.name);
        switch (how) {
          case FIRST -> w.insertElementAsFirstChild(name);
          case RIGHT -> w.insertElementAsRightSibling(name);
          default -> w.insertElementAsLeftSibling(name);
        }
      }
    }
    arrived(node, parent, at, false);
  }

  /** A text beside a text becomes part of it. */
  private void mergeText(final Random random) {
    final Node node = pick(random, XmlStory::text);
    if (node == null) {
      return;
    }
    final String more = shortText(random);
    final boolean right = random.nextBoolean();
    trace("insert text beside text " + node.key + ' ' + Model.brief(more) + (right
        ? " right"
        : " left"));
    w.moveTo(node.key);
    if (right) {
      w.insertTextAsRightSibling(more);
    } else {
      w.insertTextAsLeftSibling(more);
    }
    final int revision = pending();
    node.value = right
        ? node.value + more
        : more + node.value;
    node.wrote(revision);
  }

  private void set(final Random random) {
    final Node node = pick(random, at -> at.value != null && at.kind != Model.NAMESPACE);
    if (node == null) {
      return;
    }
    final String value = node.kind == Model.COMMENT || node.kind == Model.PI
        ? "v" + random.nextInt(1_000)
        : someText(random);
    if (value.equals(node.value)) {
      return;
    }
    trace("set " + node.key + " from " + Model.brief(node.value) + " to " + Model.brief(value));
    w.moveTo(node.key);
    w.setValue(value);
    final int revision = pending();
    node.value = value;
    node.wrote(revision);
  }

  private void rename(final Random random) {
    final Node node = pick(random, at -> at.name != null && at.kind != Model.NAMESPACE);
    if (node == null) {
      return;
    }
    final String name = node.kind == Model.PI
        ? plain(Values.name(random, true))
        : newName(random, node.kind == Model.ATTRIBUTE);
    if (name.equals(node.name) || node.kind != Model.PI && !fits(node.kind == Model.ATTRIBUTE
        ? node.parent
        : node, node.kind, name, node)) {
      return;
    }
    trace("rename " + node.key + " from " + Model.brief(node.name) + " to " + Model.brief(name));
    w.moveTo(node.key);
    w.setName(name(name));
    final int revision = pending();
    node.name = name;
    node.wrote(revision);
  }

  private void attribute(final Random random) {
    final Node element = pick(random, at -> at.kind == Model.ELEMENT);
    if (element == null) {
      return;
    }
    if (!element.extras.isEmpty() && random.nextInt(3) == 0) {
      final Node gone = element.extras.get(random.nextInt(element.extras.size()));
      trace("remove " + gone.key + ' ' + gone.name + " of " + element.key);
      w.moveTo(gone.key);
      w.remove();
      final int revision = pending();
      element.extras.remove(gone);
      gone.parent = null;
      element.stamp(revision);
      return;
    }
    final Node fresh;
    final int kind = random.nextInt(Scenario.SPACES
        ? 3
        : 8);
    int at = element.extras.size();
    if (kind == 0) {
      fresh = new Node(Model.NAMESPACE, Scenario.SPACES
          ? SPACES[random.nextInt(SPACES.length)]
          : "{" + SPACE + "}p:", null);
      if (!fits(element, Model.NAMESPACE, fresh.name, null)) {
        return;
      }
      at = (int) element.extras.stream().filter(extra -> extra.kind == Model.NAMESPACE).count();
      w.moveTo(element.key);
      w.insertNamespace(name(fresh.name), Movement.NONE);
    } else {
      final String name = newName(random, true);
      if (!fits(element, Model.ATTRIBUTE, name, null)) {
        return;
      }
      fresh = new Node(Model.ATTRIBUTE, name, shortText(random));
      w.moveTo(element.key);
      w.insertAttribute(name(name), (String) fresh.value, Movement.NONE);
    }
    fresh.key = w.getNodeKey();
    trace("insert " + fresh.key + ' ' + fresh.name + '=' + Model.brief(fresh.value) + " into " + element.key);
    final int revision = pending();
    fresh.parent = element;
    fresh.created(revision);
    element.extras.add(at, fresh);
    element.stamp(revision);
    all.add(fresh);
  }

  private String someText(final Random random) {
    return readable(Values.xmlText(random, big(random)));
  }

  private String shortText(final Random random) {
    return readable(Values.xmlText(random, false));
  }

  private String readable(final String text) {
    if (!Scenario.AVOID || !plan.textCompression || text.length() <= 400) {
      return text;
    }
    return text.substring(0, Character.isHighSurrogate(text.charAt(399))
        ? 399
        : 400).strip() + '.';
  }

  /** Takes a node out; two texts that meet become one. */
  private void takeOut(final Node node, final int revision) {
    final Node parent = node.parent;
    final int at = detach(node, revision);
    if (at > 0 && at < parent.children.size()) {
      final Node left = parent.children.get(at - 1);
      final Node right = parent.children.get(at);
      if (text(left) && text(right)) {
        detach(right, revision);
        left.value = (String) left.value + right.value;
        left.wrote(revision);
      }
    }
  }

  private void remove(final Random random) {
    final Node node = pick(random, at -> at.kind < Model.ATTRIBUTE && (at.parent != model.document || random.nextInt(50)
        == 0) && (at.children.size() < 40 || random.nextInt(8) == 0));
    if (node == null) {
      return;
    }
    if (Scenario.AVOID && text(node.left()) && text(node.right())
        && model.indexes.stream().anyMatch(index -> index.type().equals("CAS"))) {
      return;
    }
    trace("remove " + node.key + " kind " + node.kind + " with " + node.children.size() + " children");
    w.moveTo(node.key);
    w.remove();
    takeOut(node, pending());
  }

  private void move(final Random random) {
    final Node node = pick(random, at -> at.kind == Model.ELEMENT && at.parent != model.document);
    final Node parent = node == null
        ? null
        : pick(random, at -> at.kind == Model.ELEMENT && !at.within(node));
    if (parent == null) {
      return;
    }
    final int at = random.nextInt(parent.children.size() + 1);
    final int old = node.index();
    if (parent == node.parent && (at == old || at == old + 1)) {
      return;
    }
    final Node before = at > 0
        ? parent.children.get(at - 1)
        : null;
    if (text(node.left()) && text(node.right()) && (before == node.right() || before == node.left())) {
      return;
    }
    final int how = at == 0
        ? FIRST
        : RIGHT;
    trace("move " + node.key + " from " + old + " of " + node.parent.key + " to " + at + " of " + parent.key);
    if (how == FIRST) {
      w.moveTo(parent.key);
      w.moveSubtreeToFirstChild(node.key);
    } else if (Scenario.CALLS && at < parent.children.size() && random.nextBoolean()) {
      w.moveTo(parent.children.get(at).key);
      w.moveSubtreeToLeftSibling(node.key);
    } else {
      w.moveTo(before.key);
      w.moveSubtreeToRightSibling(node.key);
    }
    final int revision = pending();
    takeOut(node, revision);
    attach(node, parent, before == null
        ? 0
        : before.index() + 1, revision, false);
  }

  private void copy(final Random random) {
    pending();
    w.awaitPendingAsyncCommit();
    final int from = model.head() == 0
        ? 0
        : 1 + random.nextInt(model.head());
    final Rec[] records = model.revisions.get(from).records();
    if (records.length == 0) {
      return;
    }
    final Rec chosen = records[random.nextInt(records.length)];
    final Node parent = pick(random, at -> at.kind == Model.ELEMENT);
    if (parent == null || chosen.kind() != Model.ELEMENT || chosen.descendants() > 300) {
      return;
    }
    final Node node = subtree(records, chosen);
    final int at = random.nextInt(parent.children.size() + 1);
    trace("copy " + chosen.key() + " of revision " + from + " to " + at + " of " + parent.key);
    final int how = how(random, parent, at);
    try (XmlNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx(from)) {
      reader.moveTo(chosen.key());
      switch (how) {
        case FIRST -> w.copySubtreeAsFirstChild(reader);
        case RIGHT -> w.copySubtreeAsRightSibling(reader);
        default -> w.copySubtreeAsLeftSibling(reader);
      }
    }
    arrived(node, parent, at, false);
  }

  private static Node subtree(final Rec[] records, final Rec root) {
    final Map<Long, Node> nodes = new HashMap<>();
    Node top = null;
    for (final Rec rec : records) {
      if (rec == root || nodes.containsKey(rec.parent())) {
        final Node node = new Node(rec.kind(), rec.name(), rec.value());
        nodes.put(rec.key(), node);
        if (rec == root) {
          top = node;
        } else if (rec.kind() >= Model.ATTRIBUTE) {
          node.parent = nodes.get(rec.parent());
          node.parent.extras.add(node);
        } else {
          add(nodes.get(rec.parent()), node);
        }
      }
    }
    return top;
  }
}
