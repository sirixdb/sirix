package io.sirix.query.function.projection;

import io.brackit.query.QueryException;
import io.brackit.query.atomic.QNm;
import io.brackit.query.jdm.Item;
import io.brackit.query.jdm.Type;
import io.brackit.query.module.Namespaces;
import io.brackit.query.module.StaticContext;
import io.brackit.query.util.path.Path;
import io.brackit.query.util.path.Path.Axis;
import io.brackit.query.util.path.Path.Step;
import io.brackit.query.util.path.PathException;
import io.brackit.query.util.path.PathParser;
import io.sirix.access.trx.node.xml.XmlIndexController;
import io.sirix.api.ResourceSession;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.index.IndexDef;
import io.sirix.index.IndexDefs;
import io.sirix.index.projection.XmlProjectionFields;
import io.sirix.query.node.XmlDBNode;

import java.util.Collections;
import java.util.List;

/** Projection indexes over XML: names have namespaces, text has no type (QRY-911). */
public final class XmlProjectionDialect extends ProjectionDialect<XmlNodeReadOnlyTrx, XmlNodeTrx> {

  public static final XmlProjectionDialect INSTANCE = new XmlProjectionDialect();

  private XmlProjectionDialect() {}

  @Override
  String functionPrefix() {
    return "xn";
  }

  @Override
  IndexDef.DbType dbType() {
    return IndexDef.DbType.XML;
  }

  @Override
  XmlNodeReadOnlyTrx trx(final Item document) {
    return ((XmlDBNode) document).getTrx();
  }

  @Override
  ResourceSession<XmlNodeReadOnlyTrx, XmlNodeTrx> session(final Item document) {
    return trx(document).getResourceSession();
  }

  @Override
  Path<QNm> path(final StaticContext context, final String declared) {
    return path(context.getNamespaces(), declared);
  }

  /**
   * Parse the path of a record or field.
   *
   * @param namespaces the namespaces in scope
   * @param declared the path, which can begin with declarations of its own ({@code namespace p="…";})
   * @throws QueryException if the path is malformed, names a prefix that is not declared, or does not
   *         lead down from the document
   */
  public static Path<QNm> path(final Namespaces namespaces, final String declared) {
    final Path<QNm> parsed;
    try {
      parsed = Path.parse(declared, PathParser.Type.XML);
    } catch (final PathException malformed) {
      throw new QueryException(malformed, new QNm("The path '" + declared + "' is malformed"));
    }
    final Path<QNm> path = new Path<>();
    for (final Step<QNm> step : parsed.steps()) {
      final Axis axis = step.getAxis();
      switch (axis) {
        case CHILD -> path.child(elementName(step.getValue(), namespaces, declared));
        case DESC -> path.descendant(elementName(step.getValue(), namespaces, declared));
        case CHILD_ATTRIBUTE -> path.attribute(prefixedName(step.getValue(), namespaces, declared));
        case DESC_ATTRIBUTE -> path.descendantAttribute(prefixedName(step.getValue(), namespaces, declared));
        default -> throw new QueryException(new QNm("The path '" + declared
            + "' must lead from the document down to an element or attribute, for example /orders/order/@id"));
      }
    }
    return path;
  }

  private static QNm elementName(final QNm name, final Namespaces namespaces, final String declared) {
    final String defaultNamespace = namespaces.getDefaultElementNamespace();
    return name != null && name.getPrefix().isEmpty() && name.getNamespaceURI().isEmpty() && defaultNamespace != null
        ? new QNm(defaultNamespace, name.getLocalName())
        : prefixedName(name, namespaces, declared);
  }

  /**
   * A prefix that the path itself has bound in a {@code namespace p="…";} preamble keeps its
   * namespace.
   */
  private static QNm prefixedName(final QNm name, final Namespaces namespaces, final String declared) {
    if (name == null || name.getPrefix().isEmpty() || !name.getNamespaceURI().isEmpty()) {
      return name;
    }
    final String uri = namespaces.resolve(name.getPrefix());
    if (uri == null) {
      throw new QueryException(
          new QNm("The prefix '" + name.getPrefix() + "' in the path '" + declared + "' is not declared"));
    }
    return new QNm(uri, name.getPrefix(), name.getLocalName());
  }

  @Override
  boolean samePath(final Path<QNm> first, final Path<QNm> second) {
    return XmlProjectionFields.samePath(first, second);
  }

  @Override
  void requireFields(final List<String> declared, final List<Path<QNm>> fields) {
    for (int field = 1; field < fields.size(); field++) {
      for (int earlier = 0; earlier < field; earlier++) {
        if (samePath(fields.get(earlier), fields.get(field))) {
          throw new QueryException(new QNm("The field '" + declared.get(field) + "' is declared twice"));
        }
      }
    }
  }

  @Override
  List<Type> defaultTypes(final ResourceSession<XmlNodeReadOnlyTrx, XmlNodeTrx> session, final int revision,
      final List<Path<QNm>> fields) {
    return Collections.nCopies(fields.size(), Type.STR);
  }

  @Override
  void requireBuildable(final ResourceSession<XmlNodeReadOnlyTrx, XmlNodeTrx> session, final int revision,
      final Path<QNm> records, final List<Path<QNm>> fields, final List<Type> types) {
    try {
      XmlIndexController.requireXmlProjection(
          IndexDefs.createProjectionIdxDef(records, fields, types, 0, IndexDef.DbType.XML));
    } catch (final IllegalArgumentException refused) {
      throw new QueryException(refused, new QNm(refused.getMessage()));
    }
  }
}
