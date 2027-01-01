package io.sirix.query;

import io.brackit.query.atomic.QNm;
import io.brackit.query.jdm.Kind;
import io.brackit.query.jdm.node.Node;
import io.brackit.query.update.op.DeleteOp;
import io.brackit.query.update.op.InsertAttributesOp;
import io.brackit.query.update.op.OpType;
import io.brackit.query.update.op.RenameOp;
import io.brackit.query.update.op.ReplaceNodeOp;
import io.brackit.query.update.op.UpdateOp;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.query.node.XmlDBNode;
import org.jspecify.annotations.Nullable;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.List;

import static java.util.Objects.requireNonNull;

/**
 * An update of a stored XML node whose target is the node as the writer has it, so that the engine
 * plans, applies and normalizes on the completed writer tree and not on a cached revision.
 *
 * @param delegate the update as the query made it
 * @param target the node of the writer
 */
record StoredXmlUpdate(UpdateOp delegate, XmlDBNode target) implements UpdateOp {

  /**
   * The update on the writer. Updates of names and attributes keep the type of the engine, which
   * checks them against the state after all updates of the query (XQuery Update 1.0 §3.2.2) and looks
   * at the names they bring.
   *
   * @param update an update whose target is a stored node
   * @param writer the writer of the resource of that node
   * @return the same update on the node of the writer; one that does nothing if the writer has no
   *         such node
   */
  static UpdateOp on(final UpdateOp update, final XmlNodeTrx writer) {
    final XmlDBNode target = ((XmlDBNode) requireNonNull(update).getTarget()).writerView(writer);
    if (!target.isStored()) {
      return new StoredXmlUpdate(update, target);
    }
    final boolean attribute = target.getKind() == Kind.ATTRIBUTE;
    return switch (update) {
      case RenameOp rename -> new RenameOp(target, Payload.of(rename).name());
      case InsertAttributesOp insertion -> {
        final InsertAttributesOp onWriter = new InsertAttributesOp(target);
        Payload.of(insertion).nodes.forEach(node -> onWriter.addContent(node, SirixQueryContext.NODE_FACTORY));
        yield onWriter;
      }
      case ReplaceNodeOp replacement when attribute -> {
        final ReplaceNodeOp onWriter = new ReplaceNodeOp(target);
        Payload.of(replacement).nodes.forEach(node -> onWriter.addContent(node, SirixQueryContext.NODE_FACTORY));
        yield onWriter;
      }
      case DeleteOp _ when attribute -> new DeleteOp(target);
      default -> new StoredXmlUpdate(update, target);
    };
  }

  @Override
  public XmlDBNode getTarget() {
    return target;
  }

  @Override
  public OpType getType() {
    return delegate.getType();
  }

  @Override
  public void apply() {
    target.applyUpdate(delegate);
  }

  @Override
  public String toString() {
    return delegate.toString();
  }

  /**
   * What an update brings to its target. The engine does not say it, but it applies an update to any
   * node that it is given, and this one only takes notes.
   */
  private static final class Payload implements InvocationHandler {
    private final List<Node<?>> nodes = new ArrayList<>(1);
    private @Nullable QNm name;

    static Payload of(final UpdateOp update) {
      final Payload payload = new Payload();
      // The array is a constant for the builder of a native image, which finds the proxy by it.
      update.apply((Node<?>) Proxy.newProxyInstance(Node.class.getClassLoader(), new Class<?>[] {Node.class}, payload));
      return payload;
    }

    QNm name() {
      return requireNonNull(name);
    }

    @Override
    public @Nullable Object invoke(final Object proxy, final Method method, final Object[] arguments) {
      switch (method.getName()) {
        case "setName" -> name = (QNm) arguments[0];
        case "setAttribute", "insertBefore" -> nodes.add((Node<?>) arguments[0]);
        // neither a text nor an element, which the engine treats in ways of their own
        case "getKind" -> {
          return Kind.COMMENT;
        }
        case "isRoot" -> {
          return false;
        }
        case "delete" -> {
        }
        default -> throw new IllegalStateException("An update asks its target for " + method);
      }
      return null;
    }
  }
}
