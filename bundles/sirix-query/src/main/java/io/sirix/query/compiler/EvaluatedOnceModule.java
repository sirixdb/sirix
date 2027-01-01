package io.sirix.query.compiler;

import io.brackit.query.QueryContext;
import io.brackit.query.QueryException;
import io.brackit.query.Tuple;
import io.brackit.query.atomic.QNm;
import io.brackit.query.atomic.Str;
import io.brackit.query.jdm.Expr;
import io.brackit.query.jdm.Item;
import io.brackit.query.jdm.Iter;
import io.brackit.query.jdm.Sequence;
import io.brackit.query.module.Module;
import io.brackit.query.module.StaticContext;
import io.brackit.query.module.Variables;
import io.brackit.query.sequence.ItemSequence;
import io.brackit.query.util.ExprUtil;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * A compiled updating query whose body answers a result that is complete ({@code spec: QRY-813}).
 *
 * <p>
 * Brackit reads the lazy result of an updating query to collect its updates, applies them and
 * returns the result it has read. Reading a lazy result again evaluates the query again, after the
 * commit. The items are kept here instead, so every later read finds what the only evaluation has
 * found.
 * </p>
 */
public final class EvaluatedOnceModule implements Module {

  private final Module module;
  private final Expr body;

  private EvaluatedOnceModule(final Module module, final Expr body) {
    this.module = module;
    this.body = new EvaluatedOnce(body);
  }

  /**
   * @param module a compiled query
   * @return {@code module} itself unless its body is an updating expression
   */
  public static Module of(final Module module) {
    final Expr body = module.getBody();
    return body != null && body.isUpdating()
        ? new EvaluatedOnceModule(module, body)
        : module;
  }

  @Override
  public Expr getBody() {
    return body;
  }

  @Override
  public String getTargetNS() {
    return module.getTargetNS();
  }

  @Override
  public void importModule(final Module imported) {
    module.importModule(imported);
  }

  @Override
  public List<Module> getImportedModules() {
    return module.getImportedModules();
  }

  @Override
  public void addOption(final QNm name, final Str value) {
    module.addOption(name, value);
  }

  @Override
  public Map<QNm, Str> getOptions() {
    return module.getOptions();
  }

  @Override
  public StaticContext getStaticContext() {
    return module.getStaticContext();
  }

  @Override
  public Variables getVariables() {
    return module.getVariables();
  }

  private record EvaluatedOnce(Expr updating) implements Expr {

    @Override
    public Sequence evaluate(final QueryContext context, final Tuple tuple) throws QueryException {
      final Sequence result = updating.evaluate(context, tuple);
      if (result == null || result instanceof Item) {
        return result;
      }
      final List<Item> items = new ArrayList<>();
      try (final Iter iterator = result.iterate()) {
        for (Item item = iterator.next(); item != null; item = iterator.next()) {
          items.add(item);
        }
      }
      return new ItemSequence(items.toArray(Item[]::new));
    }

    @Override
    public Item evaluateToItem(final QueryContext context, final Tuple tuple) throws QueryException {
      return ExprUtil.asItem(evaluate(context, tuple));
    }

    @Override
    public boolean isUpdating() {
      return true;
    }

    @Override
    public boolean isVacuous() {
      return updating.isVacuous();
    }
  }
}
