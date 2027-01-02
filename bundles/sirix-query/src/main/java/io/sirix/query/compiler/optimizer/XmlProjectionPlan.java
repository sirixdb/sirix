package io.sirix.query.compiler.optimizer;

import io.brackit.query.atomic.QNm;
import io.brackit.query.compiler.AST;
import io.brackit.query.compiler.optimizer.PredicateNode;
import io.brackit.query.util.path.Path;
import org.jspecify.annotations.Nullable;

import java.util.List;
import java.util.Objects;

/**
 * How a projection index can answer one XML expression (QRY-912).
 *
 * @param document the part of the expression that gives the document
 * @param routes the ways to answer it, the cheapest first; each needs its own fields of the index
 */
public record XmlProjectionPlan(AST document, List<Route> routes) {

  /** The property of an expression that carries its plan. */
  public static final String PROPERTY = "SIRIX_XML_PROJECTION_PLAN";

  /** The variable that {@link Route#rest} reads the rows from. */
  public static final QNm ROWS = new QNm("sirix-projection-rows");

  /**
   * What a use asks of the column of a field. Here the cell is read as a number by the rest of the
   * query.
   */
  public static final int NUMBER = 1;
  /** The text of the cell. */
  public static final int TEXT = 2;
  /** The text is compared or sorted in the column itself. */
  public static final int COMPARED_TEXT = 4;
  /** The values are added up or sorted as whole numbers in the column itself. */
  public static final int WHOLE_NUMBER = 8;
  /** The number is compared, sorted or added up in the column itself. */
  public static final int COMPARED_NUMBER = 16;

  /**
   * A field that a route reads.
   *
   * @param column the name of its column
   * @param use the union of what its uses ask of the column; 0 when only its presence counts
   */
  public record Field(String column, int use) {
  }

  /** One way to answer the expression. */
  public sealed interface Route permits Aggregate, Groups, Rows, Records {
    /** The path of the records. */
    Path<QNm> records();

    /** The fields the route reads. */
    List<Field> fields();

    /** The rows that count, or {@code null} for all. */
    @Nullable
    PredicateNode predicate();

    /** What is left to evaluate over the rows; {@code null} when the route gives the result itself. */
    @Nullable
    AST rest();
  }

  /**
   * One aggregate over the matching rows.
   *
   * @param column the column, or {@code null} to count rows
   */
  public record Aggregate(Path<QNm> records, List<Field> fields, @Nullable PredicateNode predicate, String function,
      @Nullable String column) implements Route {
    @Override
    public @Nullable AST rest() {
      return null;
    }
  }

  /**
   * One row for each group of records, with the key under {@code keyNames} and the aggregates after
   * it.
   */
  public record Groups(Path<QNm> records, List<Field> fields, @Nullable PredicateNode predicate, String[] keys,
      String[] keyNames, String[] functions, @Nullable String[] columns, String[] names, AST rest) implements Route {
    public Groups {
      Objects.requireNonNull(rest, "rest");
    }
  }

  /** One row for each matching record, with its fields under the names of their columns. */
  public record Rows(Path<QNm> records, List<Field> fields, @Nullable PredicateNode predicate,
      AST rest) implements Route {
    public Rows {
      Objects.requireNonNull(rest, "rest");
    }
  }

  /**
   * The matching records themselves, as nodes of the document.
   *
   * @param sortedBy the columns that give their order, or {@code null} for document order
   * @param limit how many are read at most, or -1
   */
  public record Records(Path<QNm> records, List<Field> fields, @Nullable PredicateNode predicate,
      String @Nullable [] sortedBy, boolean @Nullable [] descending, long limit, AST rest) implements Route {
    public Records {
      Objects.requireNonNull(rest, "rest");
    }
  }
}
