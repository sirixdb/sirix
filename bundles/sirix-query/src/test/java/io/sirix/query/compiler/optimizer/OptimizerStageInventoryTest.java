package io.sirix.query.compiler.optimizer;

import io.brackit.query.compiler.AST;
import io.brackit.query.compiler.XQ;
import io.brackit.query.compiler.optimizer.Stage;
import io.brackit.query.module.StaticContext;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The optimizer document names the stages that a default {@link SirixOptimizer} runs, in order.
 *
 * <p>
 * When this test fails, a stage was added, removed, renamed or moved, or the join budget changed:
 * change the table <i>Stage inventory</i> of {@code docs/cost-based-optimizer-design.md} with it.
 * </p>
 */
@Verifies("CONV-108")
final class OptimizerStageInventoryTest {

  private static final String DOCUMENT = "docs/cost-based-optimizer-design.md";
  private static final String HEADING = "### Stage Inventory\n";
  private static final Pattern ROW =
      Pattern.compile("(?m)^\\| (\\d+) \\| `([^`]+)` \\| [^|]+ \\| (yes|no) \\| [^|]+ \\|$");
  private static final Pattern BUDGET = Pattern.compile("`sirix\\.optimizer\\.maxJoinRelations`, default (\\d+)");
  /** The class name of a stage written as a lambda differs from run to run. */
  private static final String LAMBDA = "SirixOptimizer lambda";

  @Test
  @DisplayName("the inventory lists every stage of the built pipeline, in order, and which ones the budget can skip")
  void inventoryIsTheBuiltPipeline() throws IOException {
    final List<String> built = new ArrayList<>();
    for (final Stage stage : new SirixOptimizer(null, null, null).getStages()) {
      built.add(row(built.size() + 1, nameOf(stage), stage instanceof BudgetSheddable));
    }

    final String inventory = inventory();
    final List<String> documented = new ArrayList<>();
    final Matcher rows = ROW.matcher(inventory);
    while (rows.find()) {
      documented.add(row(Integer.parseInt(rows.group(1)), rows.group(2), rows.group(3).equals("yes")));
    }

    assertEquals(String.join("\n", built), String.join("\n", documented), "The table Stage Inventory of " + DOCUMENT);
    // A row in another shape would be skipped above: the header and its rule are the only other lines.
    assertEquals(built.size() + 2, inventory.lines().filter(line -> line.startsWith("|")).count(), inventory);
  }

  @Test
  @DisplayName("the documented join budget is the number of join relations up to which every stage runs")
  void documentedBudgetIsTheBuiltBudget() throws IOException {
    final Matcher budget = BUDGET.matcher(inventory());
    assertTrue(budget.find(), "The section Stage Inventory states `sirix.optimizer.maxJoinRelations`, default N");
    final int documented = Integer.parseInt(budget.group(1));

    assertEquals(List.of("exploratory", "mandatory"), stagesRunFor(documented));
    assertEquals(List.of("mandatory"), stagesRunFor(documented + 1));
  }

  /**
   * The probes that run for a query of {@code relations} loops; the stages of the pipeline itself are
   * off.
   */
  private static List<String> stagesRunFor(final int relations) {
    final var optimizer = new SirixOptimizer(null, null, null);
    for (final Stage stage : optimizer.getStages()) {
      optimizer.disableStage(stage.getClass());
    }
    final List<String> run = new ArrayList<>();
    optimizer.addStageAt(optimizer.getStageCount(), new Exploratory(run));
    optimizer.addStageAt(optimizer.getStageCount(), new Mandatory(run));

    final AST query = new AST(XQ.FlowrExpr);
    for (int i = 0; i < relations; i++) {
      query.addChild(new AST(i % 2 == 0
          ? XQ.ForBind
          : XQ.Join));
    }
    optimizer.optimize(null, query);
    return run;
  }

  private static String row(final int position, final String name, final boolean sheddable) {
    return position + ". " + name + (sheddable
        ? " (join budget can skip it)"
        : "");
  }

  private static String nameOf(final Stage stage) {
    final String name = stage.getClass().getSimpleName();
    return name.contains("$$Lambda")
        ? LAMBDA
        : name;
  }

  /** The section of the document from the heading of the inventory to the next heading. */
  private static String inventory() throws IOException {
    final String text = Files.readString(repositoryRoot().resolve(DOCUMENT));
    final int start = text.indexOf(HEADING);
    assertTrue(start >= 0, DOCUMENT + " has a section Stage Inventory");
    final int end = Stream.of("\n## ", "\n### ", "\n---")
                          .mapToInt(mark -> text.indexOf(mark, start + HEADING.length()))
                          .filter(index -> index >= 0)
                          .min()
                          .orElse(text.length());
    return text.substring(start, end);
  }

  private static Path repositoryRoot() {
    Path directory = Path.of("").toAbsolutePath();
    while (directory != null && !Files.isRegularFile(directory.resolve(DOCUMENT))) {
      directory = directory.getParent();
    }
    assertNotNull(directory, "the repository that holds " + DOCUMENT);
    return directory;
  }

  private record Exploratory(List<String> run) implements BudgetSheddable {
    @Override
    public AST rewrite(final StaticContext context, final AST ast) {
      run.add("exploratory");
      return ast;
    }
  }

  private record Mandatory(List<String> run) implements Stage {
    @Override
    public AST rewrite(final StaticContext context, final AST ast) {
      run.add("mandatory");
      return ast;
    }
  }
}
