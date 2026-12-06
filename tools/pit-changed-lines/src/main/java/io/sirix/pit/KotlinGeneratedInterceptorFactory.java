package io.sirix.pit;

import java.nio.file.Path;
import java.util.Optional;
import org.pitest.mutationtest.build.InterceptorParameters;
import org.pitest.mutationtest.build.MutationInterceptor;
import org.pitest.mutationtest.build.MutationInterceptorFactory;
import org.pitest.plugin.Feature;
import org.pitest.plugin.FeatureParameter;

/**
 * Activates {@link KotlinGeneratedInterceptor} as PIT's {@code KOTLINGENERATED} feature (CONV-205).
 *
 * <pre>
 * features = ["+KOTLINGENERATED(file[/path/to/generated-census.jsonl])"]
 * </pre>
 *
 * <p>
 * {@code file} is required and is the feature's only parameter, for the reason
 * {@link ChangedLineInterceptorFactory} gives: PIT 1.25.5 reads a feature's first parameter only.
 * A filter that removed mutants without recording them would hide them from the lane's results.
 */
public final class KotlinGeneratedInterceptorFactory implements MutationInterceptorFactory {

  private static final FeatureParameter FILE = FeatureParameter.named("file")
                                                               .withDescription(
                                                                   "Path of the census of removed mutants (required)");

  @Override
  public String description() {
    return "Removes mutants of the Kotlin compiler's null-safety and coroutine machinery";
  }

  @Override
  public Feature provides() {
    return Feature.named("KOTLINGENERATED")
                  .withDescription("Removes mutants of the closed list of Kotlin compiler-generated "
                      + "instruction shapes (CONV-205) and records each one")
                  .withParameter(FILE);
  }

  @Override
  public MutationInterceptor createInterceptor(final InterceptorParameters parameters) {
    final Optional<String> file = parameters.getString(FILE);
    if (file.isEmpty() || file.get().isBlank()) {
      throw new IllegalArgumentException("KOTLINGENERATED needs file[<path>]: where to record removed mutants");
    }
    return new KotlinGeneratedInterceptor(RestrictionCensus.at(Path.of(file.get())));
  }
}
