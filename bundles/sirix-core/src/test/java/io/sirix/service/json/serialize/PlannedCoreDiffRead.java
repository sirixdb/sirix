package io.sirix.service.json.serialize;

import org.junit.jupiter.api.condition.EnabledIf;

import java.lang.annotation.Documented;
import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/**
 * Marks a spec-derived case of the diff-annotated read whose behaviour is not implemented yet, and
 * names the requirements it verifies. A planned case is no evidence, so it carries no
 * {@code @Verifies} (CONV-401). Until it is enabled, these requirement IDs are the traceability
 * link, as the planned marks of the other specifications are.
 *
 * <p>
 * The gate is {@link CoreDiffReadFeature}, the core counterpart of the switch the REST conformance
 * cases of the same requirements use. A case that runs without the boundary fails and names the
 * missing type, so an enabled case never passes without measuring anything.
 */
@Documented
@Target({ElementType.TYPE, ElementType.METHOD})
@Retention(RetentionPolicy.RUNTIME)
@EnabledIf(value = "io.sirix.service.json.serialize.CoreDiffReadFeature#implemented",
    disabledReason = "Planned core diff-read serializer")
@interface PlannedCoreDiffRead {
  /** The requirement IDs the case verifies, for example {@code "REST-307"}. */
  String[] value();
}
