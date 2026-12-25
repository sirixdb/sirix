/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.counts;

import org.junit.jupiter.api.extension.ConditionEvaluationResult;
import org.junit.jupiter.api.extension.ExecutionCondition;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.extension.ExtensionContext;

import java.lang.annotation.Documented;
import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;
import java.util.Optional;

import static org.junit.platform.commons.support.AnnotationSupport.findAnnotation;

/**
 * Marks a spec-derived test of the descendant-count specification whose behaviour is not
 * implemented yet. Each requirement's <em>Verify</em> entry names its test <em>Planned</em>
 * (CONV-102: a planned test MUST be labelled planned); this annotation is that label in code. It
 * keeps CI green until the named step lands: the test is disabled with a reason naming the
 * requirement and the step, and {@link CountSteps} enables it.
 *
 * <p>
 * A planned test is no evidence, so it carries no {@code @Verifies} (CONV-401). Until its step
 * lands, the requirement IDs of this annotation, of the class Javadoc and of the
 * {@code @DisplayName}s are the traceability link. Put the mark on plain {@code @Test} methods of a
 * class that a dedicated Gradle task runs alone: a fork whose only method is a skipped
 * parameterized container reports "No tests found".
 */
@Documented
@Retention(RetentionPolicy.RUNTIME)
@Target({ElementType.TYPE, ElementType.METHOD})
@ExtendWith(CountPlanned.Condition.class)
public @interface CountPlanned {

  /**
   * The step ({@link CountSteps#HASH_KINDS}, {@link CountSteps#COUNTS} or
   * {@link CountSteps#STREAMING}).
   */
  int step();

  /** The requirement IDs the test verifies, e.g. {@code "TXN-902"}. */
  String[] value();

  /** Disables the annotated container or method until its step has landed. */
  final class Condition implements ExecutionCondition {
    @Override
    public ConditionEvaluationResult evaluateExecutionCondition(final ExtensionContext context) {
      final Optional<CountPlanned> planned =
          context.getElement().flatMap(element -> findAnnotation(element, CountPlanned.class));
      if (planned.isEmpty()) {
        return ConditionEvaluationResult.enabled("not a planned descendant-count test");
      }
      final CountPlanned annotation = planned.get();
      if (CountSteps.enabled(annotation.step())) {
        return ConditionEvaluationResult.enabled(
            String.join(", ", annotation.value()) + " enabled (step " + annotation.step() + ")");
      }
      return ConditionEvaluationResult.disabled(CountSteps.disabledReason(annotation.step(), annotation.value()));
    }
  }
}
