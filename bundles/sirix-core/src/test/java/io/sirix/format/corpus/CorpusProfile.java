package io.sirix.format.corpus;

import java.util.ArrayList;
import java.util.List;

/**
 * The process properties a group of members is written under (FMT-406).
 *
 * <p>
 * The engine reads these properties once per process, so every profile has a process of its own. A
 * form only a property turns on is a form of the 1.0 format like any other (FMT-404).
 */
enum CorpusProfile {
  /** What a writer does when nothing is configured. */
  DEFAULT(List.of()),
  /**
   * Record-page bodies in chunks that decode independently, with a column for every structural key.
   */
  CHUNKED(List.of("sirix.page.stringRegion.plainLane=false", "sirix.chunkedBody.enable=true",
      "sirix.chunkedBody.targetChunkBytes=2048", "sirix.page.body.structuralColumns=true",
      "sirix.page.numberRegion.perTagWidth=false", "sirix.numberRegion.deltaWrite.disabled=true",
      "sirix.projection.segmentDict=true", "sirix.projection.globalDict=never")),
  /** The optional column lanes, turned on. */
  OPTIONAL_LANES(List.of("sirix.page.temporalLane=true", "sirix.projection.trieLane=true",
      "sirix.page.arrayElementStrings=true", "sirix.numberRegion.compactWrite=true",
      "sirix.numberRegion.deltaWrite.disabled=true", "sirix.page.numberRegion.perTagWidth=false",
      "sirix.projection.columnMajorSlots=true", "sirix.projection.globalDict=always")),
  /** Record pages without the columns and elisions a default writer uses. */
  PLAIN_COLUMNS(List.of("sirix.page.arrayElementStrings=true", "sirix.page.numberRegion.externalHeader=false",
      "sirix.page.stringRegion.plainLane=false", "sirix.page.stringRegion.perTagCompleteness=false",
      "sirix.page.body.derivedElision=false", "sirix.page.pathNodeKeyColumn.compact=false",
      "sirix.hashElision.disable=true", "sirix.nameKeyElision.disable=true",
      "sirix.structuralColumn.runLengthLane=false", "sirix.page.overflow.compress=false",
      "sirix.projection.temporalKinds=false", "sirix.projection.orderLabels.synthesized=false",
      "sirix.projection.packedStringSlices=false")),
  /** Projection dictionaries of the resource whose ids are ranks. */
  RANKED_DICTIONARY(List.of("sirix.projection.globalDict=never", "sirix.projection.globalDict.rank=true")),
  /** A projection given up during its load because its dictionary outgrew the budget. */
  EXHAUSTED_DICTIONARY(List.of("sirix.projection.globalDict=auto", "sirix.projection.globalDict.minEntries=1024",
      "sirix.projection.globalDict.budgetBytes=900000")),
  /** Record-page bodies compressed by the LZ4 library of the platform. */
  NATIVE_CODEC(List.of("sirix.heapLz4.enable=true"));

  /**
   * What makes the bytes a function of the script alone: every body tries every codec instead of the
   * winner of an earlier page, and pages are serialized by the committing thread.
   */
  private static final List<String> REPRODUCIBLE =
      List.of("sirix.codecBakeoff.probeInterval=1", "java.util.concurrent.ForkJoinPool.common.parallelism=1",
          "sirix.asyncFlush.parallelism=1", "user.timezone=UTC", "user.language=en", "file.encoding=UTF-8");

  private final List<String> properties;

  CorpusProfile(final List<String> properties) {
    this.properties = properties;
  }

  /** The properties of this profile alone, as {@code name=value}. */
  List<String> properties() {
    return properties;
  }

  /** The JVM arguments of the process that writes the members of this profile. */
  List<String> jvmArguments() {
    final List<String> arguments = new ArrayList<>();
    arguments.add("-XX:ActiveProcessorCount=1");
    REPRODUCIBLE.forEach(property -> arguments.add("-D" + property));
    properties.forEach(property -> arguments.add("-D" + property));
    return arguments;
  }
}
