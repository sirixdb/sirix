package io.sirix.rest

import io.sirix.rest.crud.FlatDiffReplayTest
import io.sirix.rest.crud.XmlLimitedReadProperty
import io.sirix.spec.Verifies
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Timeout
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.ValueSource
import org.junit.platform.engine.discovery.DiscoverySelectors.selectMethod
import org.junit.platform.launcher.core.LauncherDiscoveryRequestBuilder
import org.junit.platform.launcher.core.LauncherFactory
import org.junit.platform.launcher.listeners.SummaryGeneratingListener

/** CONV-204: PIT must be able to execute an HTTP property repeatedly in one JVM. */
@Tag("offline")
@Timeout(180)
class PropertyFixtureLifecycleTest {
    @Verifies("CONV-204")
    @ParameterizedTest
    @ValueSource(classes = [RouteTerminationProperty::class, FlatDiffReplayTest::class, XmlLimitedReadProperty::class])
    fun aPropertyCanRunAgainAfterItsServerStops(property: Class<*>) {
        val request = LauncherDiscoveryRequestBuilder.request().selectors(selectMethod(property, "aFreshContainerServesRequests")).build()
        val launcher = LauncherFactory.create()
        repeat(2) { run ->
            val listener = SummaryGeneratingListener()
            launcher.execute(request, listener)
            val summary = listener.summary
            assertEquals(1L, summary.testsFoundCount, property.simpleName)
            assertTrue(summary.failures.isEmpty()) {
                "${property.simpleName} run ${run + 1}: ${summary.failures.joinToString { it.exception.toString() }}"
            }
            assertEquals(1L, summary.testsSucceededCount, property.simpleName)
        }
    }
}
