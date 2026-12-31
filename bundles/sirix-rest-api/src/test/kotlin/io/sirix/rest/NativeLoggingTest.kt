package io.sirix.rest

import io.sirix.spec.Verifies
import io.vertx.launcher.application.VertxApplication
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Test
import org.mockito.ArgumentMatchers.any
import org.mockito.Mockito.mockStatic
import java.util.Properties

/** NATIVE-508: the native server sets its logging up when it starts, and without notes about the set-up. */
@Tag("offline")
class NativeLoggingTest {

    private val inImage = "org.graalvm.nativeimage.imagecode" to "runtime"
    private val silent = "logback.statusListenerClass" to "ch.qos.logback.core.status.NopStatusListener"

    private fun afterSetup(vararg given: Pair<String, String>): Map<Any, Any> {
        val properties = Properties().apply { putAll(given.toMap()) }
        silenceEmbeddedLoggingSetup(properties)
        return properties.toMap()
    }

    @Test
    @Verifies("NATIVE-508")
    fun `the embedded configuration is set up silently`() {
        assertEquals(mapOf(inImage, silent), afterSetup(inImage))
    }

    @Test
    fun `nothing changes on the JVM`() {
        assertEquals(emptyMap<String, String>(), afterSetup())
    }

    @Test
    fun `a configuration named by the operator may report its problems`() {
        val configuration = "logback.configurationFile" to "/srv/logging.xml"
        assertEquals(mapOf(inImage, configuration), afterSetup(inImage, configuration))
    }

    @Test
    fun `a status listener named by the operator is kept`() {
        val listener = silent.first to "STDOUT"
        assertEquals(mapOf(inImage, listener), afterSetup(inImage, listener))
    }

    @Test
    fun `the server sets logging up before the launcher creates a logger`() {
        val before = System.getProperties().clone() as Properties
        try {
            System.setProperty(inImage.first, inImage.second)
            System.clearProperty("logback.configurationFile")
            System.clearProperty(silent.first)
            var atLaunch: String? = null
            mockStatic(VertxApplication::class.java).use { launcher ->
                launcher.`when`<Unit> { VertxApplication.main(any()) }.thenAnswer { atLaunch = System.getProperty(silent.first); null }
                main(arrayOf("io.sirix.rest.SirixVerticle"))
            }
            assertEquals(silent.second, atLaunch)
        } finally {
            System.setProperties(before)
        }
    }
}
