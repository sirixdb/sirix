package io.sirix.cli

import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.DisplayName
import org.junit.jupiter.api.Test
import java.util.Properties

@DisplayName("NATIVE-508: logging set-up of the native executable")
class NativeLoggingTest {

    private val inImage = "org.graalvm.nativeimage.imagecode" to "runtime"
    private val silent = "logback.statusListenerClass" to "ch.qos.logback.core.status.NopStatusListener"

    private fun afterSetup(vararg given: Pair<String, String>): Map<Any, Any> {
        val properties = Properties().apply { putAll(given.toMap()) }
        silenceEmbeddedLoggingSetup(properties)
        return properties.toMap()
    }

    @Test
    fun `the embedded configuration is set up silently`() {
        assertEquals(mapOf(inImage, silent), afterSetup(inImage))
    }

    @Test
    fun `nothing changes on the JVM`() {
        assertEquals(emptyMap<String, String>(), afterSetup())
    }

    @Test
    fun `a configuration named by the user may report its problems`() {
        val configuration = "logback.configurationFile" to "/srv/logging.xml"
        assertEquals(mapOf(inImage, configuration), afterSetup(inImage, configuration))
    }

    @Test
    fun `the program sets logging up before it runs a command`() {
        val before = System.getProperties().clone() as Properties
        try {
            System.setProperty(inImage.first, inImage.second)
            System.clearProperty("logback.configurationFile")
            System.clearProperty(silent.first)

            main(arrayOf("-l", "/srv/store"))

            assertEquals(silent.second, System.getProperty(silent.first))
        } finally {
            System.setProperties(before)
        }
    }

    @Test
    fun `a status listener named by the user is kept`() {
        val listener = "logback.statusListenerClass" to "STDOUT"
        assertEquals(mapOf(inImage, listener), afterSetup(inImage, listener))
    }
}
