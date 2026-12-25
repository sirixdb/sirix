package io.sirix.rest

import java.util.Properties

private const val STATUS_LISTENER = "logback.statusListenerClass"

/**
 * Keeps the native executable's standard output free of logback's notes on its own set-up (NATIVE-508).
 *
 * The executable embeds the `logback.xml` of two jars. Logback warns about the second one and prints
 * the warning, with every other set-up note, on standard output. A configuration or status listener
 * that the operator names is left alone, so its problems stay visible.
 *
 * Call it before anything creates a logger. It changes nothing on the JVM. `sirix-cli` does the same.
 */
internal fun silenceEmbeddedLoggingSetup(properties: Properties = System.getProperties()) {
    if (properties.getProperty("org.graalvm.nativeimage.imagecode") != null
        && properties.getProperty("logback.configurationFile") == null
    ) {
        properties.putIfAbsent(STATUS_LISTENER, "ch.qos.logback.core.status.NopStatusListener")
    }
}
