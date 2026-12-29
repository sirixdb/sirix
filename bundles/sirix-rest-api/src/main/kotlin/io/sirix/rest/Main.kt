package io.sirix.rest

import io.vertx.launcher.application.VertxApplication

// VM options for a run configuration: --add-modules=jdk.incubator.vector --enable-native-access=ALL-UNNAMED
// Use keycloak container instead of local keycloak instance: https://github.com/sirixdb/sirix/blob/master/.github/workflows/gradle.yml#L53-L60
fun main(args: Array<String>) {
    silenceEmbeddedLoggingSetup()
    VertxApplication.main(args)
}
