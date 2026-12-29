plugins {
    application
}

repositories {
    mavenCentral()
}

val sirixVersion = providers.gradleProperty("sirixVersion").getOrElse("1.0.0-beta7")

dependencies {
    implementation("io.sirix:sirix-query:$sirixVersion")
    // Only 1.0.0-beta7 and older need this line. Later versions of sirix-query bring it along.
    implementation("io.sirix:sirix-core:$sirixVersion")
}

java {
    toolchain {
        languageVersion = JavaLanguageVersion.of(25)
    }
}

application {
    // The class to start: gradle run -Pexample=LawHistory
    mainClass = providers.gradleProperty("example").getOrElse("OrderHistory")
    applicationDefaultJvmArgs = listOf(
        // Required: SirixDB uses the Vector API.
        "--add-modules=jdk.incubator.vector",
        // Recommended: without it the JVM prints a warning.
        "--enable-native-access=ALL-UNNAMED",
        // Only 1.0.0-beta7 and older: keeps the logging library quiet.
        "-Dlogback.statusListenerClass=ch.qos.logback.core.status.NopStatusListener",
    )
}
