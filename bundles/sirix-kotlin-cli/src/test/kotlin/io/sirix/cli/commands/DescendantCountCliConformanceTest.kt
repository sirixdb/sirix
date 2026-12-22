/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.cli.commands

import com.google.gson.JsonParser
import io.sirix.access.DatabaseConfiguration
import io.sirix.access.Databases
import io.sirix.access.trx.node.HashType
import io.sirix.counts.CountPlanned
import io.sirix.counts.CountSeam
import io.sirix.counts.CountSteps
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertNotEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.DisplayName
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import java.nio.file.Files
import java.nio.file.Path
import java.util.concurrent.TimeUnit

/**
 * CONF-110 and CONF-111 on the Kotlin CLI's resource-creating commands, `create` and
 * `create-resource`.
 *
 * CONF-110: an option `--descendant-counts` takes `true` or `false`, defaults to true, is persisted
 * as the resource's `descendantCounts` member, refuses every other value before creating anything,
 * and refuses ROLLING combined with `false`, naming both settings. CONF-111: an unsupported hash kind
 * (POSTORDER or an unknown name) is refused before anything is created, naming the choice and the
 * supported kinds NONE and ROLLING; NONE and ROLLING are persisted.
 *
 * Written from `spec/CONF-configuration.md` (CONF-110, CONF-111) before the implementation exists
 * (CONV-103). CONF-110 cases are planned until descendant-count step 2 lands, CONF-111 cases until
 * step 1 ([CountSteps]). The commands run in a fresh JVM through the CLI's own `main`, because a
 * refusal may end the process (the create commands call `exitProcess`), and the test then inspects
 * the exit status, the output and the file system. The hash kind is selected through
 * `--hash-type` or, where a case is about the process default, the `sirix.hashType` JVM property.
 */
internal class DescendantCountCliConformanceTest {

    companion object {
        /** CONF-110's CLI option. */
        const val COUNTS_OPTION = "--descendant-counts"

        /** CONF-111's CLI option. */
        const val HASH_TYPE_OPTION = "--hash-type"

        const val RESOURCE = "res"

        val REFUSED_VALUES = listOf("yes", "False", "1", "")
    }

    @TempDir
    lateinit var directory: Path

    // ---------------------------------------------------------------------------------------------
    // CONF-110
    // ---------------------------------------------------------------------------------------------

    @Test
    @CountPlanned(step = CountSteps.COUNTS, value = ["CONF-110"])
    @DisplayName("CONF-110: create json/xml persists --descendant-counts, defaulting to true")
    fun createPersistsTheOption() {
        for (type in listOf("json", "xml")) {
            for (value in listOf(null, "true", "false")) {
                val database = directory.resolve("create-$type-$value")
                val arguments = mutableListOf("-l", database.toString(), "create", type, "-r", RESOURCE, "-d", data(type))
                if (value != null) {
                    arguments += listOf(COUNTS_OPTION, value)
                }
                val result = cli(arguments)
                assertEquals(0, result.exit, result.output)
                assertEquals(value?.toBooleanStrict() ?: true, persisted(database, RESOURCE),
                    "CONF-110: $type create with $COUNTS_OPTION=$value")
            }
        }
    }

    @Test
    @CountPlanned(step = CountSteps.COUNTS, value = ["CONF-110"])
    @DisplayName("CONF-110: create-resource persists --descendant-counts, defaulting to true")
    fun createResourcePersistsTheOption() {
        for (type in listOf("json", "xml")) {
            for (value in listOf(null, "true", "false")) {
                val database = existingDatabase(type, "create-resource-$type-$value")
                val arguments = mutableListOf("-l", database.toString(), "create-resource")
                if (value != null) {
                    arguments += listOf(COUNTS_OPTION, value)
                }
                arguments += RESOURCE
                val result = cli(arguments)
                assertEquals(0, result.exit, result.output)
                assertEquals(value?.toBooleanStrict() ?: true, persisted(database, RESOURCE),
                    "CONF-110: $type create-resource with $COUNTS_OPTION=$value")
            }
        }
    }

    @Test
    @CountPlanned(step = CountSteps.COUNTS, value = ["CONF-110"])
    @DisplayName("CONF-110: both commands refuse any value other than true or false before creating anything")
    fun nonBooleanValuesAreRefused() {
        for (type in listOf("json", "xml")) {
            for (value in REFUSED_VALUES) {
                val fresh = directory.resolve("refused-create-$type-${value.hashCode()}")
                val created = cli(listOf("-l", fresh.toString(), "create", type, "-r", RESOURCE, "-d", data(type),
                    COUNTS_OPTION, value))
                assertNotEquals(0, created.exit, "CONF-110: create MUST refuse '$value': ${created.output}")
                assertTrue(created.output.contains("descendant-counts") || created.output.contains(CountSeam.SETTING),
                    created.output)
                assertFalse(Files.exists(fresh), "CONF-110: a refused create leaves no database for '$value'")

                val existing = existingDatabase(type, "refused-resource-$type-${value.hashCode()}")
                val resource = cli(listOf("-l", existing.toString(), "create-resource", COUNTS_OPTION, value, RESOURCE))
                assertNotEquals(0, resource.exit, "CONF-110: create-resource MUST refuse '$value': ${resource.output}")
                assertNoResource(existing)
            }
        }
    }

    @Test
    @CountPlanned(step = CountSteps.COUNTS, value = ["CONF-110"])
    @DisplayName("CONF-110: ROLLING with --descendant-counts false is refused, naming both settings, before creating anything")
    fun hashesWithoutCountsAreRefused() {
        for (type in listOf("json", "xml")) {
            val fresh = directory.resolve("combined-create-$type")
            val created = cli(listOf("-l", fresh.toString(), "create", type, "-r", RESOURCE, "-d", data(type),
                COUNTS_OPTION, "false"), "ROLLING")
            assertNotEquals(0, created.exit, created.output)
            assertNamesBoth(created.output)
            assertFalse(Files.exists(fresh), "CONF-110: nothing is created")

            val existing = existingDatabase(type, "combined-resource-$type")
            val resource = cli(listOf("-l", existing.toString(), "create-resource",
                COUNTS_OPTION, "false", RESOURCE), "ROLLING")
            assertNotEquals(0, resource.exit, resource.output)
            assertNamesBoth(resource.output)
            assertNoResource(existing)
        }
    }

    // ---------------------------------------------------------------------------------------------
    // CONF-111
    // ---------------------------------------------------------------------------------------------

    @Test
    @CountPlanned(step = CountSteps.HASH_KINDS, value = ["CONF-111"])
    @DisplayName("CONF-111: both commands persist NONE and ROLLING and default to NONE")
    fun supportedHashKindsArePersisted() {
        for (type in listOf("json", "xml")) {
            for (kind in listOf(null, "NONE", "ROLLING")) {
                val database = directory.resolve("hash-create-$type-$kind")
                val arguments = mutableListOf("-l", database.toString(), "create", type, "-r", RESOURCE, "-d", data(type))
                val result = cli(arguments, kind)
                assertEquals(0, result.exit, result.output)
                assertEquals(kind ?: "NONE", persistedHashKind(database, RESOURCE))

                val existing = existingDatabase(type, "hash-resource-$type-$kind")
                val resourceArguments = mutableListOf("-l", existing.toString(), "create-resource")
                resourceArguments += RESOURCE
                val resource = cli(resourceArguments, kind)
                assertEquals(0, resource.exit, resource.output)
                assertEquals(kind ?: "NONE", persistedHashKind(existing, RESOURCE))
            }
        }
    }

    @Test
    @CountPlanned(step = CountSteps.HASH_KINDS, value = ["CONF-111"])
    @DisplayName("CONF-111: both commands refuse POSTORDER and unknown kinds before creating anything")
    fun unsupportedHashKindsAreRefused() {
        for (type in listOf("json", "xml")) {
            for (kind in listOf("POSTORDER", "SHA256")) {
                val fresh = directory.resolve("bad-hash-create-$type-$kind")
                val created = cli(listOf("-l", fresh.toString(), "create", type, "-r", RESOURCE, "-d", data(type)), kind)
                assertNotEquals(0, created.exit, created.output)
                assertNamesChoiceAndDomain(created.output, kind)
                assertFalse(Files.exists(fresh), "CONF-111: a refused create leaves no database for $kind")

                val existing = existingDatabase(type, "bad-hash-resource-$type-$kind")
                val resource = cli(listOf("-l", existing.toString(), "create-resource", RESOURCE), kind)
                assertNotEquals(0, resource.exit, resource.output)
                assertNamesChoiceAndDomain(resource.output, kind)
                assertNoResource(existing)

                // A subsequent supported request succeeds.
                val retry = cli(listOf("-l", existing.toString(), "create-resource", RESOURCE), "NONE")
                assertEquals(0, retry.exit, retry.output)
                assertEquals(HashType.NONE.name, persistedHashKind(existing, RESOURCE))
            }
        }
    }

    @Test
    @DisplayName("CONF-111: --hash-type takes precedence over sirix.hashType on both commands")
    fun hashTypeOptionTakesPrecedenceOverTheProcessProperty() {
        for (type in listOf("json", "xml")) {
            for ((property, option) in listOf("ROLLING" to "NONE", "NONE" to "ROLLING")) {
                val database = directory.resolve("option-create-$type-$option")
                val created = cli(listOf("-l", database.toString(), "create", type, "-r", RESOURCE, "-d", data(type),
                    HASH_TYPE_OPTION, option), property)
                assertEquals(0, created.exit, created.output)
                assertEquals(option, persistedHashKind(database, RESOURCE))

                val existing = existingDatabase(type, "option-resource-$type-$option")
                val resource = cli(listOf("-l", existing.toString(), "create-resource", HASH_TYPE_OPTION, option, RESOURCE),
                    property)
                assertEquals(0, resource.exit, resource.output)
                assertEquals(option, persistedHashKind(existing, RESOURCE))
            }
        }
    }

    @Test
    @DisplayName("CONF-110: --hash-type NONE allows --descendant-counts false in a process whose default is ROLLING")
    fun hashTypeOptionDecidesWhetherCountsAreRequired() {
        val database = directory.resolve("option-uncounted")
        val created = cli(listOf("-l", database.toString(), "create", "json", "-r", RESOURCE, "-d", data("json"),
            HASH_TYPE_OPTION, "NONE", COUNTS_OPTION, "false"), "ROLLING")
        assertEquals(0, created.exit, created.output)
        assertEquals("NONE", persistedHashKind(database, RESOURCE))
        assertEquals(false, persisted(database, RESOURCE))
    }

    @Test
    @DisplayName("CONF-111: the usage text of both commands states the option, its default and what no hashes means")
    fun usageStatesTheDefaultAndTheConsequence() {
        for (command in listOf("create", "create-resource")) {
            val usage = cli(listOf(command, "--help")).output
            val option = usage.lines().single { it.trimStart().startsWith(HASH_TYPE_OPTION) }
            assertTrue(option.contains("NONE (default)") && option.contains("ROLLING"), option)
            assertTrue(option.contains("ETag") && option.contains("If-Match"), option)
        }
    }

    // ---------------------------------------------------------------------------------------------

    private class Result(val exit: Int, val output: String)

    private fun cli(arguments: List<String>, hashType: String? = null): Result {
        val output = Files.createTempFile(directory, "cli", ".log")
        val command = mutableListOf(
            Path.of(System.getProperty("java.home"), "bin", "java").toString(),
            "--enable-preview",
            "--add-modules=jdk.incubator.vector",
            "--enable-native-access=ALL-UNNAMED",
            "--add-opens", "java.base/sun.nio.ch=ALL-UNNAMED",
            "--add-opens", "java.base/java.nio=ALL-UNNAMED",
            "-Xmx512m",
            "-Djava.io.tmpdir=$directory"
        )
        if (hashType != null) command += "-Dsirix.hashType=$hashType"
        command += listOf(
            "-cp", System.getProperty("java.class.path"),
            "io.sirix.cli.MainKt"
        )
        command += arguments
        val builder = ProcessBuilder(command).redirectErrorStream(true).redirectOutput(output.toFile())
        builder.environment().remove("JAVA_TOOL_OPTIONS")
        builder.environment().remove("JDK_JAVA_OPTIONS")
        builder.environment().remove("_JAVA_OPTIONS")
        val process = builder.start()
        try {
            assertTrue(process.waitFor(120, TimeUnit.SECONDS), "the CLI did not terminate")
            return Result(process.exitValue(), Files.readString(output))
        } finally {
            if (process.isAlive) {
                process.destroyForcibly()
                process.waitFor()
            }
        }
    }

    private fun data(type: String): String = if (type == "json") "{\"a\":[1,2]}" else "<a><b/></a>"

    private fun existingDatabase(type: String, name: String): Path {
        val database = directory.resolve(name)
        val created = if (type == "json") {
            Databases.createJsonDatabase(DatabaseConfiguration(database))
        } else {
            Databases.createXmlDatabase(DatabaseConfiguration(database))
        }
        assertTrue(created)
        return database
    }

    private fun settings(database: Path, resource: String) =
        JsonParser.parseString(Files.readString(database.resolve("resources").resolve(resource).resolve("ressetting.obj")))
            .asJsonObject

    private fun persisted(database: Path, resource: String): Boolean? {
        val member = settings(database, resource).get(CountSeam.SETTING) ?: return null
        assertTrue(member.isJsonPrimitive && member.asJsonPrimitive.isBoolean, "CONF-110: a JSON boolean, was $member")
        return member.asBoolean
    }

    private fun persistedHashKind(database: Path, resource: String): String =
        settings(database, resource).get("hashKind").asString

    private fun assertNoResource(database: Path) {
        assertFalse(Files.exists(database.resolve("resources").resolve(RESOURCE)),
            "a refused creation leaves no resource directory")
    }

    private fun assertNamesBoth(output: String) {
        assertTrue(output.contains("descendant-counts") || output.contains(CountSeam.SETTING),
            "CONF-110: the refusal names the count setting: $output")
        assertTrue(output.contains("hash", ignoreCase = true), "CONF-110: the refusal names the hash setting: $output")
    }

    private fun assertNamesChoiceAndDomain(output: String, kind: String) {
        assertTrue(output.contains(kind), "CONF-111: the refusal names the rejected choice $kind: $output")
        assertTrue(output.contains("NONE") && output.contains("ROLLING"),
            "CONF-111: the refusal names the supported kinds NONE and ROLLING: $output")
    }
}
