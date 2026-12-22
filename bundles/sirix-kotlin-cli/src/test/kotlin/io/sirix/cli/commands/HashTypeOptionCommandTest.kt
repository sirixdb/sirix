package io.sirix.cli.commands

import io.sirix.access.DatabaseConfiguration
import io.sirix.access.Databases
import io.sirix.access.ResourceConfiguration
import io.sirix.access.trx.node.HashType
import io.sirix.cli.parseArgs
import io.sirix.cli.parser.CliArgType
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.DisplayName
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.CsvSource
import org.junit.jupiter.params.provider.ValueSource
import java.nio.file.Files
import java.nio.file.Path

/**
 * CONF-111 on the command line, in the test's own JVM: `create` and `create-resource` take
 * `--hash-type NONE|ROLLING`, fall back to the process default, and store the choice in the resource
 * they create; any other value is refused when the arguments are read, before anything is created.
 *
 * [DescendantCountCliConformanceTest] covers what needs a fresh JVM: the exit status and the option
 * next to the `sirix.hashType` process property, which is read once per process.
 */
internal class HashTypeOptionCommandTest {

    companion object {
        private const val OPTION = "--hash-type"
        private const val RESOURCE = "res"
    }

    @TempDir
    lateinit var directory: Path

    @ParameterizedTest(name = "create {0} {1}")
    @CsvSource("json,", "json,NONE", "json,ROLLING", "json,rolling", "xml,", "xml,NONE", "xml,ROLLING", "xml,rolling")
    @DisplayName("CONF-111: create stores --hash-type in the resource it creates")
    fun createStoresTheOption(type: String, value: String?) {
        val database = directory.resolve("created")
        val arguments = mutableListOf("-l", database.toString(), "create", type, "-r", RESOURCE, "-d", data(type))
        if (value != null) {
            arguments += listOf(OPTION, value)
        }

        parseArgs(arguments.toTypedArray())!!.execute()

        assertEquals(expected(value), storedHashType(type, database, RESOURCE))
    }

    @ParameterizedTest(name = "create-resource {0} {1}")
    @CsvSource("json,", "json,NONE", "json,ROLLING", "json,rolling", "xml,", "xml,NONE", "xml,ROLLING", "xml,rolling")
    @DisplayName("CONF-111: create-resource stores --hash-type in every resource it creates")
    fun createResourceStoresTheOption(type: String, value: String?) {
        val database = existingDatabase(type, "existing")
        val arguments = mutableListOf("-l", database.toString(), "create-resource")
        if (value != null) {
            arguments += listOf(OPTION, value)
        }
        arguments += "first,second"

        parseArgs(arguments.toTypedArray())!!.execute()

        for (resource in listOf("first", "second")) {
            assertEquals(expected(value), storedHashType(type, database, resource), resource)
        }
    }

    @ParameterizedTest(name = "\"{0}\"")
    @ValueSource(strings = ["POSTORDER", "SHA256", "true", "", " ROLLING"])
    @DisplayName("CONF-111: an unsupported value is refused when the arguments are read, naming option, value and domain")
    fun otherValuesAreRefused(value: String) {
        for (type in listOf("json", "xml")) {
            val fresh = directory.resolve("fresh-$type")
            assertNamesOptionValueAndDomain(value, assertThrows(IllegalArgumentException::class.java) {
                parseArgs(arrayOf("-l", fresh.toString(), "create", type, "-r", RESOURCE, "-d", data(type), OPTION, value))
            })
            assertFalse(Files.exists(fresh), "a refused create leaves no database")

            val existing = existingDatabase(type, "existing-$type")
            assertNamesOptionValueAndDomain(value, assertThrows(IllegalArgumentException::class.java) {
                parseArgs(arrayOf("-l", existing.toString(), "create-resource", OPTION, value, RESOURCE))
            })
            open(type, existing).use { assertFalse(it.existsResource(RESOURCE), "a refused create-resource creates nothing") }
        }
    }

    @ParameterizedTest
    @ValueSource(strings = ["json", "xml"])
    @DisplayName("CONF-110: --hash-type ROLLING with --descendant-counts false is refused before anything is created")
    fun hashesWithoutCountsAreRefused(type: String) {
        val fresh = directory.resolve("fresh")
        val create = parseArgs(arrayOf("-l", fresh.toString(), "create", type, "-r", RESOURCE, "-d", data(type),
            OPTION, "ROLLING", "--descendant-counts", "false"))!!
        assertNamesBothSettings(assertThrows(IllegalArgumentException::class.java) { create.execute() })
        assertFalse(Files.exists(fresh), "a refused create leaves no database")

        val existing = existingDatabase(type, "existing")
        val createResource = parseArgs(arrayOf("-l", existing.toString(), "create-resource",
            OPTION, "ROLLING", "--descendant-counts", "false", RESOURCE))!!
        assertNamesBothSettings(assertThrows(IllegalArgumentException::class.java) { createResource.execute() })
        open(type, existing).use { assertFalse(it.existsResource(RESOURCE), "a refused create-resource creates nothing") }
    }

    @Test
    @DisplayName("CONF-111: the usage text lists exactly the supported values")
    fun theUsageTextListsTheSupportedValues() {
        val listed = Regex("\\w+").findAll(CliArgType.NodeHashType.description).map { it.value }.toSet()
        assertEquals(HashType.values().map { it.name }.toSet(), listed)
    }

    /** Without the option the process default applies, which is NONE unless this test run overrides it. */
    private fun expected(value: String?): HashType =
        if (value == null) ResourceConfiguration.DEFAULT_HASH_TYPE else HashType.valueOf(value.uppercase())

    private fun assertNamesOptionValueAndDomain(value: String, refusal: IllegalArgumentException) {
        val message = refusal.message!!
        assertTrue(message.contains("hash-type"), message)
        assertTrue(message.contains(value), message)
        assertTrue(message.contains("NONE") && message.contains("ROLLING"), message)
    }

    private fun assertNamesBothSettings(refusal: IllegalArgumentException) {
        val message = refusal.message!!
        assertTrue(message.contains("descendantCounts"), message)
        assertTrue(message.contains("ROLLING"), message)
    }

    private fun data(type: String): String = if (type == "json") "{\"a\":[1,2]}" else "<a><b/></a>"

    private fun existingDatabase(type: String, name: String): Path {
        val database = directory.resolve(name)
        val configuration = DatabaseConfiguration(database)
        assertTrue(if (type == "json") Databases.createJsonDatabase(configuration) else Databases.createXmlDatabase(configuration))
        return database
    }

    private fun open(type: String, database: Path) =
        if (type == "json") Databases.openJsonDatabase(database) else Databases.openXmlDatabase(database)

    /** What a session of the created resource reports, read after the command has finished. */
    private fun storedHashType(type: String, database: Path, resource: String): HashType =
        open(type, database).use { db ->
            assertTrue(db.existsResource(resource), "resource $resource was created")
            db.beginResourceSession(resource).use { it.resourceConfig.hashType }
        }
}
