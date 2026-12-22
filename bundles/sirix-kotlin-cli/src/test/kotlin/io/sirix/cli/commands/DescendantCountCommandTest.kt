package io.sirix.cli.commands

import io.sirix.access.DatabaseConfiguration
import io.sirix.access.Databases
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
import java.nio.file.Files
import java.nio.file.Path

/**
 * CONF-110 on the command line, in the test's own JVM: `create` and `create-resource` take
 * `--descendant-counts true|false`, default to true, and store the choice in the resource they
 * create; any other value is refused when the arguments are read, before anything is created.
 *
 * [DescendantCountCliConformanceTest] states the same contract through the CLI's `main` in a fresh
 * JVM, where it can also observe the exit status and the refusal of node hashes without counts when
 * the process default selects the hashes. This class reads the arguments with the CLI's own
 * parser and executes the command it returns, then opens the created resource and asks its
 * configuration, so what is asserted is what a later session of the resource sees.
 */
internal class DescendantCountCommandTest {

    companion object {
        private const val OPTION = "--descendant-counts"
        private const val RESOURCE = "res"
    }

    @TempDir
    lateinit var directory: Path

    @ParameterizedTest(name = "create {0} {1}")
    @CsvSource("json,", "json,true", "json,false", "xml,", "xml,true", "xml,false")
    @DisplayName("CONF-110: create stores --descendant-counts in the resource it creates, defaulting to true")
    fun createStoresTheOption(type: String, value: String?) {
        val database = directory.resolve("created")
        val arguments = mutableListOf("-l", database.toString(), "create", type, "-r", RESOURCE, "-d", data(type))
        if (value != null) {
            arguments += listOf(OPTION, value)
        }

        parseArgs(arguments.toTypedArray())!!.execute()

        assertEquals(value?.toBooleanStrict() ?: true, storesCounts(type, database, RESOURCE))
    }

    @ParameterizedTest(name = "create-resource {0} {1}")
    @CsvSource("json,", "json,true", "json,false", "xml,", "xml,true", "xml,false")
    @DisplayName("CONF-110: create-resource stores --descendant-counts in every resource it creates, defaulting to true")
    fun createResourceStoresTheOption(type: String, value: String?) {
        val database = existingDatabase(type)
        val arguments = mutableListOf("-l", database.toString(), "create-resource")
        if (value != null) {
            arguments += listOf(OPTION, value)
        }
        arguments += "first,second"

        parseArgs(arguments.toTypedArray())!!.execute()

        for (resource in listOf("first", "second")) {
            assertEquals(value?.toBooleanStrict() ?: true, storesCounts(type, database, resource), resource)
        }
    }

    @ParameterizedTest(name = "\"{0}\"")
    @CsvSource("yes", "False", "TRUE", "1", "0", "''", "' true'")
    @DisplayName("CONF-110: a value other than true or false is refused when the arguments are read, naming the option")
    fun otherValuesAreRefused(value: String) {
        for (type in listOf("json", "xml")) {
            val fresh = directory.resolve("fresh-$type")
            val create = assertThrows(IllegalArgumentException::class.java) {
                parseArgs(arrayOf("-l", fresh.toString(), "create", type, "-r", RESOURCE, "-d", data(type), OPTION, value))
            }
            assertTrue(create.message!!.contains("descendant-counts"), create.message)
            assertTrue(create.message!!.contains("'$value'"), create.message)
            assertFalse(Files.exists(fresh), "a refused create leaves no database")

            val existing = existingDatabase(type, "existing-$type")
            val createResource = assertThrows(IllegalArgumentException::class.java) {
                parseArgs(arrayOf("-l", existing.toString(), "create-resource", OPTION, value, RESOURCE))
            }
            assertTrue(createResource.message!!.contains("descendant-counts"), createResource.message)
            open(type, existing).use { assertFalse(it.existsResource(RESOURCE), "a refused create-resource creates nothing") }
        }
    }

    @Test
    @DisplayName("CONF-110: the option reads exactly the two spellings and says so in the usage text")
    fun theOptionTakesTrueOrFalse() {
        assertEquals(true, CliArgType.StrictBoolean.convert("true", "descendant-counts"))
        assertEquals(false, CliArgType.StrictBoolean.convert("false", "descendant-counts"))
        val usage = CliArgType.StrictBoolean.description
        assertTrue(usage.contains("true") && usage.contains("false"), usage)
    }

    private fun data(type: String): String = if (type == "json") "{\"a\":[1,2]}" else "<a><b/></a>"

    private fun existingDatabase(type: String, name: String = "existing"): Path {
        val database = directory.resolve(name)
        val created = if (type == "json") {
            Databases.createJsonDatabase(DatabaseConfiguration(database))
        } else {
            Databases.createXmlDatabase(DatabaseConfiguration(database))
        }
        assertTrue(created)
        return database
    }

    private fun open(type: String, database: Path) =
        if (type == "json") Databases.openJsonDatabase(database) else Databases.openXmlDatabase(database)

    /** What a session of the created resource reports, read after the command has finished. */
    private fun storesCounts(type: String, database: Path, resource: String): Boolean =
        open(type, database).use { db ->
            assertTrue(db.existsResource(resource), "resource $resource was created")
            db.beginResourceSession(resource).use { it.resourceConfig.hasDescendantCounts() }
        }
}
