package io.sirix.cli.commands

import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Assertions
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.parallel.ResourceLock
import org.junit.jupiter.api.parallel.Resources
import io.sirix.access.Databases
import io.sirix.access.trx.node.HashType
import io.sirix.cli.commands.CliCommandTestConstants.Companion.RESOURCE_LIST
import org.slf4j.Logger
import org.slf4j.LoggerFactory
import java.io.ByteArrayOutputStream
import java.io.PrintStream
import java.nio.charset.StandardCharsets

internal class CreateResourceTest : CliCommandTest() {

    companion object {
        @JvmField
        val LOGGER: Logger = LoggerFactory.getLogger(JsonCreateTest::class.java)
    }

    @AfterEach
    fun tearDown() {
        super.removeTestDatabase(LOGGER)
    }

    @Test
    fun happyPathXML() {
        // GIVEN
        createXmlDatabase()
        val createResourceCommand = CreateResource(giveACliOptions(), RESOURCE_LIST, CliCommandTestConstants.TEST_USER)

        // WHEN
        createResourceCommand.execute()

        // THEN
        val database = Databases.openXmlDatabase(path())
        database.use {
            RESOURCE_LIST.forEach {
                Assertions.assertTrue(database.existsResource(it))
                // B5: node hashes are off by default since 1.0, so a resource the CLI creates
                // stores none unless the caller asks for them.
                database.beginResourceSession(it).use { session ->
                    Assertions.assertSame(HashType.NONE, session.resourceConfig.hashType)
                }
            }
        }
    }

    @Test
    fun happyPathJson() {
        // GIVEN
        createJsonDatabase()
        val createResourceCommand = CreateResource(giveACliOptions(), RESOURCE_LIST, CliCommandTestConstants.TEST_USER)

        // WHEN
        createResourceCommand.execute()

        // THEN
        val database = Databases.openJsonDatabase((path()))
        database.use {
            RESOURCE_LIST.forEach {
                Assertions.assertTrue(database.existsResource(it))
                database.beginResourceSession(it).use { session ->
                    Assertions.assertSame(HashType.NONE, session.resourceConfig.hashType)
                }
            }
        }
    }

    /**
     * `create-resource` ends with exit status 0 whether or not a name was free, so its verbose line
     * is the only thing that tells the caller which of the named resources it created and which it
     * left alone because they already existed.
     */
    @Test
    @ResourceLock(Resources.SYSTEM_OUT)
    fun verboseOutputSaysWhichResourcesWereCreated() {
        // GIVEN a database that already holds one of the two names
        createJsonDatabase()
        val first = output {
            CreateResource(giveACliOptions(), listOf("taken"), CliCommandTestConstants.TEST_USER).execute()
        }
        Assertions.assertEquals(listOf("Resource taken created"), first)

        // WHEN both names are asked for
        val second = output {
            CreateResource(giveACliOptions(), listOf("taken", "free"), CliCommandTestConstants.TEST_USER).execute()
        }

        // THEN the existing one is reported as not created, the free one as created
        Assertions.assertEquals(listOf("Resource taken not created", "Resource free created"), second)
        Databases.openJsonDatabase(path()).use { database ->
            Assertions.assertTrue(database.existsResource("taken"))
            Assertions.assertTrue(database.existsResource("free"))
        }
    }

    /** The non-empty lines [command] wrote to standard output. */
    private fun output(command: () -> Unit): List<String> {
        val previous = System.out
        val bytes = ByteArrayOutputStream()
        try {
            PrintStream(bytes, true, StandardCharsets.UTF_8).use { printer ->
                System.setOut(printer)
                command()
            }
        } finally {
            System.setOut(previous)
        }
        return bytes.toString(StandardCharsets.UTF_8).lineSequence().filter { it.isNotEmpty() }.toList()
    }
}
