package io.sirix.cli.commands

import io.sirix.access.Databases
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.CsvSource
import org.slf4j.Logger
import org.slf4j.LoggerFactory

/** `create` stores its data in one revision that records the commit message, in both formats. */
internal class CreateCommitTest : CliCommandTest() {

    companion object {
        private val LOGGER: Logger = LoggerFactory.getLogger(CreateCommitTest::class.java)
    }

    @BeforeEach
    fun setUp() {
        super.sirixTestFile = createSirixTestFileName()
    }

    @AfterEach
    fun tearDown() {
        super.removeTestDatabase(LOGGER)
    }

    @ParameterizedTest(name = "{0}, message ''{1}''")
    @CsvSource("JSON,the message", "JSON,''", "XML,the message", "XML,''")
    fun theDataIsStoredInOneRevisionWithTheMessage(format: String, message: String) {
        val data = if (format == "XML") CliCommandTestConstants.TEST_XML_DATA else CliCommandTestConstants.TEST_JSON_DATA
        val options = DataCommandOptions(
            CliCommandTestConstants.TEST_RESOURCE, data, "", message, CliCommandTestConstants.TEST_USER
        )

        if (format == "XML") XmlCreate(giveACliOptions(), options).execute() else JsonCreate(giveACliOptions(), options).execute()

        val database = if (format == "XML") Databases.openXmlDatabase(path()) else Databases.openJsonDatabase(path())
        val history = database.use {
            database.beginResourceSession(CliCommandTestConstants.TEST_RESOURCE).use { session ->
                session.history.map { it.revision to it.commitMessage.orElse("") }
            }
        }
        assertEquals(listOf(1 to message), history)
    }
}
