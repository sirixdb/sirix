package io.sirix.cli.commands

import io.sirix.access.Databases
import io.sirix.api.ResourceSession
import io.sirix.service.json.serialize.JsonSerializer
import io.sirix.service.xml.serialize.XmlSerializer
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.CsvSource
import org.junit.jupiter.params.provider.ValueSource
import org.slf4j.Logger
import org.slf4j.LoggerFactory
import java.io.ByteArrayOutputStream
import java.io.PrintStream
import java.io.StringWriter

/** `update` publishes its change as one revision in every insertion mode, or changes nothing. */
internal class UpdateCommitTest : CliCommandTest() {

    companion object {
        private val LOGGER: Logger = LoggerFactory.getLogger(UpdateCommitTest::class.java)

        /** Node 2 has a sibling in both documents. */
        private const val XML = "<r><a/><b/></r>"
        private const val JSON = "[[],2]"
    }

    @BeforeEach
    fun setUp() {
        super.sirixTestFile = createSirixTestFileName()
    }

    @AfterEach
    fun tearDown() {
        super.removeTestDatabase(LOGGER)
    }

    @ParameterizedTest(name = "XML {0}")
    @CsvSource(
        nullValues = ["none"],
        value = ["as-first-child,<r><a><n/></a><b/></r>", "as-left-sibling,<r><n/><a/><b/></r>",
            "as-right-sibling,<r><a/><n/><b/></r>", "replace,<r><n/><b/></r>", "none,<r><n/><b/></r>"]
    )
    fun anXmlUpdateIsOneRevision(mode: String?, expected: String) {
        createXmlDatabase()
        setupTestDbXmlFromString(sirixTestFile, XML)
        val before = xml().first
        update("<n/>", mode, 2)
        assertEquals(before + 1 to expected, xml())
    }

    /** The replaced node is gone, so the command answers with the node in its place. */
    @Test
    fun aReplaceAnswersWithTheNewNode() {
        createXmlDatabase()
        setupTestDbXmlFromString(sirixTestFile, XML)
        assertEquals(listOf("n", "m"), printedElements { update("<n><m/></n>", "replace", 2) })
        assertEquals(listOf("c"), printedElements { update("<c/>", null, null) })
    }

    @ParameterizedTest(name = "JSON {0} {1}")
    @CsvSource(
        delimiter = '|',
        value = ["as-first-child|7|[[7],2]", "as-first-child|[7]|[[[7]],2]", "as-right-sibling|7|[[],7,2]", "as-right-sibling|[7]|[[],[7],2]"]
    )
    fun aJsonUpdateIsOneRevision(mode: String, value: String, expected: String) {
        createJsonDatabase()
        setupTestDbJsonFromString(sirixTestFile, JSON)
        val before = json().first
        update(value, mode, 2)
        assertEquals(before + 1 to expected, json())
    }

    @ParameterizedTest(name = "{0}")
    @ValueSource(strings = ["as-first-child", "as-left-sibling", "as-right-sibling", "replace"])
    fun anXmlUpdateOfAnAttributeChangesNothing(mode: String) {
        createXmlDatabase()
        setupTestDbXmlFromString(sirixTestFile, "<r k=\"v\"/>")
        val before = xml()
        assertThrows(IllegalArgumentException::class.java) { update("<n/>", mode, 2) }
        assertEquals(before, xml())
    }

    /** The update used to go to the first child of the document instead. */
    @ParameterizedTest(name = "{0}")
    @ValueSource(strings = ["XML", "JSON"])
    fun anUpdateOfAMissingNodeChangesNothing(format: String) {
        if (format == "XML") {
            createXmlDatabase()
            setupTestDbXmlFromString(sirixTestFile, XML)
            val before = xml()
            assertThrows(IllegalArgumentException::class.java) { update("<n/>", "as-first-child", 99) }
            assertEquals(before, xml())
        } else {
            createJsonDatabase()
            setupTestDbJsonFromString(sirixTestFile, JSON)
            val before = json()
            assertThrows(IllegalArgumentException::class.java) { update("7", "as-first-child", 99) }
            assertEquals(before, json())
        }
    }

    private fun update(value: String, mode: String?, nodeId: Long?) =
        Update(giveACliOptions(), value, CliCommandTestConstants.TEST_RESOURCE, mode, nodeId, CliCommandTestConstants.TEST_USER)
            .execute()

    /** The elements of the document the command prints, without those of the result envelope. */
    private fun printedElements(command: () -> Unit): List<String> {
        val previous = System.out
        val out = ByteArrayOutputStream()
        System.setOut(PrintStream(out, true, Charsets.UTF_8))
        try {
            command()
        } finally {
            System.setOut(previous)
        }
        return Regex("<([a-z]+)[ />]").findAll(out.toString(Charsets.UTF_8)).map { it.groupValues[1] }.toList()
    }

    private fun xml(): Pair<Int, String> = Databases.openXmlDatabase(path()).use { database ->
        database.beginResourceSession(CliCommandTestConstants.TEST_RESOURCE).use { session ->
            val out = ByteArrayOutputStream()
            XmlSerializer.newBuilder(session, out).build().call()
            revision(session) to out.toString(Charsets.UTF_8)
        }
    }

    private fun json(): Pair<Int, String> = Databases.openJsonDatabase(path()).use { database ->
        database.beginResourceSession(CliCommandTestConstants.TEST_RESOURCE).use { session ->
            val out = StringWriter()
            JsonSerializer.newBuilder(session, out).build().call()
            revision(session) to out.toString()
        }
    }

    private fun revision(session: ResourceSession<*, *>) = session.mostRecentRevisionNumber
}
