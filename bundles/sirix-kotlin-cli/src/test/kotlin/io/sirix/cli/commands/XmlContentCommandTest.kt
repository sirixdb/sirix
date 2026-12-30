package io.sirix.cli.commands

import io.sirix.access.Databases
import io.sirix.cli.parseArgs
import io.sirix.service.xml.content.XmlContent
import io.sirix.spec.Verifies
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.MethodSource
import org.junit.jupiter.params.provider.ValueSource
import java.nio.file.Files
import java.nio.file.Path
import java.util.stream.Stream

/** JAPI-313 on the command line: `create xml` and `update` store a document with its whole content. */
internal class XmlContentCommandTest {

    companion object {
        private const val OPTION = "--drop-whitespace-only-text"
        private const val RESOURCE = "res"
        private const val INDENTED = "<!-- a -->\n<p>\n  <b> x </b>\n</p>\n<?c d?>"
        private const val WITHOUT_INDENTATION = "<!-- a --><p><b> x </b></p><?c d?>"

        @JvmStatic
        fun documents(): Stream<String> = XmlContent.documents()
    }

    @TempDir
    lateinit var directory: Path

    @ParameterizedTest
    @MethodSource("documents")
    @Verifies("JAPI-313")
    fun aDocumentIsStoredWithItsContent(document: String) {
        val file = Files.writeString(directory.resolve("in.xml"), document)
        for ((index, source) in listOf(listOf("-d", document), listOf("-df", file.toString())).withIndex()) {
            val database = directory.resolve("db$index")
            parseArgs((listOf("-l", database.toString(), "create", "xml", "-r", RESOURCE) + source).toTypedArray())!!.execute()
            assertEquals(XmlContent.of(document), stored(database))
        }
    }

    @Test
    @Verifies("JAPI-313")
    fun theOptionLeavesOutTextOfWhiteSpaceOnly() {
        for ((name, option, expected) in listOf(
            Triple("dropped", listOf(OPTION, "true"), WITHOUT_INDENTATION),
            Triple("kept", listOf(OPTION, "false"), INDENTED), Triple("default", listOf(), INDENTED)
        )) {
            val database = directory.resolve(name)
            parseArgs((listOf("-l", database.toString(), "create", "xml", "-r", RESOURCE, "-d", INDENTED) + option)
                .toTypedArray())!!.execute()
            assertEquals(XmlContent.of(expected), stored(database), name)

            parseArgs((listOf("-l", database.toString(), "update", "<q>\n<r/> </q>", "-r", RESOURCE, "-im",
                "as-first-child", "-nid", element(database).toString()) + option).toTypedArray())!!.execute()
            val part = if (name == "dropped") "<q><r/></q>" else "<q>\n<r/> </q>"
            assertEquals(XmlContent.of(expected.replace("<p>", "<p>$part")), stored(database), name)
        }
    }

    @ParameterizedTest
    @ValueSource(strings = ["yes", "", "TRUE", "1"])
    @Verifies("JAPI-313")
    fun anotherValueIsRefused(value: String) {
        val database = directory.resolve("fresh")
        val refused = assertThrows(IllegalArgumentException::class.java) {
            parseArgs(arrayOf("-l", database.toString(), "create", "xml", "-r", RESOURCE, "-d", INDENTED, OPTION, value))
        }
        assertTrue(refused.message!!.contains("drop-whitespace-only-text"), refused.message)
        assertFalse(Files.exists(database))
    }

    private fun stored(location: Path): List<String> = Databases.openXmlDatabase(location).use { database ->
        database.beginResourceSession(RESOURCE).use { session -> XmlContent.of(session) }
    }

    /** The key of the root element. */
    private fun element(location: Path): Long = Databases.openXmlDatabase(location).use { database ->
        database.beginResourceSession(RESOURCE).use { session ->
            session.beginNodeReadOnlyTrx().use { reader ->
                reader.moveToDocumentRoot()
                reader.moveToFirstChild()
                while (!reader.isElement) reader.moveToRightSibling()
                reader.nodeKey
            }
        }
    }
}
