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

/** JAPI-318 on the command line: `create xml` and `update` store a document with its whole content. */
internal class XmlContentCommandTest {

    companion object {
        private const val OPTION = "--drop-whitespace-only-text"
        private const val RESOURCE = "res"
        private const val USER_ID = "7f0c4c57-2f4d-4b1c-9d3a-3f6d2a1b5c6e"
        private const val INDENTED = "<!-- a -->\n<p>\n  <b> x </b>\n</p>\n<?c d?>"
        private const val WITHOUT_INDENTATION = "<!-- a --><p><b> x </b></p><?c d?>"

        @JvmStatic
        fun documents(): Stream<String> = XmlContent.documents()
    }

    @TempDir
    lateinit var directory: Path

    @ParameterizedTest
    @MethodSource("documents")
    @Verifies("JAPI-318")
    fun aDocumentIsStoredWithItsContent(document: String) {
        val file = Files.writeString(directory.resolve("in.xml"), document)
        for ((index, source) in listOf(listOf("-d", document), listOf("-df", file.toString())).withIndex()) {
            val database = directory.resolve("db$index")
            parseArgs((listOf("-l", database.toString(), "create", "xml", "-r", RESOURCE) + source).toTypedArray())!!.execute()
            assertEquals(XmlContent.of(document), stored(database))
        }
    }

    /** A refused document is in no revision, whether it creates a resource or changes one. */
    @Test
    @Verifies("JAPI-320")
    fun aDocumentTypeThatIsNotSupportedIsRefusedByName() {
        val secret = Files.writeString(directory.resolve("secret"), "treasure")
        val existing = directory.resolve("existing")
        parseArgs(arrayOf("-l", existing.toString(), "create", "xml", "-r", RESOURCE, "-d", "<r/>"))!!.execute()
        val option = "--ignore-external-definitions"
        for ((index, refused) in XmlContent.refusedDocuments(secret.toUri().toString()).withIndex()) {
            val file = Files.writeString(directory.resolve("in.xml"), refused.document)
            val chosen = listOf(
                arrayOf("-l", directory.resolve("chosen$index").toString(), "create", "xml", "-r", RESOURCE, "-d",
                    refused.document, option, "true"),
                arrayOf("-l", directory.resolve("chosenFile$index").toString(), "create", "xml", "-r", RESOURCE, "-df",
                    file.toString(), option, "true")
            )
            for (arguments in chosen) {
                val loadable = refused.withoutDefinitions
                if (loadable != null) {
                    parseArgs(arguments)!!.execute()
                    assertEquals(XmlContent.of(loadable), stored(Path.of(arguments[1])))
                    continue
                }
                val failure = assertThrows(RuntimeException::class.java) { parseArgs(arguments)!!.execute() }
                val messages = generateSequence(failure as Throwable) { it.cause }.joinToString("\n") { "${it.message}" }
                assertTrue(messages.contains(refused.stillNamed), messages)
            }
            val fresh = directory.resolve("fresh$index").toString()
            for (arguments in listOf(
                arrayOf("-l", fresh, "create", "xml", "-r", RESOURCE, "-d", refused.document),
                arrayOf("-l", fresh + "file", "create", "xml", "-r", RESOURCE, "-df", file.toString()),
                arrayOf("-l", existing.toString(), "update", refused.document, "-r", RESOURCE, "-im",
                    "as-first-child", "-nid", "1")
            )) {
                val failure = assertThrows(RuntimeException::class.java) { parseArgs(arguments)!!.execute() }
                val messages = generateSequence(failure as Throwable) { it.cause }.joinToString("\n") { "${it.message}" }
                assertTrue(messages.contains(refused.named), messages)
                assertFalse(messages.contains("treasure"), messages)
            }
            assertEquals(XmlContent.of("<r/>"), stored(existing))
        }
    }

    @Test
    @Verifies("JAPI-318")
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
        val declared = directory.resolve("declared")
        parseArgs(arrayOf("-l", declared.toString(), "create", "xml", "-r", RESOURCE, "-d", XmlContent.DECLARED,
            OPTION, "true"))!!.execute()
        assertEquals(XmlContent.DECLARED_ITEMS_WITHOUT_WHITE_SPACE, stored(declared))
    }

    /** The option of a creation is one of an update too, and `false` is its absence. */
    @Test
    @Verifies("JAPI-320")
    fun anUpdateCanLeaveOutTheExternalDefinitions() {
        val database = directory.resolve("db")
        parseArgs(arrayOf("-l", database.toString(), "create", "xml", "-r", RESOURCE, "-d", "<r/>"))!!.execute()
        val update = arrayOf("-l", database.toString(), "update", "<!DOCTYPE q SYSTEM 'q.dtd'><q> </q>", "-r", RESOURCE,
            "-im", "as-first-child", "-nid", "1", "--ignore-external-definitions")
        assertThrows(RuntimeException::class.java) { parseArgs(update + "false")!!.execute() }
        assertEquals(XmlContent.of("<r/>"), stored(database))
        parseArgs(update + "true")!!.execute()
        assertEquals(XmlContent.of("<r><q> </q></r>"), stored(database))
    }

    @ParameterizedTest
    @ValueSource(strings = ["yes", "", "TRUE", "1"])
    @Verifies("JAPI-318")
    fun anotherValueIsRefused(value: String) {
        val database = directory.resolve("fresh")
        for (option in listOf(OPTION, "--ignore-external-definitions")) {
            val refused = assertThrows(IllegalArgumentException::class.java) {
                parseArgs(arrayOf("-l", database.toString(), "create", "xml", "-r", RESOURCE, "-d", INDENTED, option, value))
            }
            assertTrue(refused.message!!.contains(option.substring(2)), refused.message)
            assertFalse(Files.exists(database))
        }
    }

    /** The user of an update is told by the command and stands in the history. */
    @Test
    fun anUpdateIsCommittedByItsUser() {
        val database = directory.resolve("db")
        parseArgs(arrayOf("-l", database.toString(), "create", "xml", "-r", RESOURCE, "-d", "<p/>"))!!.execute()
        val update = parseArgs(arrayOf("-l", database.toString(), "update", "<q> </q>", "-r", RESOURCE, "-im",
            "as-first-child", "-nid", element(database).toString(), "-un", "editor", "-uid", USER_ID)) as Update
        update.execute()
        val author = Databases.openXmlDatabase(database).use { opened ->
            opened.beginResourceSession(RESOURCE).use { session -> session.history.first().user }
        }
        assertEquals("editor", author.name)
        assertEquals(USER_ID, author.id.toString())
        assertEquals(author, update.user)
        assertEquals(XmlContent.of("<p><q> </q></p>"), stored(database))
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
