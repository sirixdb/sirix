package io.sirix.cli.commands

import io.sirix.access.DatabaseConfiguration
import io.sirix.access.Databases
import io.sirix.access.ResourceConfiguration
import io.sirix.api.json.JsonNodeTrx
import io.sirix.cli.parseArgs
import io.sirix.exception.SirixUsageException
import io.sirix.io.bytepipe.ByteHandlerPipeline
import io.sirix.io.bytepipe.Encryptor
import io.sirix.service.json.shredder.JsonShredder
import io.sirix.spec.Verifies
import io.sirix.transfer.ExportRefusedException
import org.junit.jupiter.api.Assertions.assertArrayEquals
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import java.io.ByteArrayOutputStream
import java.io.PrintStream
import java.nio.charset.StandardCharsets
import java.nio.file.FileAlreadyExistsException
import java.nio.file.Files
import java.nio.file.Path

/** The `export` and `import` commands as a shell calls them (FMT-605). */
@Verifies("FMT-605")
internal class ExportImportTest {

    @TempDir
    lateinit var directory: Path

    private lateinit var source: Path
    private lateinit var file: Path

    @BeforeEach
    fun createSource() {
        source = directory.resolve("source")
        file = directory.resolve("history.export")
        Databases.createJsonDatabase(DatabaseConfiguration(source))
        create(ResourceConfiguration.newBuilder("one").build(), 2)
        create(ResourceConfiguration.newBuilder("two").build(), 1)
    }

    private fun create(config: ResourceConfiguration, revisions: Int) {
        Databases.openJsonDatabase(source).use { database ->
            database.createResource(config)
            database.beginResourceSession(config.name).use { session ->
                session.beginNodeTrx().use { writer ->
                    writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader("[1]"), JsonNodeTrx.Commit.NO)
                    writer.commit()
                    for (revision in 2..revisions) {
                        writer.moveTo(1)
                        writer.insertNumberValueAsLastChild(revision)
                        writer.commit()
                    }
                }
            }
        }
    }

    private fun run(location: Path, vararg arguments: String): List<String> {
        val previous = System.out
        val bytes = ByteArrayOutputStream()
        try {
            PrintStream(bytes, true, StandardCharsets.UTF_8).use { printer ->
                System.setOut(printer)
                parseArgs(arrayOf("-l", location.toString(), *arguments))!!.execute()
            }
        } finally {
            System.setOut(previous)
        }
        return bytes.toString(StandardCharsets.UTF_8).lineSequence().filter { it.isNotEmpty() }.toList()
    }

    @Test
    fun aDatabaseIsExportedAndImportedElsewhere() {
        assertEquals(listOf("Exported to '$file':", "  - one: revision 2", "  - two: revision 1"),
            run(source, "export", file.toString()))

        val copy = directory.resolve("copy")
        assertEquals(listOf("Imported into '$copy':", "  - one: revision 2", "  - two: revision 1"),
            run(copy, "import", file.toString()))

        val again = directory.resolve("again.export")
        run(copy, "export", again.toString())
        assertArrayEquals(Files.readAllBytes(file), Files.readAllBytes(again))
    }

    @Test
    fun oneResourceIsExportedAndImportedUnderAnotherName() {
        assertEquals(listOf("Exported to '$file':", "  - one: revision 2"),
            run(source, "export", file.toString(), "-r", "one"))
        assertEquals(listOf("Imported into '$source':", "  - three: revision 2"),
            run(source, "import", file.toString(), "-r", "three"))
        Databases.openJsonDatabase(source).use { assertEquals(3, it.listResources().size) }
    }

    @Test
    fun aFileThatExistsIsRefusedAndStays() {
        Files.writeString(file, "mine")
        assertThrows(FileAlreadyExistsException::class.java) { run(source, "export", file.toString()) }
        assertEquals("mine", Files.readString(file))
    }

    @Test
    fun aFailedExportLeavesNoFile() {
        assertThrows(SirixUsageException::class.java) { run(source, "export", file.toString(), "-r", "missing") }
        assertFalse(Files.exists(file))
    }

    @Test
    fun anEncryptedResourceNeedsTheOption() {
        val handlers = ByteHandlerPipeline(Encryptor(source.resolve("resources").resolve("secret")))
        create(ResourceConfiguration.newBuilder("secret").byteHandlerPipeline(handlers).build(), 1)
        assertThrows(SirixUsageException::class.java) { run(source, "export", file.toString()) }
        assertFalse(Files.exists(file))
        assertEquals(4, run(source, "export", file.toString(), "--allow-plaintext").size)
    }

    @Test
    fun aDamagedFileIsRefusedWithItsPlaceAndLeavesNothing() {
        run(source, "export", file.toString())
        val text = Files.readString(file)
        Files.writeString(file, text.substring(0, text.length / 2))
        val copy = directory.resolve("copy")
        val refusal = assertThrows(ExportRefusedException::class.java) { run(copy, "import", file.toString()) }
        assertTrue(refusal.message!!.contains("line"), refusal.message)
        assertFalse(Files.exists(copy))
    }
}
