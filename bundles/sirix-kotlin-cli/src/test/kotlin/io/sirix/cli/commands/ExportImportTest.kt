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
import org.junit.jupiter.api.condition.EnabledOnOs
import org.junit.jupiter.api.condition.OS
import org.junit.jupiter.api.io.TempDir
import java.io.ByteArrayOutputStream
import java.io.PrintStream
import java.nio.ByteBuffer
import java.nio.MappedByteBuffer
import java.nio.channels.FileChannel
import java.nio.channels.FileLock
import java.nio.channels.ReadableByteChannel
import java.nio.channels.WritableByteChannel
import java.nio.charset.StandardCharsets
import java.nio.file.FileAlreadyExistsException
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.StandardOpenOption.CREATE_NEW
import java.nio.file.StandardOpenOption.WRITE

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

    /** The lock of an open database is an open file in it, so this covers the database too. */
    @Test
    @EnabledOnOs(OS.LINUX)
    fun bothCommandsLeaveNoFileOpen() {
        run(source, "export", file.toString())
        assertEquals(listOf<Path>(), openFiles())
        run(directory.resolve("copy"), "import", file.toString())
        assertEquals(listOf<Path>(), openFiles())
        Databases.openJsonDatabase(source).use { assertTrue(openFiles().isNotEmpty(), "test setup: an open one is seen") }
    }

    private fun openFiles(): List<Path> = Files.list(Path.of("/proc/self/fd")).use { descriptors ->
        // A descriptor can go away while they are listed.
        descriptors.toList().mapNotNull { runCatching { Files.readSymbolicLink(it) }.getOrNull() }
            .filter { it.startsWith(directory.toRealPath()) }
    }

    @Test
    fun anExportIsForcedToTheDeviceAfterItsLastByte() {
        val events = mutableListOf<String>()
        val channel = RecordingChannel(FileChannel.open(file, CREATE_NEW, WRITE), events)
        val result = channel.use {
            writeDurably(it) { out ->
                out.write(byteArrayOf(1, 2))
                out.write(byteArrayOf(3))
                "result"
            }
        }
        assertEquals("result", result)
        assertEquals(listOf("write 2", "write 1", "force"), events)
        assertArrayEquals(byteArrayOf(1, 2, 3), Files.readAllBytes(file))
    }

    private class RecordingChannel(private val file: FileChannel, private val events: MutableList<String>) :
        FileChannel() {
        override fun write(source: ByteBuffer): Int = file.write(source).also { events += "write $it" }
        override fun force(metaData: Boolean) {
            file.force(metaData)
            events += "force"
        }
        override fun implCloseChannel() = file.close()
        override fun write(sources: Array<ByteBuffer>, offset: Int, length: Int) = file.write(sources, offset, length)
        override fun write(source: ByteBuffer, position: Long) = file.write(source, position)
        override fun read(target: ByteBuffer) = file.read(target)
        override fun read(targets: Array<ByteBuffer>, offset: Int, length: Int) = file.read(targets, offset, length)
        override fun read(target: ByteBuffer, position: Long) = file.read(target, position)
        override fun position() = file.position()
        override fun position(position: Long): FileChannel = file.position(position)
        override fun size() = file.size()
        override fun truncate(size: Long): FileChannel = file.truncate(size)
        override fun transferTo(position: Long, count: Long, target: WritableByteChannel) =
            file.transferTo(position, count, target)
        override fun transferFrom(source: ReadableByteChannel, position: Long, count: Long) =
            file.transferFrom(source, position, count)
        override fun map(mode: MapMode, position: Long, size: Long): MappedByteBuffer = file.map(mode, position, size)
        override fun lock(position: Long, size: Long, shared: Boolean): FileLock = file.lock(position, size, shared)
        override fun tryLock(position: Long, size: Long, shared: Boolean): FileLock? =
            file.tryLock(position, size, shared)
    }
}
