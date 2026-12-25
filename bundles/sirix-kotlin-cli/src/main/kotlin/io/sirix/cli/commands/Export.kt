package io.sirix.cli.commands

import io.sirix.cli.CliOptions
import io.sirix.transfer.HistoryExport
import io.sirix.transfer.TransferredResource
import java.io.OutputStream
import java.nio.channels.Channels
import java.nio.channels.FileChannel
import java.nio.file.Path
import java.nio.file.Paths
import java.nio.file.StandardOpenOption.CREATE_NEW
import java.nio.file.StandardOpenOption.WRITE

/**
 * Writes every revision of the database at the `--location` option, or of one [resource] of it, to
 * the new file [file] (FMT-605). See `docs/EXPORT_IMPORT.md`.
 */
class Export(
    options: CliOptions,
    private val file: String,
    private val resource: String?,
    private val allowPlaintext: Boolean
) : CliCommand(options) {

    override fun execute() {
        val target = Paths.get(file)
        val exported = openDatabase(null).use { database ->
            val export = HistoryExport(database)
            if (resource != null) {
                export.resource(resource)
            }
            if (allowPlaintext) {
                export.allowPlaintext()
            }
            write(export, target)
        }
        cliPrinter.prnLn("Exported to '$target':")
        exported.forEach { cliPrinter.prnLn("  - ${it.name()}: revision ${it.newestRevision()}") }
    }

    private fun write(export: HistoryExport, target: Path): List<TransferredResource> {
        // Refuses a file that exists, and only what was created here is removed again.
        val channel = FileChannel.open(target, CREATE_NEW, WRITE)
        try {
            return channel.use { writeDurably(it, export::write) }
        } catch (failure: Throwable) {
            // A file that cannot be removed has no end line, so an import refuses it.
            target.toFile().delete()
            throw failure
        }
    }
}

/** Runs [write] on the end of [channel] and returns when what it wrote is on the device. */
internal fun <T> writeDurably(channel: FileChannel, write: (OutputStream) -> T): T {
    val result = write(Channels.newOutputStream(channel))
    channel.force(true)
    return result
}
