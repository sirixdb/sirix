package io.sirix.cli.commands

import io.sirix.cli.CliOptions
import io.sirix.transfer.HistoryExport
import io.sirix.transfer.TransferredResource
import java.nio.channels.Channels
import java.nio.channels.FileChannel
import java.nio.file.Files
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
            return channel.use {
                val exported = export.write(Channels.newOutputStream(it))
                it.force(true)
                exported
            }
        } catch (failure: Throwable) {
            try {
                Files.deleteIfExists(target)
            } catch (cleanupFailure: Exception) {
                failure.addSuppressed(cleanupFailure)
            }
            throw failure
        }
    }
}
