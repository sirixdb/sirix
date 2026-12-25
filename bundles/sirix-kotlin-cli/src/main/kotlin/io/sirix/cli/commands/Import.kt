package io.sirix.cli.commands

import io.sirix.cli.CliOptions
import io.sirix.transfer.HistoryImport
import java.nio.file.Files
import java.nio.file.Paths

/**
 * Imports the export [file] into the database at the `--location` option, which is created if there
 * is none (FMT-605). [resourceName] gives the only resource of the file another name. See
 * `docs/EXPORT_IMPORT.md`.
 */
class Import(options: CliOptions, private val file: String, private val resourceName: String?) : CliCommand(options) {

    override fun execute() {
        val imported = Files.newInputStream(Paths.get(file)).use { stream ->
            val import = HistoryImport(stream)
            if (resourceName != null) {
                import.resourceName(resourceName)
            }
            import.into(path())
        }
        cliPrinter.prnLn("Imported into '${path()}':")
        imported.forEach { cliPrinter.prnLn("  - ${it.name()}: revision ${it.newestRevision()}") }
    }
}
