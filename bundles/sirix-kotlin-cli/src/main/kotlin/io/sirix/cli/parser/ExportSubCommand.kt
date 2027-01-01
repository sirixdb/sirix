package io.sirix.cli.parser

import io.sirix.cli.CliOptions
import io.sirix.cli.commands.CliCommand
import io.sirix.cli.commands.Export
import kotlinx.cli.ArgType

class ExportSubCommand :
    AbstractArgSubCommand("export", "Write every revision of a Sirix DB, or of one resource, to a text file") {

    private val file by argument(ArgType.String, "file", "The file to create (must not exist yet)")

    private val resource by option(ArgType.String, "resource", "r", "Export this resource only")

    private val allowPlaintext by option(
        ArgType.Boolean,
        "allow-plaintext",
        null,
        "Export resources that are stored encrypted, too; the file is not encrypted"
    )

    override fun createCliCommand(options: CliOptions): CliCommand =
        Export(options, file, resource, allowPlaintext ?: false)
}
