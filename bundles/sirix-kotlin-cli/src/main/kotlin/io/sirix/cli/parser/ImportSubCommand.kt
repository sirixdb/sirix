package io.sirix.cli.parser

import io.sirix.cli.CliOptions
import io.sirix.cli.commands.CliCommand
import io.sirix.cli.commands.Import
import kotlinx.cli.ArgType

class ImportSubCommand :
    AbstractArgSubCommand("import", "Import an exported Sirix DB (the --location option names the new or existing DB)") {

    private val file by argument(ArgType.String, "file", "The file that the export command wrote")

    private val resource by option(ArgType.String, "resource", "r", "Another name for the only resource of the file")

    override fun createCliCommand(options: CliOptions): CliCommand = Import(options, file, resource)
}
