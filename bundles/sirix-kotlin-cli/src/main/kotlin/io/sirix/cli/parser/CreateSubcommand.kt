package io.sirix.cli.parser

import kotlinx.cli.ArgType
import io.sirix.access.DatabaseType
import io.sirix.cli.commands.CliCommand
import io.sirix.cli.commands.JsonCreate
import io.sirix.cli.commands.XmlCreate
import io.sirix.service.xml.shredder.XmlLoadOptions

class CreateSubcommand : AbstractDataCommand("create", "Create a Sirix DB") {
    private val type by argument(ArgType.Choice(listOf("xml", "json"), { it }), "The Type of the Database")

    private val descendantCounts by option(
        CliArgType.StrictBoolean,
        DESCENDANT_COUNTS_OPTION,
        description = DESCENDANT_COUNTS_DESCRIPTION
    )
    private val hashType by option(CliArgType.NodeHashType, HASH_TYPE_OPTION, description = HASH_TYPE_DESCRIPTION)
    private val dropWhitespaceOnlyText by option(
        CliArgType.StrictBoolean,
        DROP_WHITESPACE_ONLY_TEXT_OPTION,
        description = DROP_WHITESPACE_ONLY_TEXT_DESCRIPTION
    )
    private val ignoreExternalDefinitions by option(
        CliArgType.StrictBoolean,
        IGNORE_EXTERNAL_DEFINITIONS_OPTION,
        description = IGNORE_EXTERNAL_DEFINITIONS_DESCRIPTION
    )
    private var dataBasetype: DatabaseType? = null

    override fun execute() {
        super.execute()
        dataBasetype = DatabaseType.valueOf(type.uppercase())
    }

    override fun createCliCommand(options: io.sirix.cli.CliOptions): CliCommand {
        return when (dataBasetype) {
            DatabaseType.XML -> XmlCreate(
                options, dataCommandOptions, descendantCounts ?: true, hashType,
                XmlLoadOptions(dropWhitespaceOnlyText ?: false, ignoreExternalDefinitions ?: false)
            )
            DatabaseType.JSON -> JsonCreate(options, dataCommandOptions, descendantCounts ?: true, hashType)
            else -> throw IllegalStateException("Unknown DatabaseType '$type'!")
        }
    }
}
