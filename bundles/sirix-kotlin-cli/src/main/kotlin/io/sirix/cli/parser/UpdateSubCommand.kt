package io.sirix.cli.parser

import kotlinx.cli.ArgType
import kotlinx.cli.required
import io.sirix.cli.commands.CliCommand
import io.sirix.cli.commands.Update
import io.sirix.service.xml.shredder.XmlLoadOptions

class UpdateSubCommand : AbstractUserCommand("update", "Update command") {

    val resource by option(ArgType.String, "resource", "r", "The name of the resource.").required()
    private val nodeId by option(CliArgType.Long(), "node-id", "nid", "The node id.")
    private val insertMode by option(
        ArgType.Choice(listOf("as-first-child", "as-right-sibling", "as-left-sibling", "replace"), { it }),
        "insert-mode",
        "im",
        "JSON Databases: Required. Valid vales: [as-first-child, as-right-sibling]. XML Databases: Mapped to 'replace' if not set"
    )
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
    private val updateStr by argument(ArgType.String, description = "The Udate String.")

    override fun createCliCommand(options: io.sirix.cli.CliOptions): CliCommand {
        return Update(
            options, updateStr, resource, insertMode, nodeId, user,
            XmlLoadOptions(dropWhitespaceOnlyText ?: false, ignoreExternalDefinitions ?: false)
        )
    }
}
