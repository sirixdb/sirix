package io.sirix.cli.parser

import io.sirix.cli.commands.CliCommand
import io.sirix.cli.commands.CreateResource

class CreateResourceSubCommand : AbstractUserCommand("create-resource", "Creation of a resource(s).") {

    private val resourceNames by argument(CliArgType.Csv(), "Name(s) of the resource(s)")
    private val descendantCounts by option(
        CliArgType.StrictBoolean,
        DESCENDANT_COUNTS_OPTION,
        description = DESCENDANT_COUNTS_DESCRIPTION
    )
    private val hashType by option(CliArgType.NodeHashType, HASH_TYPE_OPTION, description = HASH_TYPE_DESCRIPTION)

    override fun createCliCommand(options: io.sirix.cli.CliOptions): CliCommand {
        return CreateResource(options, resourceNames, user, descendantCounts ?: true, hashType)
    }
}