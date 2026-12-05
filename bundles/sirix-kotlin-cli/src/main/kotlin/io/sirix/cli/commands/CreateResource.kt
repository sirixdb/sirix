package io.sirix.cli.commands

import io.sirix.access.ResourceConfiguration
import io.sirix.access.User

class CreateResource(
    options: io.sirix.cli.CliOptions,
    private val resourceNames: List<String>,
    private val user: User?,
    private val descendantCounts: Boolean = true
) : CliCommand(options) {

    override fun execute() {
        requireSupportedHashKind()
        requireCountsWithHashes(descendantCounts)

        val database = openDatabase(user)

        database.use {
            resourceNames.forEach {
                if (database.createResource(ResourceConfiguration.Builder(it).descendantCounts(descendantCounts).build())) {
                    cliPrinter.prnLnV("Resource $it created")
                } else {
                    cliPrinter.prnLnV("Resource $it not created")
                }
            }
        }
    }

}