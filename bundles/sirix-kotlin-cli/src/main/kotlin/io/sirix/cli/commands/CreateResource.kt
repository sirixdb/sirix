package io.sirix.cli.commands

import io.sirix.access.ResourceConfiguration
import io.sirix.access.User
import io.sirix.access.trx.node.HashType

class CreateResource(
    options: io.sirix.cli.CliOptions,
    private val resourceNames: List<String>,
    private val user: User?,
    private val descendantCounts: Boolean = true,
    private val hashType: HashType? = null
) : CliCommand(options) {

    override fun execute() {
        requireSupportedHashKind()

        val database = openDatabase(user)

        database.use {
            resourceNames.forEach {
                val configuration = ResourceConfiguration.Builder(it)
                    .hashType(chosenHashType(hashType))
                    .descendantCounts(descendantCounts)
                    .build()
                if (database.createResource(configuration)) {
                    cliPrinter.prnLnV("Resource $it created")
                } else {
                    cliPrinter.prnLnV("Resource $it not created")
                }
            }
        }
    }

}