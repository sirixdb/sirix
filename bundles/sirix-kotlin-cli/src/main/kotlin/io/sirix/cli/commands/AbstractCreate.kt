package io.sirix.cli.commands

import io.sirix.access.ResourceConfiguration
import io.sirix.access.trx.node.HashType
import io.sirix.api.Database
import kotlin.system.exitProcess


abstract class AbstractCreate(
    options: io.sirix.cli.CliOptions,
    private val dataOptions: DataCommandOptions?,
    private val descendantCounts: Boolean = true,
    private val hashType: HashType? = null
) : CliCommand(options) {


    protected abstract fun createDatabase(): Boolean

    protected abstract fun insertData()

    @Throws(IllegalStateException::class)
    override fun execute() {
        requireSupportedHashKind()
        requireCountsWithHashes(chosenHashType(hashType), descendantCounts)

        if (createDatabase()) {
            cliPrinter.prnLnV("Database '${options.location}' created.")
        } else {
            cliPrinter.prnLnV("Database '${options.location}' not created!")
            exitProcess(1)
        }

        if (dataOptions != null) {
            insertData()
            cliPrinter.prnLnV("Data inserted")
        }
    }


    protected fun createOrRemoveAndCreateResource(database: Database<*>, resourceName: String) {
        val resConfig = ResourceConfiguration.Builder(resourceName)
            .hashType(chosenHashType(hashType))
            .descendantCounts(descendantCounts)
            .build()
        if (!database.createResource(resConfig)) {
            database.removeResource(resourceName)
            database.createResource(resConfig)
        }
    }

}