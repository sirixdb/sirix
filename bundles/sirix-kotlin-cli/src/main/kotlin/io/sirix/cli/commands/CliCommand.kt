package io.sirix.cli.commands

import io.sirix.access.DatabaseType
import io.sirix.access.Databases
import io.sirix.access.Databases.openJsonDatabase
import io.sirix.access.Databases.openXmlDatabase
import io.sirix.access.ResourceConfiguration
import io.sirix.access.User
import io.sirix.access.trx.node.DescendantCountSupport
import io.sirix.access.trx.node.HashType
import io.sirix.api.Database
import io.sirix.api.json.JsonResourceSession
import io.sirix.api.xml.XmlResourceSession
import java.nio.file.Path
import java.nio.file.Paths

abstract class CliCommand(protected val options: io.sirix.cli.CliOptions) {

    protected val cliPrinter = io.sirix.cli.CliPrinter(options.verbose)

    abstract fun execute()

    /**
     * Refuses an unsupported `sirix.hashType` process choice before a command creates anything
     * (CONF-111). The commands that create resources take their hash type from that property unless
     * `--hash-type` names one, and the engine refuses to start with an unsupported value either way;
     * left unchecked, the refusal would only surface once the database directory exists.
     *
     * @throws IllegalArgumentException naming the rejected choice and the supported kinds
     */
    protected fun requireSupportedHashKind() {
        val choice = System.getProperty(ResourceConfiguration.HASH_TYPE_PROPERTY) ?: return
        try {
            HashType.fromString(choice)
        } catch (unsupported: IllegalArgumentException) {
            throw IllegalArgumentException("${ResourceConfiguration.HASH_TYPE_PROPERTY}: ${unsupported.message}", unsupported)
        }
    }

    /**
     * The hash type of a resource to create: the one named by `--hash-type`, else the process default.
     * [requireSupportedHashKind] must run first.
     */
    protected fun chosenHashType(requested: HashType?): HashType =
        requested ?: ResourceConfiguration.DEFAULT_HASH_TYPE

    /**
     * Refuses node hashes without descendant counts before a command creates anything (CONF-110).
     *
     * @throws IllegalArgumentException naming both settings
     */
    protected fun requireCountsWithHashes(hashType: HashType, descendantCounts: Boolean) {
        DescendantCountSupport.requireCountsWithHashes(hashType, descendantCounts)
    }

    protected fun path(): Path {
        return Paths.get(options.location)
    }

    protected fun databaseType(): DatabaseType = Databases.getDatabaseType(path())

    protected fun openDatabase(user: User?): Database<*> {
        return when (databaseType()) {
            DatabaseType.XML -> openXmlDatabase(user)
            DatabaseType.JSON -> openJsonDatabase(user)
            else -> throw IllegalStateException("Unknown Database Type!")
        }

    }

    protected fun openJsonDatabase(user: User?): Database<JsonResourceSession> {
        return when {
            user != null -> {
                openJsonDatabase(path(), user)
            }
            else -> {
                openJsonDatabase(path())
            }
        }
    }

    protected fun openXmlDatabase(user: User?): Database<XmlResourceSession> {
        return when {
            user != null -> {
                openXmlDatabase(path(), user)
            }
            else -> {
                openXmlDatabase(path())
            }
        }
    }
}
