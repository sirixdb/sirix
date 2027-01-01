package io.sirix.cli.commands

import io.sirix.access.DatabaseConfiguration
import io.sirix.access.Databases
import io.sirix.access.trx.node.HashType
import io.sirix.api.xml.XmlNodeTrx
import io.sirix.service.xml.shredder.XmlShredder
import java.io.FileInputStream
import java.nio.file.Paths
import javax.xml.stream.XMLEventReader

class XmlCreate(
    options: io.sirix.cli.CliOptions,
    private val dataOptions: DataCommandOptions?,
    descendantCounts: Boolean = true,
    hashType: HashType? = null,
    private val dropWhitespaceOnlyText: Boolean = false
) : AbstractCreate(options, dataOptions, descendantCounts, hashType) {

    override fun createDatabase(): Boolean {
        return Databases.createXmlDatabase(
            DatabaseConfiguration(
                Paths.get(options.location)
            )
        )
    }

    override fun insertData() {
        val database = openXmlDatabase(dataOptions!!.user)

        createOrRemoveAndCreateResource(database, dataOptions.resourceName)
        val manager = database.beginResourceSession(dataOptions.resourceName)
        manager.use {
            val wtx = manager.beginNodeTrx()
            wtx.use {
                wtx.insertSubtreeAsFirstChild(eventStream(), XmlNodeTrx.Commit.No)
                if (dataOptions.commitMessage.isNotEmpty()) {
                    wtx.commit(dataOptions.commitMessage)
                } else {
                    wtx.commit()
                }
            }
        }
    }

    private fun eventStream(): XMLEventReader {
        val content = content()
        return if (dropWhitespaceOnlyText) XmlShredder.dropWhitespaceOnlyText(content) else content
    }

    private fun content(): XMLEventReader {
        if (dataOptions!!.data.isNotEmpty()) {
            return XmlShredder.createStringReader(dataOptions.data)
        } else if (dataOptions.datafile.isNotEmpty()) {
            return XmlShredder.createFileReader(FileInputStream(dataOptions.datafile))
        }
        throw IllegalStateException("At least data or datafile has to be set!")
    }
}
