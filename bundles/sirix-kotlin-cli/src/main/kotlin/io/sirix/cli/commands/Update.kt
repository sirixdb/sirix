package io.sirix.cli.commands

import com.google.gson.stream.JsonToken
import io.sirix.access.DatabaseType
import io.sirix.access.User
import io.sirix.access.trx.node.HashType
import io.sirix.api.NodeCursor
import io.sirix.service.json.shredder.JsonShredder
import io.sirix.service.xml.shredder.XmlShredder

class Update(
    options: io.sirix.cli.CliOptions,
    private val updateStr: String,
    val resource: String,
    private val insertMode: String?,
    private val nodeId: Long?,
    val user: User?,
    private val dropWhitespaceOnlyText: Boolean = false
) : CliCommand(options) {

    override fun execute() {
        val startMillis: Long = System.currentTimeMillis()
        cliPrinter.prnLnV("Execute Update")
        val result: String? = when (databaseType()) {
            DatabaseType.XML -> updateXml()
            DatabaseType.JSON -> updateJson()
            else -> throw IllegalArgumentException("Unknown Database Type!")
        }
        if (result != null) {
            cliPrinter.prnLn(result)
        }
        cliPrinter.prnLnV("Query executed (${System.currentTimeMillis() - startMillis}ms)")
    }

    private fun updateJson(): String? {
        val database = openJsonDatabase(user)

        database.use {
            val manager = database.beginResourceSession(resource)

            manager.use {
                val wtx = manager.beginNodeTrx()
                val (maxNodeKey, hash) = wtx.use {
                    if (nodeId != null) {
                        requireNode(wtx, nodeId)
                    }

                    if (wtx.isDocumentRoot && wtx.hasFirstChild()) {
                        wtx.moveToFirstChild()
                    }

                    if (insertMode == null) {
                        throw IllegalArgumentException("Insertion mode must be given for JSON Databases.")
                    }

                    val jsonReader = JsonShredder.createStringReader(updateStr)
                    val insertionModeByName = JsonInsertionMode.getInsertionModeByName(insertMode)

                    if (jsonReader.peek() != JsonToken.BEGIN_ARRAY && jsonReader.peek() != JsonToken.BEGIN_OBJECT) {
                        when (jsonReader.peek()) {
                            JsonToken.STRING -> insertionModeByName.insertString(wtx, jsonReader)
                            JsonToken.NULL -> insertionModeByName.insertNull(wtx, jsonReader)
                            JsonToken.NUMBER -> insertionModeByName.insertNumber(wtx, jsonReader)
                            JsonToken.BOOLEAN -> insertionModeByName.insertBoolean(wtx, jsonReader)
                            JsonToken.NAME -> insertionModeByName.insertObjectRecord(wtx, jsonReader)
                            else -> throw IllegalStateException()
                        }
                    } else {
                        insertionModeByName.insertSubtree(wtx, jsonReader)
                    }

                    if (nodeId != null) {
                        wtx.moveTo(nodeId)
                    }

                    if (wtx.isDocumentRoot && wtx.hasFirstChild()) {
                        wtx.moveToFirstChild()
                    }

                    Pair(wtx.maxNodeKey, wtx.hash)
                }

                if (maxNodeKey > 5000) {
                    if (manager.resourceConfig.hashType == HashType.NONE) {
                        return null
                    } else {
                        return hash.toString()
                    }
                } else {
                    return SerializerAdapter(manager, null).prettyPrint(true).startNodeKey(nodeId).serialize()
                }
            }
        }
    }

    private fun updateXml(): String? {
        val database = openXmlDatabase(user)

        database.use {
            val manager = database.beginResourceSession(resource)

            manager.use {
                val wtx = manager.beginNodeTrx()
                val (maxNodeKey, hash, resultKey) = wtx.use {
                    if (nodeId != null) {
                        requireNode(wtx, nodeId)
                    }

                    if (wtx.isDocumentRoot && wtx.hasFirstChild())
                        wtx.moveToFirstChild()

                    // The subtree inserts skip such a target, which would publish a revision without a change.
                    require(!wtx.isAttribute && !wtx.isNamespace) {
                        "Node $nodeId is an attribute or a namespace: nothing can be inserted at it or replace it."
                    }

                    val content = XmlShredder.createStringReader(updateStr)
                    val xmlReader =
                        if (dropWhitespaceOnlyText) XmlShredder.dropWhitespaceOnlyText(content) else content

                    // Without a mode the addressed node is replaced, as in the REST update.
                    val mode = insertMode?.let { XmlInsertionMode.getInsertionModeByName(it) } ?: XmlInsertionMode.REPLACE
                    val insertedKey = wtx.maxNodeKey + 1
                    mode.insert(wtx, xmlReader)
                    wtx.commit()

                    // A replaced node is gone; the result is then the element inserted in its place.
                    val resultKey = if (nodeId == null || wtx.moveTo(nodeId)) nodeId else insertedKey
                    if (resultKey != null) wtx.moveTo(resultKey)

                    if (wtx.isDocumentRoot && wtx.hasFirstChild())
                        wtx.moveToFirstChild()

                    Triple(wtx.maxNodeKey, wtx.hash, resultKey)
                }

                if (maxNodeKey > 5000) {
                    if (manager.resourceConfig.hashType == HashType.NONE) {
                        return null
                    } else {
                        return hash.toString()
                    }
                } else {
                    return SerializerAdapter(manager, null).prettyPrint(true).startNodeKey(resultKey).serialize()
                }
            }
        }
    }

    /** A key that names no node must not redirect the update to the node the cursor happens to be on. */
    private fun requireNode(cursor: NodeCursor, nodeId: Long) {
        require(cursor.moveTo(nodeId)) { "Node with ID $nodeId not found." }
    }
}
