package io.sirix.cli.parser

import io.sirix.access.trx.node.HashType
import kotlinx.cli.ArgType
import java.time.LocalDateTime
import java.util.*

/** The option of the commands that create resources which chooses CONF-110's `descendantCounts`. */
internal const val DESCENDANT_COUNTS_OPTION = "descendant-counts"

internal const val DESCENDANT_COUNTS_DESCRIPTION =
    "Whether the created resource(s) store descendant counts: true (default) or false. " +
        "Node hashes (--hash-type ROLLING) require true."

/** The option of the commands that create resources which chooses CONF-111's hash type. */
internal const val HASH_TYPE_OPTION = "hash-type"

internal const val HASH_TYPE_DESCRIPTION =
    "The node hashes the created resource(s) store: NONE or ROLLING. " +
        "The default is NONE unless the JVM property sirix.hashType names another type, " +
        "which this option overrides; fixed at creation. " +
        "The REST API's ETag and If-Match do not depend on node hashes."

/** The option of the commands that read an XML document which leaves its texts of white space only out (JAPI-318). */
internal const val DROP_WHITESPACE_ONLY_TEXT_OPTION = "drop-whitespace-only-text"

internal const val DROP_WHITESPACE_ONLY_TEXT_DESCRIPTION =
    "XML only: whether texts of white space only, such as indentation, are left out: true or false (default). " +
        "Every other text keeps all of its characters."

/** The option of the commands that read an XML document which loads it without its external definitions (JAPI-320). */
internal const val IGNORE_EXTERNAL_DEFINITIONS_OPTION = "ignore-external-definitions"

internal const val IGNORE_EXTERNAL_DEFINITIONS_DESCRIPTION =
    "XML only: whether a document that names definitions outside itself, such as an XHTML, DocBook or XMark file, " +
        "is loaded without them: true or false (default: the document is refused). Nothing outside it is read."

abstract class CliArgType<T : Any>(hasParameter: kotlin.Boolean) : ArgType<T>(hasParameter) {

    object Uuid : CliArgType<UUID>(true) {
        override val description: kotlin.String
            get() = "{ xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx }"

        override fun convert(value: kotlin.String, name: kotlin.String): UUID = UUID.fromString(value)
    }

    /**
     * A boolean that must be spelled `true` or `false` (CONF-110): the value fixes a resource's record
     * layout for good, so nothing else is read as one of them.
     */
    object StrictBoolean : CliArgType<kotlin.Boolean>(true) {
        override val description: kotlin.String
            get() = "{ true | false }"

        override fun convert(value: kotlin.String, name: kotlin.String): kotlin.Boolean = when (value) {
            "true" -> true
            "false" -> false
            else -> throw IllegalArgumentException("Option $name is expected to be true or false. '$value' is provided.")
        }
    }

    /**
     * A supported node-hash type (CONF-111), matched without regard to letter case as on every other
     * creation surface. Anything else is refused, naming the value and the supported types.
     */
    object NodeHashType : CliArgType<HashType>(true) {
        override val description: kotlin.String
            get() = "{ NONE | ROLLING }"

        override fun convert(value: kotlin.String, name: kotlin.String): HashType = try {
            HashType.fromString(value)
        } catch (unsupported: IllegalArgumentException) {
            throw IllegalArgumentException("Option $name: ${unsupported.message}", unsupported)
        }
    }

    class Csv : ArgType<List<kotlin.String>>(true) {
        override val description: kotlin.String
            get() = "{ Comma separated List. \"a,b,c\" }"

        override fun convert(value: kotlin.String, name: kotlin.String): List<kotlin.String> =
            value.split(",").map { it.trim() }

    }

    class Timestamp : ArgType<LocalDateTime>(true) {
        override val description: kotlin.String
            get() = "{ 2020-12-20T18:44:39.464Z }"

        override fun convert(value: kotlin.String, name: kotlin.String): LocalDateTime = LocalDateTime.parse(value)
    }

    class Long : ArgType<kotlin.Long>(true) {
        override val description: kotlin.String
            get() = "{ Long }"

        override fun convert(value: kotlin.String, name: kotlin.String): kotlin.Long =
            value.toLongOrNull()
                ?: throw IllegalArgumentException("Option $name is expected to be long number. $value is provided.")
    }
}
