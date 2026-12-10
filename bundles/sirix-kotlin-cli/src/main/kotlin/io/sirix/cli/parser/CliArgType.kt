package io.sirix.cli.parser

import kotlinx.cli.ArgType
import java.time.LocalDateTime
import java.util.*

/** The option of the commands that create resources which chooses CONF-110's `descendantCounts`. */
internal const val DESCENDANT_COUNTS_OPTION = "descendant-counts"

internal const val DESCENDANT_COUNTS_DESCRIPTION =
    "Whether the created resource(s) store descendant counts: true (default) or false. " +
        "Node hashes (sirix.hashType=ROLLING) require true."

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
