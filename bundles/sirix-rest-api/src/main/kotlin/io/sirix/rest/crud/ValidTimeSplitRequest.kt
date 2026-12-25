package io.sirix.rest.crud

import com.fasterxml.jackson.core.JacksonException
import com.fasterxml.jackson.core.JsonFactory
import com.fasterxml.jackson.core.JsonParser
import com.fasterxml.jackson.core.JsonToken
import io.sirix.service.validtime.ValidTimeRange
import io.sirix.service.validtime.ValidTimeSplitPatch

/**
 * The body of `POST /{database}/{resource}/valid-time/split` (VTP-602).
 *
 * @property patch the change of an update, or `null` for a delete
 */
internal class ValidTimeSplitRequest private constructor(
    val nodeKeys: LongArray,
    val portion: ValidTimeRange,
    val patch: ValidTimeSplitPatch?,
    val commitMessage: String?
) {
    companion object {
        /** Its parsers read a string, so that there is nothing to close. */
        private val JSON = JsonFactory()

        /**
         * Reads the body as text, because a tree of it would round the numbers of the patch.
         *
         * @param xml whether the patch is for the elements of an XML resource
         * @throws IllegalArgumentException (400) if the body does not have the form of VTP-602
         * @throws io.sirix.service.validtime.ValidTimeSplitException if the portion or the patch is refused
         */
        fun parse(body: String?, xml: Boolean): ValidTimeSplitRequest {
            require(!body.isNullOrBlank()) { OBJECT_REQUIRED }
            val members = HashMap<String, Any?>()
            try {
                readMembers(JSON.createParser(body), body, members)
            } catch (e: JacksonException) {
                throw IllegalArgumentException("The body is not JSON: ${e.originalMessage}", e)
            }
            val operation = members["operation"]
            require(operation == "update" || operation == "delete") { "operation must be \"update\" or \"delete\"" }
            for (required in listOf("nodeKeys", "from", "to")) {
                require(members.containsKey(required)) { "$required is required; from and to may be null" }
            }
            require(members.containsKey("patch") == (operation == "update")) {
                "patch is required for an update and not allowed for a delete"
            }
            return ValidTimeSplitRequest(
                members["nodeKeys"] as LongArray,
                ValidTimeRange.parse(members["from"] as String?, members["to"] as String?),
                (members["patch"] as String?)?.let(if (xml) ValidTimeSplitPatch::forXml else ValidTimeSplitPatch::forJson),
                members["commitMessage"] as String?
            )
        }

        /** Whether the body asks for a delete, which needs another role; `false` if it cannot be read. */
        fun isDelete(body: String?): Boolean =
            try {
                isDelete(JSON.createParser(body.orEmpty()))
            } catch (_: JacksonException) {
                // The handler reports it, after the role.
                false
            }

        private fun isDelete(parser: JsonParser): Boolean {
            parser.nextToken()
            while (parser.nextToken() == JsonToken.FIELD_NAME) {
                val isOperation = parser.currentName() == "operation"
                parser.nextToken()
                if (isOperation) {
                    return parser.text == "delete"
                }
                parser.skipChildren()
            }
            return false
        }

        private fun readMembers(parser: JsonParser, body: String, members: MutableMap<String, Any?>) {
            require(parser.nextToken() == JsonToken.START_OBJECT) { OBJECT_REQUIRED }
            while (parser.nextToken() == JsonToken.FIELD_NAME) {
                val name = parser.currentName()
                require(!members.containsKey(name)) { "The member \"$name\" occurs more than once" }
                parser.nextToken()
                members[name] = when (name) {
                    "operation", "from", "to", "commitMessage" -> textOrNull(parser, name)
                    "nodeKeys" -> nodeKeys(parser)
                    "patch" -> sourceText(parser, body)
                    else -> throw IllegalArgumentException(
                        "Supported members are operation, nodeKeys, from, to, patch and commitMessage, not \"$name\""
                    )
                }
            }
            require(parser.nextToken() == null) { "The body goes on after the object" }
        }

        private fun textOrNull(parser: JsonParser, name: String): String? = when (parser.currentToken()) {
            JsonToken.VALUE_STRING -> parser.text
            JsonToken.VALUE_NULL -> null
            else -> throw IllegalArgumentException("$name must be a string or null")
        }

        private fun nodeKeys(parser: JsonParser): LongArray {
            require(parser.currentToken() == JsonToken.START_ARRAY) { NODE_KEYS }
            var keys = LongArray(8)
            var size = 0
            while (parser.nextToken() != JsonToken.END_ARRAY) {
                require(parser.currentToken() == JsonToken.VALUE_NUMBER_INT) { NODE_KEYS }
                if (size == keys.size) {
                    keys = keys.copyOf(size * 2)
                }
                keys[size++] = parser.longValue
            }
            require(size > 0) { NODE_KEYS }
            return keys.copyOf(size)
        }

        /** The value at the parser as it stands in the body; the parser reads a text with character offsets. */
        private fun sourceText(parser: JsonParser, body: String): String {
            val start = parser.currentTokenLocation().charOffset.toInt()
            // The parser may not have read a string to its end; a scalar is refused as a patch anyway.
            parser.skipChildren()
            return body.substring(start, parser.currentLocation().charOffset.toInt())
        }

        private const val OBJECT_REQUIRED = "A JSON object body is required"
        private const val NODE_KEYS = "nodeKeys must be a non-empty array of 64-bit integers"
    }
}
