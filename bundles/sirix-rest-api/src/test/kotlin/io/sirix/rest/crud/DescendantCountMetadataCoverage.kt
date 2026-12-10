package io.sirix.rest.crud

import io.vertx.core.json.JsonArray
import io.vertx.core.json.JsonObject
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue

object DescendantCountMetadataCoverage {
    fun verify(value: Any?, revision: Int, expected: Map<Int, Set<Long>>, context: String,
               visit: (Int, JsonObject) -> Unit) {
        val seen = HashMap<Int, MutableSet<Long>>()
        walk(value, revision) { selected, metadata ->
            seen.getOrPut(selected) { HashSet() }.add(metadata.getLong("nodeKey"))
            visit(selected, metadata)
        }
        assertEquals(expected.keys, seen.keys, "$context: every requested revision must emit metadata")
        for ((selected, keys) in expected) {
            assertTrue(seen.getValue(selected).containsAll(keys),
                "$context revision $selected: missing metadata keys ${keys - seen.getValue(selected)}")
        }
    }

    fun walk(value: Any?, revision: Int, visit: (Int, JsonObject) -> Unit) {
        when (value) {
            is JsonObject -> {
                val current = if (value.containsKey("revisionNumber") && value.containsKey("revision"))
                    value.getInteger("revisionNumber") else revision
                val metadata = value.getValue("metadata")
                if (metadata is JsonObject && metadata.containsKey("nodeKey")) visit(current, metadata)
                for (name in value.fieldNames()) {
                    if (name != "metadata") walk(value.getValue(name), current, visit)
                }
            }
            is JsonArray -> for (element in value) walk(element, revision, visit)
            else -> Unit
        }
    }
}
