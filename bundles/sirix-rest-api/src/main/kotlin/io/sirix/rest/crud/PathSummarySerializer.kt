package io.sirix.rest.crud

import com.fasterxml.jackson.core.io.JsonStringEncoder
import io.sirix.access.DatabaseType
import io.sirix.axis.DescendantAxis
import io.sirix.index.path.summary.PathSummaryReader
import io.sirix.node.NodeKind
import it.unimi.dsi.fastutil.ints.IntArrayList

/**
 * Writes the path classes of one revision as the typed rows of REST-502, in path-summary preorder.
 *
 * The rendered steps of the current row's ancestors stay in [segments], so a row appends only its own
 * step and never reads its ancestors again (REST-504).
 */
internal class PathSummarySerializer(
    private val paths: PathSummaryReader, private val type: DatabaseType, private val out: StringBuilder
) {
    private val quote = JsonStringEncoder.getInstance()
    private val segments = StringBuilder()

    /** Length of [segments] up to and including the step of each level of the current row. */
    private val ends = IntArrayList()

    /** Appends the rows, comma separated; [paths] stands on the document root, as it is opened. */
    fun serialize() {
        val axis = DescendantAxis(paths)
        while (axis.hasNext()) {
            axis.nextLong()
            if (!ends.isEmpty) out.append(',')
            val level = paths.level
            appendStep(level)
            out.append("{\"nodeKey\":").append(paths.nodeKey).append(",\"path\":\"")
            quote.quoteAsString(paths.path.toString(), out)
            out.append("\",\"references\":").append(paths.references)
                .append(",\"level\":").append(level)
                .append(",\"segments\":[").append(segments).append("]}")
        }
    }

    /** Replaces everything below the parent of the current row by the current row's own step. */
    private fun appendStep(level: Int) {
        ends.removeElements(level - 1, ends.size)
        if (level == 1) segments.setLength(0)
        else {
            segments.setLength(ends.getInt(level - 2))
            segments.append(',')
        }
        val kind = wireKind()
        segments.append("{\"kind\":\"").append(kind).append('"')
        if (kind != "array") {
            val name = paths.name
            appendMember("name", if (kind == "namespace") name.prefix else name.localName)
            if (type == DatabaseType.XML && kind != "processingInstruction") {
                appendMember("namespaceUri", name.namespaceURI)
            }
        }
        segments.append('}')
        ends.add(segments.length)
    }

    private fun appendMember(member: String, value: String) {
        segments.append(",\"").append(member).append("\":\"")
        quote.quoteAsString(value, segments)
        segments.append('"')
    }

    /** The step's `kind`. A stored kind the resource type has no step for fails the whole read (REST-503). */
    private fun wireKind(): String {
        val stored = paths.pathKind
        val kind = when (type) {
            DatabaseType.JSON -> when (stored) {
                NodeKind.OBJECT_NAMED_OBJECT -> "key"
                NodeKind.ARRAY -> "array"
                else -> null
            }
            DatabaseType.XML -> when (stored) {
                NodeKind.ELEMENT -> "element"
                NodeKind.ATTRIBUTE -> "attribute"
                NodeKind.NAMESPACE -> "namespace"
                NodeKind.PROCESSING_INSTRUCTION -> "processingInstruction"
                else -> null
            }
        }
        return kind ?: throw IllegalStateException("Path node ${paths.nodeKey} has kind $stored, which no $type step represents")
    }
}
