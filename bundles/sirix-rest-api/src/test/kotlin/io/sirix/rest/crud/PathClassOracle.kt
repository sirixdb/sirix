package io.sirix.rest.crud

import io.sirix.rest.crud.RestPathSummaryFixture.Companion.array
import io.sirix.rest.crud.RestPathSummaryFixture.Companion.key
import io.sirix.rest.crud.RestPathSummaryFixture.Companion.xmlStep
import io.vertx.core.json.JsonArray
import io.vertx.core.json.JsonObject
import org.w3c.dom.Element
import org.w3c.dom.Node
import org.w3c.dom.ProcessingInstruction
import javax.xml.XMLConstants

/** The occurrences of each path class of a document. */
private typealias Classes = MutableMap<List<JsonObject>, Int>

/** The path classes REST-502 names for a parsed JSON document; shares no code with the path summary. */
internal fun classesOfJson(document: Any?): Map<List<JsonObject>, Int> =
    HashMap<List<JsonObject>, Int>().also { addJson(document, emptyList(), it) }

/** The path classes REST-502 names for a parsed XML document; shares no code with the path summary. */
internal fun classesOfXml(root: Node): Map<List<JsonObject>, Int> =
    HashMap<List<JsonObject>, Int>().also { addXml(root, emptyList(), it) }

private fun addJson(value: Any?, path: List<JsonObject>, classes: Classes) {
    when (value) {
        is JsonObject -> for (name in value.fieldNames()) {
            val member = path.plusElement(key(name))
            classes.merge(member, 1, Int::plus)
            addJson(value.getValue(name), member, classes)
        }
        is JsonArray -> {
            val elements = path.plusElement(array())
            classes.merge(elements, 1, Int::plus)
            for (element in value) addJson(element, elements, classes)
        }
    }
}

private fun addXml(node: Node, path: List<JsonObject>, classes: Classes) {
    if (node is ProcessingInstruction) {
        classes.merge(path.plusElement(JsonObject().put("kind", "processingInstruction").put("name", node.target)), 1, Int::plus)
    }
    if (node !is Element) return
    val element = path.plusElement(xmlStep("element", node.localName, node.namespaceURI.orEmpty()))
    classes.merge(element, 1, Int::plus)
    for (index in 0 until node.attributes.length) {
        val attribute = node.attributes.item(index)
        val step = if (attribute.namespaceURI == XMLConstants.XMLNS_ATTRIBUTE_NS_URI) {
            xmlStep("namespace", if (attribute.prefix == null) "" else attribute.localName, attribute.nodeValue)
        } else {
            xmlStep("attribute", attribute.localName, attribute.namespaceURI.orEmpty())
        }
        classes.merge(element.plusElement(step), 1, Int::plus)
    }
    for (index in 0 until node.childNodes.length) addXml(node.childNodes.item(index), element, classes)
}
