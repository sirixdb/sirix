package io.sirix.rest

import io.sirix.rest.crud.DescendantCountRestSupport
import io.vertx.core.http.HttpMethod

/** One operation of the bundled `openapi.yaml`: the subject of the suites that hold every operation to a rule. */
internal class DocumentedOperation private constructor(
    val method: HttpMethod, val path: String, val id: String,
    val statuses: List<Int>, val bodyTypes: List<String>, val answerTypes: Set<String>, private val parameters: List<Map<*, *>>
) {
    val queryParameters: List<String> get() = named("query")
    val headerParameters: List<String> get() = named("header")

    /** The operation's path for [database] and [resource], which must be percent-encoded already. */
    fun uri(database: String, resource: String): String =
        path.replace("{database}", database).replace("{resource}", resource)

    /**
     * Statuses whose answer the schema describes ahead of the handler: the path summary of REST-501 to
     * REST-503 (REST chapter, "Deferred endpoint conformance work"). The RestPathSummary suites hold them.
     */
    val aheadOfTheServer: Set<Int> get() = if (id == "getPathSummary") setOf(200, 400, 404) else emptySet()

    override fun toString(): String = id

    private fun named(location: String) = parameters.filter { it["in"] == location }.map { it["name"] as String }

    companion object {
        val all: List<DocumentedOperation> = read()

        private fun read(): List<DocumentedOperation> {
            val document = DescendantCountRestSupport.openApi(DescendantCountRestSupport.bundledOpenApi())
            val operations = ArrayList<DocumentedOperation>()
            for ((path, item) in DescendantCountRestSupport.objectAt(document, "paths")) {
                item as Map<*, *>
                for ((method, operation) in item) {
                    if (method == "parameters") continue
                    operation as Map<*, *>
                    val parameters = listOf(item, operation).flatMap { it["parameters"] as? List<*> ?: emptyList<Any>() }
                    val content = (operation["requestBody"] as? Map<*, *>)?.get("content") as? Map<*, *>
                    operations += DocumentedOperation(
                        HttpMethod.valueOf((method as String).uppercase()), path as String, operation["operationId"] as String,
                        (operation["responses"] as Map<*, *>).keys.map { (it as String).toInt() },
                        content?.keys.orEmpty().map { it as String },
                        (operation["responses"] as Map<*, *>).values.flatMap { response ->
                            val answer = DescendantCountRestSupport.resolve(document, response!!)["content"] as? Map<*, *>
                            answer?.keys.orEmpty().map { it as String }
                        }.toSet(),
                        parameters.map { DescendantCountRestSupport.resolve(document, it!!) }
                    )
                }
            }
            return operations
        }
    }
}
