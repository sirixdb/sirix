package io.sirix.rest.crud

import io.brackit.query.QueryContext
import io.brackit.query.atomic.QNm
import io.brackit.query.atomic.Str
import io.brackit.query.function.AbstractFunction
import io.brackit.query.jdm.Item
import io.brackit.query.jdm.Sequence
import io.brackit.query.jdm.Signature
import io.brackit.query.jdm.type.AtomicType
import io.brackit.query.jdm.type.Cardinality
import io.brackit.query.jdm.type.SequenceType
import io.brackit.query.module.Functions
import io.brackit.query.module.Namespaces
import io.brackit.query.module.StaticContext
import io.sirix.access.Databases
import io.sirix.access.ResourceConfiguration
import io.sirix.exception.SirixUsageException
import io.sirix.query.json.JsonDBItem
import io.sirix.query.node.XmlDBNode
import java.nio.file.Path
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.atomic.AtomicInteger
import kotlin.concurrent.thread

/**
 * `ov:after($item)` answers the item after another writer has committed to its resource, as an
 * overlapping request does, as often as [foreign] allows. A writer that has to wait goes on waiting
 * while the query continues. `ov:next()` answers a different database for every evaluation.
 */
internal object Overlap : AbstractFunction(
    QNm("urn:overlap", "ov", "after"), Signature(SequenceType.ITEM, SequenceType.ITEM), true
) {
    /** How many more calls are overlapped. */
    val foreign = AtomicInteger()
    val calls = AtomicInteger()

    /** What the other writers inserted and were told is saved. */
    val saved: MutableList<Int> = CopyOnWriteArrayList()

    /** Runs when another writer has committed and the query goes on. */
    @Volatile
    var onSaved: () -> Unit = {}
    private val waiting: MutableList<Thread> = CopyOnWriteArrayList()

    private fun readResolve(): Any = Overlap

    fun restart(overlaps: Int) {
        settle()
        foreign.set(overlaps)
        calls.set(0)
        saved.clear()
    }

    fun settle() {
        waiting.forEach { it.join(20_000) }
        waiting.clear()
    }

    override fun execute(context: StaticContext?, query: QueryContext?, arguments: Array<Sequence?>): Sequence? {
        calls.incrementAndGet()
        if (foreign.getAndUpdate { maxOf(0, it - 1) } > 0) {
            val item = arguments[0]
            val value = 1000 + calls.get()
            val commit: () -> Unit = when (item) {
                is JsonDBItem -> item.trx.resourceSession.resourceConfig.let { { commitJson(it, value) } }
                is XmlDBNode -> item.trx.resourceSession.resourceConfig.let { { commitXml(it, value) } }
                else -> error("not stored: $item")
            }
            val writer = thread {
                try {
                    commit()
                    saved.add(value)
                    onSaved()
                } catch (_: SirixUsageException) {
                    // Another writer was busy for too long: this one saved nothing and says so.
                }
            }
            waiting.add(writer)
            writer.join(1_000)
        }
        return arguments[0]
    }

    private fun databaseOf(resource: ResourceConfiguration): Path = resource.resource.parent.parent

    private fun commitJson(resource: ResourceConfiguration, value: Int) =
        Databases.openJsonDatabase(databaseOf(resource)).use { database ->
            database.beginResourceSession(resource.name).use { session ->
                session.beginNodeTrx().use { writer ->
                    writer.moveToDocumentRoot()
                    writer.moveToFirstChild()
                    writer.insertNumberValueAsLastChild(value)
                    writer.commit()
                }
            }
        }

    private fun commitXml(resource: ResourceConfiguration, value: Int) =
        Databases.openXmlDatabase(databaseOf(resource)).use { database ->
            database.beginResourceSession(resource.name).use { session ->
                session.beginNodeTrx().use { writer ->
                    writer.moveToDocumentRoot()
                    writer.moveToFirstChild()
                    writer.insertElementAsFirstChild(QNm("f$value"))
                    writer.commit()
                }
            }
        }

    /** A different database for every evaluation: `j`, `k`, `l`. */
    private object Next : AbstractFunction(QNm("urn:overlap", "ov", "next"), Signature(SequenceType(AtomicType.STR, Cardinality.One)), true) {
        private fun readResolve(): Any = Next
        override fun execute(context: StaticContext?, query: QueryContext?, arguments: Array<Sequence?>): Item =
            Str(listOf("j", "k", "l")[calls.get() % 3])
    }

    fun register() {
        Namespaces.predefine("ov", "urn:overlap")
        Functions.predefine(this)
        Functions.predefine(Next)
    }
}
