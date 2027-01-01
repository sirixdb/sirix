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
import io.sirix.access.DatabaseType
import io.sirix.access.Databases
import io.sirix.access.ResourceConfiguration
import io.sirix.exception.SirixUsageException
import io.sirix.query.json.JsonDBItem
import io.sirix.query.node.XmlDBNode
import kotlinx.coroutines.coroutineScope
import java.nio.file.Path
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicReference
import kotlin.concurrent.thread

/**
 * `ov:after($item)` answers the item after another writer has committed to its resource, as an
 * overlapping request does, as often as [foreign] allows. A writer that has to wait goes on waiting
 * while the query continues. `ov:next()` answers a different database for every evaluation, and
 * `ov:meet($item)` answers the item when as many evaluations as [expect] names have come there.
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
        withJsonWriter(databaseOf(resource), resource.name, value) {}

    private fun commitXml(resource: ResourceConfiguration, value: Int) =
        withXmlWriter(databaseOf(resource), resource.name, value) {}

    /** Inserts [value], runs [beforeTheCommit] with the writer open and commits. */
    private inline fun withJsonWriter(path: Path, resource: String, value: Int, beforeTheCommit: () -> Unit) =
        Databases.openJsonDatabase(path).use { database ->
            database.beginResourceSession(resource).use { session ->
                session.beginNodeTrx().use { writer ->
                    writer.moveToDocumentRoot()
                    writer.moveToFirstChild()
                    writer.insertNumberValueAsLastChild(value)
                    beforeTheCommit()
                    writer.commit()
                }
            }
        }

    private inline fun withXmlWriter(path: Path, resource: String, value: Int, beforeTheCommit: () -> Unit) =
        Databases.openXmlDatabase(path).use { database ->
            database.beginResourceSession(resource).use { session ->
                session.beginNodeTrx().use { writer ->
                    writer.moveToDocumentRoot()
                    writer.moveToFirstChild()
                    writer.insertElementAsFirstChild(QNm("f$value"))
                    beforeTheCommit()
                    writer.commit()
                }
            }
        }

    /**
     * Sends [request] while another writer of resource `r` is open, which commits `1001` when the
     * request has had the time to get as far as its own writer.
     */
    suspend fun <T> whileAWriterIsAtWork(database: Path, request: suspend () -> T): T = coroutineScope {
        val open = CountDownLatch(1)
        val writer = thread {
            val hold: () -> Unit = {
                open.countDown()
                Thread.sleep(300)
            }
            if (Databases.getDatabaseType(database) == DatabaseType.XML) {
                withXmlWriter(database, "r", 1001, hold)
            } else {
                withJsonWriter(database, "r", 1001, hold)
            }
        }
        check(open.await(10, TimeUnit.SECONDS)) { "no writer was opened" }
        request().also { writer.join(10_000) }
    }

    /** A different database for every evaluation: `j`, `k`, `l`. */
    private object Next : AbstractFunction(QNm("urn:overlap", "ov", "next"), Signature(SequenceType(AtomicType.STR, Cardinality.One)), true) {
        private fun readResolve(): Any = Next
        override fun execute(context: StaticContext?, query: QueryContext?, arguments: Array<Sequence?>): Item =
            Str(listOf("j", "k", "l")[calls.get() % 3])
    }

    private val meeting = AtomicReference(CountDownLatch(0))

    /** The next [requests] evaluations wait for each other, so that they have read before one is saved. */
    fun expect(requests: Int) = meeting.set(CountDownLatch(requests))

    private object Meet : AbstractFunction(QNm("urn:overlap", "ov", "meet"), Signature(SequenceType.ITEM, SequenceType.ITEM), true) {
        private fun readResolve(): Any = Meet
        override fun execute(context: StaticContext?, query: QueryContext?, arguments: Array<Sequence?>): Sequence? {
            val others = meeting.get()
            others.countDown()
            // A request that has to wait for a writer cannot come: the others go on without it.
            others.await(200, TimeUnit.MILLISECONDS)
            return arguments[0]
        }
    }

    fun register() {
        Namespaces.predefine("ov", "urn:overlap")
        Functions.predefine(this)
        Functions.predefine(Meet)
        Functions.predefine(Next)
    }
}
