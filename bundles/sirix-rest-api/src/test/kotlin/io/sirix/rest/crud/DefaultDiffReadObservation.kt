package io.sirix.rest.crud

import com.sun.management.ThreadMXBean
import io.sirix.access.Databases
import io.sirix.index.IndexType
import io.sirix.service.json.serialize.DiffReadWork
import java.lang.management.ManagementFactory
import java.nio.file.Path
import java.util.EnumMap
import java.util.concurrent.CountDownLatch

/** Binding of the independent REST-309/310 tests to actual request work events. */
internal class DefaultDiffReadObservation : DiffReadObservation {
    override fun observe(id: String, hold: DiffReadObservation.Hold): DiffReadObservation.Observation =
        Capture(id, hold)

    override fun hasOrderedSubtreeEvidence(database: Path, resource: String, old: Int, new: Int, key: Long): Boolean =
        Databases.openJsonDatabase(database).use { db ->
            db.beginResourceSession(resource).use { session ->
                session.beginNodeReadOnlyTrx(old).use { before ->
                    session.beginNodeReadOnlyTrx(new).use { after ->
                        val lhs = before.storageEngineReader
                        val rhs = after.storageEngineReader
                        val checked = HashSet<Long>()
                        if (!before.moveTo(key)) return false
                        do {
                            val page = lhs.pageKey(before.nodeKey, IndexType.DOCUMENT)
                            if (checked.add(page)) {
                                val a = lhs.getLeafPageReference(page, 0, IndexType.DOCUMENT) ?: return false
                                val b = rhs.getLeafPageReference(page, 0, IndexType.DOCUMENT) ?: return false
                                // Same durable page and same revision fragments cover every record
                                // and ordered structural link in this page, not merely its hash.
                                if (a.key < 0 || a.key != b.key || a.pageFragments != b.pageFragments) return false
                            }
                            if (before.moveToFirstChild()) continue
                            while (before.nodeKey != key && !before.hasRightSibling()) {
                                check(before.moveToParent())
                            }
                            if (before.nodeKey == key) break
                            check(before.moveToRightSibling())
                        } while (true)
                        true
                    }
                }
            }
        }

    override fun hasSiblingOrderEvidence(database: Path, resource: String, old: Int, new: Int, key: Long): Boolean =
        Databases.openJsonDatabase(database).use { db ->
            db.beginResourceSession(resource).use { session ->
                session.beginNodeReadOnlyTrx(old).use { before ->
                    session.beginNodeReadOnlyTrx(new).use { after ->
                        val lhs = before.storageEngineReader
                        val rhs = after.storageEngineReader
                        val checked = HashSet<Long>()
                        fun sharedRecordPage(node: Long): Boolean {
                            val page = lhs.pageKey(node, IndexType.DOCUMENT)
                            if (!checked.add(page)) return true
                            val a = lhs.getLeafPageReference(page, 0, IndexType.DOCUMENT) ?: return false
                            val b = rhs.getLeafPageReference(page, 0, IndexType.DOCUMENT) ?: return false
                            return a.key >= 0 && a.key == b.key && a.pageFragments == b.pageFragments
                        }
                        if (!before.moveTo(key) || !after.moveTo(key) || !sharedRecordPage(key)) return false
                        if (before.moveToFirstChild()) {
                            do {
                                if (!sharedRecordPage(before.nodeKey)) return false
                            } while (before.moveToRightSibling())
                        }
                        true
                    }
                }
            }
        }

    private class Capture(id: String, private val hold: DiffReadObservation.Hold) :
        DiffReadObservation.Observation, DiffReadWork.Observer {
        private val lock = Any()
        private val held = CountDownLatch(1)
        private val released = CountDownLatch(1)
        private val closed = CountDownLatch(1)
        private val finished = CountDownLatch(1)
        private val allocation = ManagementFactory.getThreadMXBean() as ThreadMXBean
        private var worker = -1L
        private var startedBytes = 0L
        private var traceBytes = 0L
        private var allocated = 0L
        private var reads = 0L
        private val positions = HashMap<Long, Long>()
        private val purposes = EnumMap<DiffReadObservation.ReadPurpose, MutableMap<Long, Long>>(
            DiffReadObservation.ReadPurpose::class.java
        ).apply { for (purpose in DiffReadObservation.ReadPurpose.entries) put(purpose, HashMap()) }
        private val byRevision = HashMap<Int, MutableMap<DiffReadObservation.ReadPurpose, MutableMap<Long, Long>>>()
        private var plain = false
        private val files = HashMap<String, Int>()
        private val absent = ArrayList<Int>()
        private var readers = 0
        private var writes = 0L
        private var compared = false
        private var atClose: DiffReadObservation.AtClose? = null
        private val registration = DiffReadObservers.register(id, this)

        override fun workerStarted() {
            check(allocation.isThreadAllocatedMemorySupported)
            if (!allocation.isThreadAllocatedMemoryEnabled) allocation.isThreadAllocatedMemoryEnabled = true
            worker = Thread.currentThread().threadId()
            startedBytes = allocation.getThreadAllocatedBytes(worker)
        }

        override fun workerFinished() {
            synchronized(lock) {
                allocated = allocation.getThreadAllocatedBytes(worker) - startedBytes - traceBytes
            }
        }

        // Exclude allocations made by the observer's map/list/counter recording,
        // while retaining all allocations of the actual server worker.
        private inline fun trace(action: () -> Unit) {
            val before = allocation.getThreadAllocatedBytes(worker)
            synchronized(lock) { action() }
            traceBytes += allocation.getThreadAllocatedBytes(worker) - before
        }

        override fun plainSerializationStarted() {
            plain = true
        }

        override fun recordRead(key: Long, purpose: DiffReadWork.Purpose, revision: Int) = trace {
            reads++
            positions[key] = (positions[key] ?: 0L) + 1
            val readPurpose = DiffReadObservation.ReadPurpose.valueOf(purpose.name)
            val attributed = purposes.getValue(readPurpose)
            attributed[key] = (attributed[key] ?: 0L) + 1
            val onRevision = byRevision.getOrPut(revision) {
                EnumMap<DiffReadObservation.ReadPurpose, MutableMap<Long, Long>>(
                    DiffReadObservation.ReadPurpose::class.java
                ).apply { for (kind in DiffReadObservation.ReadPurpose.entries) put(kind, HashMap()) }
            }.getValue(readPurpose)
            onRevision[key] = (onRevision[key] ?: 0L) + 1
        }

        override fun comparisonStarted() {
            trace { compared = true }
            if (hold == DiffReadObservation.Hold.COMPARISON) pause()
        }

        override fun fileRead(name: String) {
            trace { files[name] = (files[name] ?: 0) + 1 }
            if (hold == DiffReadObservation.Hold.COMPOSITION && files.values.sum() == 1) pause()
        }

        override fun absentOperation(reads: Int) = trace { absent.add(reads) }
        override fun readerOpened() = trace { readers++ }
        override fun readerClosed() = trace { readers-- }
        override fun fileWritten() = trace { writes++ }

        override fun httpClosed() {
            synchronized(lock) { atClose = DiffReadObservation.AtClose(reads, files.values.sum()) }
            closed.countDown()
        }

        override fun requestFinished() {
            finished.countDown()
        }

        private fun pause() {
            held.countDown()
            released.await()
        }

        override fun awaitHeld() = held.await()
        override fun release() = released.countDown()
        override fun awaitHttpClose() = closed.await()
        override fun awaitFinished() = finished.await()

        override fun snapshot(): DiffReadObservation.Counters = synchronized(lock) {
            DiffReadObservation.Counters(reads, positions.toMap(), purposes.mapValues { it.value.toMap() },
                files.toMap(), absent.toList(), if (plain) 0 else reads, allocated, readers, writes, compared, atClose,
                byRevision.mapValues { entry -> entry.value.mapValues { it.value.toMap() } })
        }

        override fun close() {
            release()
            registration.close()
        }
    }
}
