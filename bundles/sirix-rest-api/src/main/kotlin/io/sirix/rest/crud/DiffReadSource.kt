package io.sirix.rest.crud

import io.sirix.access.ResourceConfiguration
import io.sirix.diff.JsonDiffSidecar
import io.sirix.service.json.serialize.DiffReadCandidates
import io.sirix.service.json.serialize.DiffReadCancelledException
import io.sirix.service.json.serialize.DiffReadWork
import java.io.IOException
import java.nio.file.Files

/** REST-308: validate complete commit steps, then reduce to endpoint candidate keys. */
internal class DiffReadSource private constructor(val name: String, val candidates: DiffReadCandidates) {
    companion object {
        fun select(
            config: ResourceConfiguration, database: String, resource: String, incarnation: Long,
            oldRevision: Int, newRevision: Int, limit: Long, work: DiffReadWork
        ): DiffReadSource? {
            if (!config.storeDiffs()) return null
            val consecutive = newRevision - oldRevision == 1
            if (!consecutive && limit == 0L) return null

            val directory = config.resource.resolve(ResourceConfiguration.ResourcePaths.UPDATE_OPERATIONS.path)
            val candidates = DiffReadCandidates()
            var operations = 0L
            for (revision in oldRevision until newRevision) {
                work.check()
                val name = "diffFromRev${revision}toRev${revision + 1}.json"
                val path = directory.resolve(name)
                if (!Files.exists(path)) return null
                val step = try {
                    JsonDiffSidecar.read(path, resource, incarnation, revision, revision + 1, config.areDeweyIDsStored)
                } catch (e: DiffReadCancelledException) {
                    throw e
                } catch (_: IOException) {
                    return null
                } catch (_: RuntimeException) {
                    return null
                } finally {
                    // A held composition observes the read before any subsequent step opens.
                    work.fileRead(name)
                }
                val recordedDatabase = step.get("database")
                if (recordedDatabase == null || !recordedDatabase.isJsonPrimitive ||
                    !recordedDatabase.asJsonPrimitive.isString || recordedDatabase.asString != database
                ) return null
                val diffs = step.getAsJsonArray("diffs")
                operations += diffs.size()
                if (!consecutive && operations >= limit) return null
                candidates.addStep(diffs, work)
            }
            return DiffReadSource(if (consecutive) "recorded" else "accumulated", candidates)
        }
    }
}
