package com.spacejump.app.data

import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicInteger

/**
 * Thread-safe pool of Gemini API keys with round-robin selection and per-key cooldown
 * after HTTP 429 / quota exhaustion errors.
 *
 * Note: Google enforces Gemini API quotas per Cloud/AI Studio project, so multiple keys
 * provide additional throughput when each key belongs to a separate project.
 */
class GeminiKeyPool(
    rawKeys: List<String>,
    private val clock: () -> Long = { System.currentTimeMillis() },
    private val cooldownMs: Long = DEFAULT_COOLDOWN_MS,
) {
    val keys: List<String> = rawKeys
        .flatMap { parse(it) }
        .distinct()

    private val cursor = AtomicInteger(0)
    private val cooldownUntil = ConcurrentHashMap<String, Long>()

    val size: Int get() = keys.size
    val isEmpty: Boolean get() = keys.isEmpty()

    /** Returns the next healthy key (round-robin), or the least-recently-cooled key if all are cooling down. */
    fun nextKey(exclude: Set<String> = emptySet()): String? {
        if (keys.isEmpty()) return null
        val candidates = keys.filter { it !in exclude }
        if (candidates.isEmpty()) return null
        val now = clock()
        val start = Math.floorMod(cursor.getAndIncrement(), candidates.size)
        for (offset in candidates.indices) {
            val idx = (start + offset) % candidates.size
            val k = candidates[idx]
            if ((cooldownUntil[k] ?: 0L) <= now) {
                cursor.set((idx + 1) % candidates.size)
                return k
            }
        }
        // All remaining candidates are in cooldown: return the one whose cooldown expires earliest.
        return candidates.minByOrNull { cooldownUntil[it] ?: 0L }
    }

    /** Marks [key] as temporarily rate-limited so other keys are tried first. */
    fun markRateLimited(key: String) {
        cooldownUntil[key] = clock() + cooldownMs
    }

    /** Clears cooldown for [key] after a successful response. */
    fun markHealthy(key: String) {
        cooldownUntil.remove(key)
    }

    companion object {
        const val DEFAULT_COOLDOWN_MS = 60_000L

        /** Parses newline-, comma-, or whitespace-separated API keys, discarding blanks and duplicates. */
        fun parse(raw: String): List<String> = raw
            .split(Regex("[\\s,;]+"))
            .map { it.trim() }
            .filter { it.isNotEmpty() }
            .distinct()
    }
}
