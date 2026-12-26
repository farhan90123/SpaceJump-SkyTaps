package com.spacejump.app.model

import android.util.Base64
import com.spacejump.app.data.GeminiKeyPool
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.delay
import kotlinx.coroutines.withContext
import okhttp3.MediaType.Companion.toMediaType
import okhttp3.OkHttpClient
import okhttp3.Request
import okhttp3.RequestBody.Companion.toRequestBody
import org.json.JSONArray
import org.json.JSONObject
import java.io.IOException
import java.util.concurrent.TimeUnit

class PlannerException(message: String) : Exception(message)

interface Planner {
    val name: String
    suspend fun plan(request: PlanRequest, onMove: suspend (Move) -> Unit)

    /** Opens the connection ahead of the first request, so that request doesn't wait for it. */
    suspend fun warm() {}
}

object Models {
    const val GEMINI_38_FLASH = "gemini-3.8-flash"
    const val GEMINI_35_FLASH_LITE = "gemini-3.5-flash-lite"
    const val GEMINI_36_FLASH = "gemini-3.6-flash"
    const val GEMINI_31_FLASH_LITE = "gemini-3.1-flash-lite"

    const val DEFAULT_MAIN = GEMINI_38_FLASH
    const val DEFAULT_BACKUP = GEMINI_35_FLASH_LITE

    val choices = listOf(GEMINI_38_FLASH, GEMINI_35_FLASH_LITE, GEMINI_36_FLASH, GEMINI_31_FLASH_LITE)
}

/**
 * Streams Android UI actions directly from Google's Gemini API (`v1beta` `streamGenerateContent?alt=sse`),
 * feeding streamed text chunks into SpaceJump's existing [MoveStream] parser.
 *
 * Supports a [GeminiKeyPool] with automatic failover to the next key on HTTP 429 / quota exhaustion.
 */
class GeminiPlanner(
    private val modelId: String,
    private val keyPool: GeminiKeyPool,
    private val endpointBase: String = DEFAULT_ENDPOINT_BASE,
    private val http: OkHttpClient = defaultClient,
    private val note: (String) -> Unit = {},
    private val onMoveDispatcher: kotlinx.coroutines.CoroutineDispatcher = Dispatchers.Main,
) : Planner {
    override val name: String = modelId.removePrefix("models/")

    private var sendsImages = true

    private class Retryable(message: String) : Exception(message)
    private class RateLimited(message: String) : Exception(message)

    override suspend fun plan(request: PlanRequest, onMove: suspend (Move) -> Unit) {
        if (keyPool.isEmpty) throw PlannerException("Add at least one Gemini API key in Settings first.")
        var produced = false
        val counting: suspend (Move) -> Unit = { produced = true; onMove(it) }
        val triedKeys = mutableSetOf<String>()
        val maxAttempts = maxOf(3, keyPool.size + 1)
        var lastError: String? = null

        for (attempt in 1..maxAttempts) {
            val key = keyPool.nextKey(exclude = if (triedKeys.size < keyPool.size) triedKeys else emptySet())
                ?: throw PlannerException("No Gemini API key available.")
            try {
                attemptWithKey(key, request, counting)
                keyPool.markHealthy(key)
                return
            } catch (e: RateLimited) {
                keyPool.markRateLimited(key)
                triedKeys.add(key)
                lastError = e.message
                if (produced) throw PlannerException(e.message ?: "$name: rate limit reached")
                if (triedKeys.size < keyPool.size) {
                    note("$name: key rate-limited (429), switching to next Gemini API key")
                    continue
                }
                if (attempt == maxAttempts) {
                    throw PlannerException(
                        "$name: all ${keyPool.size} Gemini API key(s) hit rate limits (429). Wait a moment or add another project key."
                    )
                }
                delay(500L * attempt)
            } catch (e: Retryable) {
                lastError = e.message
                if (produced || attempt == maxAttempts) throw PlannerException(e.message ?: "$name failed")
                delay(400L * attempt)
            }
        }
        throw PlannerException(lastError ?: "$name failed")
    }

    private suspend fun attemptWithKey(
        apiKey: String,
        request: PlanRequest,
        onMove: suspend (Move) -> Unit,
    ) {
        val body = buildRequestBody(request, includeImage = sendsImages)
        val url = "$endpointBase/models/$name:streamGenerateContent?alt=sse"
        val call = http.newCall(
            Request.Builder()
                .url(url)
                .header("X-Goog-Api-Key", apiKey)
                .header("Accept", "text/event-stream")
                .post(body.toString().toRequestBody("application/json".toMediaType()))
                .build()
        )
        val cancelHook = currentCoroutineContext()[Job]?.invokeOnCompletion { call.cancel() }
        val stream = MoveStream()
        try {
            withContext(Dispatchers.IO) {
                call.execute().use { response ->
                    if (!response.isSuccessful) {
                        val why = sanitizeReason(response.body?.string(), apiKey)
                        val code = response.code
                        if (sendsImages && code == 400 && why.contains("image", ignoreCase = true)) {
                            sendsImages = false
                            throw Retryable("$name: doesn't accept screenshots, retrying with text only")
                        }
                        if (code == 429 || why.contains("RESOURCE_EXHAUSTED", ignoreCase = true)) {
                            throw RateLimited("$name: HTTP 429 quota/rate limit reached")
                        }
                        if (code == 401 || code == 403) {
                            throw PlannerException("$name: Gemini denied access (HTTP $code). Check your API key.")
                        }
                        if (code == 408 || code >= 500) {
                            throw Retryable("$name: HTTP $code $why".trim())
                        }
                        throw PlannerException("$name: HTTP $code $why".trim())
                    }
                    val source = response.body?.source() ?: throw PlannerException("$name: empty response")
                    while (true) {
                        val line = source.readUtf8Line() ?: break
                        if (!line.startsWith("data:")) continue
                        val data = line.substring(5).trim()
                        if (data.isEmpty() || data == "[DONE]") continue
                        val event = try {
                            JSONObject(data)
                        } catch (_: Exception) {
                            null
                        } ?: continue
                        event.optJSONObject("error")?.let { err ->
                            val errCode = err.optInt("code")
                            val errStatus = err.optString("status")
                            if (errCode == 429 || errStatus.equals("RESOURCE_EXHAUSTED", ignoreCase = true)) {
                                throw RateLimited("$name: quota/rate limit reached")
                            }
                            throw PlannerException("$name: ${sanitize(err.optString("message"), apiKey)}")
                        }
                        val chunkText = extractText(event)
                        if (chunkText.isEmpty()) continue
                        val moves = stream.push(chunkText)
                        if (moves.isNotEmpty()) {
                            withContext(onMoveDispatcher) { moves.forEach { onMove(it) } }
                        }
                    }
                }
            }
        } catch (e: CancellationException) {
            throw e
        } catch (e: PlannerException) {
            throw e
        } catch (e: RateLimited) {
            throw e
        } catch (e: Retryable) {
            throw e
        } catch (e: IOException) {
            throw Retryable("$name: ${e.message ?: "network error"}")
        } finally {
            cancelHook?.dispose()
        }
    }

    override suspend fun warm() {
        val key = keyPool.nextKey() ?: return
        try {
            withContext(Dispatchers.IO) {
                http.newCall(
                    Request.Builder()
                        .url("$endpointBase/models/$name")
                        .header("X-Goog-Api-Key", key)
                        .head()
                        .build()
                ).execute().close()
            }
        } catch (e: CancellationException) {
            throw e
        } catch (_: Exception) {
            // Only a head start: the first real request connects anyway.
        }
    }

    companion object {
        const val DEFAULT_ENDPOINT_BASE = "https://generativelanguage.googleapis.com/v1beta"

        private val defaultClient = OkHttpClient.Builder()
            .followRedirects(false)
            .followSslRedirects(false)
            .connectTimeout(10, TimeUnit.SECONDS)
            .readTimeout(25, TimeUnit.SECONDS)
            .build()

        internal fun buildRequestBody(request: PlanRequest, includeImage: Boolean): JSONObject {
            val parts = JSONArray().put(JSONObject().put("text", Brief.user(request)))
            if (includeImage) {
                request.screen.jpeg?.let { jpeg ->
                    parts.put(
                        JSONObject().put(
                            "inlineData",
                            JSONObject()
                                .put("mimeType", "image/jpeg")
                                .put("data", Base64.encodeToString(jpeg, Base64.NO_WRAP)),
                        )
                    )
                }
            }
            return JSONObject()
                .put(
                    "systemInstruction",
                    JSONObject().put("parts", JSONArray().put(JSONObject().put("text", Brief.system))),
                )
                .put("contents", JSONArray().put(JSONObject().put("role", "user").put("parts", parts)))
                .put(
                    "generationConfig",
                    JSONObject()
                        .put("temperature", 0)
                        .put("maxOutputTokens", 400),
                )
        }

        internal fun extractText(event: JSONObject): String {
            val candidates = event.optJSONArray("candidates") ?: return ""
            val content = candidates.optJSONObject(0)?.optJSONObject("content") ?: return ""
            val parts = content.optJSONArray("parts") ?: return ""
            val out = StringBuilder()
            for (i in 0 until parts.length()) {
                val part = parts.optJSONObject(i) ?: continue
                if (part.optBoolean("thought")) continue
                val text = part.optString("text")
                if (text.isNotEmpty()) out.append(text)
            }
            return out.toString()
        }

        private fun sanitize(text: String, secret: String): String =
            if (secret.isNotBlank()) text.replace(secret, "***").take(140) else text.take(140)

        private fun sanitizeReason(body: String?, secret: String): String {
            if (body.isNullOrBlank()) return ""
            val raw = try {
                JSONObject(body).optJSONObject("error")?.optString("message") ?: body.take(120)
            } catch (_: Exception) {
                body.take(120)
            }
            return sanitize(raw, secret)
        }
    }
}

/** Uses [main]; if it fails before producing any move, asks [backup] instead. */
class BackedUpPlanner(
    private val main: Planner,
    private val backup: Planner?,
    private val note: (String) -> Unit = {},
) : Planner {
    override val name: String get() = main.name

    override suspend fun warm() = main.warm()

    override suspend fun plan(request: PlanRequest, onMove: suspend (Move) -> Unit) {
        var produced = false
        try {
            main.plan(request) { produced = true; onMove(it) }
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            if (produced || backup == null) throw e
            note("Main model ${main.name} failed (${e.message?.substringAfter(": ")?.take(80)}), asking the backup ${backup.name}")
            backup.plan(request, onMove)
        }
    }
}
