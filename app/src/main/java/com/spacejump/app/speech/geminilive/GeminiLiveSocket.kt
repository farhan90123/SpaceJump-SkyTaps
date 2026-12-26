package com.spacejump.app.speech.geminilive

import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.delay
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.isActive
import kotlinx.coroutines.launch
import kotlinx.coroutines.withTimeoutOrNull
import okhttp3.OkHttpClient
import okhttp3.Request
import okhttp3.Response
import okhttp3.WebSocket
import okhttp3.WebSocketListener
import okio.ByteString
import org.json.JSONArray
import org.json.JSONException
import org.json.JSONObject
import java.util.Base64
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicReference

/**
 * Gemini Live WebSocket listening client adapted directly from SkyTaps' `GeminiLive.kt`.
 *
 * Uses the `v1beta` `BidiGenerateContent` WebSocket endpoint with `models/gemini-live-1`,
 * streaming 16 kHz mono PCM16 audio chunks and receiving `voiceActivity`,
 * `interimInputTranscription`, and `inputTranscription` events with context window compression,
 * in-memory session resumption, `goAway` draining, and bounded pre-setup retries.
 *
 * Deliberately configured **only for real-time listening/transcription**: SpaceJump's own
 * [com.spacejump.app.agent.Pilot] + OpenRouter planner remains the sole AI brain, tool executor,
 * and Android automation engine.
 *
 * Original SkyTaps code: Copyright (c) 2026 Skytaps contributors (MIT / AGPL-3.0-or-later).
 */
open class GeminiLiveSocket(
    private val apiKey: String,
    private val languageCode: String? = null,
    private val model: String = DEFAULT_MODEL,
    private val onFailureCode: (Int?) -> Unit = {},
) {
    /** User-facing error that does not leak API keys or raw server reasons. */
    class LiveException(message: String) : Exception(message)

    interface Events {
        fun ready() {}
        fun reconnecting() {}
        fun resumed() {}
        fun speechStarted() {}
        fun speechEnded() {}
        fun heard(text: String, final: Boolean)
        fun interrupt() {}
        fun note(message: String) {}
    }

    open suspend fun run(audio: Flow<ByteArray>, events: Events) =
        stream(client, audio, events)

    internal suspend fun stream(
        factory: WebSocket.Factory,
        audio: Flow<ByteArray>,
        events: Events,
    ) {
        currentCoroutineContext().ensureActive()
        if (apiKey.isBlank() || apiKey.any { it !in '!'..'~' }) {
            throw LiveException(KEY_ERROR)
        }
        try {
            val request = Request.Builder()
                .url(ENDPOINT)
                .header("X-Goog-Api-Key", apiKey)
                .build()
            coroutineScope {
                var connection = connect(factory, request)
                val active = AtomicReference<WebSocket?>(connection.first)
                try {
                    events.ready()
                    ensureActive()
                    launch(Dispatchers.IO) {
                        audio.collect { bytes ->
                            ensureActive()
                            val socket = active.get() ?: return@collect
                            if (bytes.isEmpty()) return@collect
                            if (bytes.size > 32_000 || bytes.size % 2 != 0) {
                                throw LiveException("Invalid microphone audio.")
                            }
                            val data = Base64.getEncoder().encodeToString(bytes)
                            socket.write("""{"realtimeInput":{"audio":{"mimeType":"audio/pcm;rate=16000","data":"$data"}}}""")
                        }
                        active.get()?.write("""{"realtimeInput":{"audioStreamEnd":true}}""")
                    }
                    var lastResume = 0L
                    while (isActive) {
                        val (socket, listener) = connection
                        var handle: String? = null
                        try {
                            coroutineScope {
                                val session = Session(this, events)
                                var draining = false
                                try {
                                    while (isActive) {
                                        val packet = listener.receive()
                                        packet.optJSONObject("sessionResumptionUpdate")?.let { update ->
                                            handle = update.optString("newHandle").takeIf {
                                                update.optBoolean("resumable") && it.isNotBlank() && it != "null"
                                            }
                                        }
                                        if (packet.has("goAway")) draining = true
                                        session.accept(packet)
                                        if (draining && handle != null && !session.busy) break
                                    }
                                } finally {
                                    active.set(null)
                                    session.cancel()
                                }
                            }
                        } catch (failure: LiveException) {
                            if (handle == null || listener.status !in recoverable) {
                                throw failure
                            }
                        }
                        ensureActive()
                        val token = handle ?: throw LiveException(CONNECTION_ERROR)
                        val now = System.nanoTime()
                        if (lastResume != 0L && now - lastResume < 15_000_000_000L) {
                            throw LiveException(CONNECTION_ERROR)
                        }
                        lastResume = now
                        events.reconnecting()
                        listener.dispose(socket)
                        // The capture coroutine keeps draining so old audio is never replayed.
                        connection = connect(factory, request, token)
                        active.set(connection.first)
                        events.resumed()
                    }
                } finally {
                    active.set(null)
                    connection.second.dispose(connection.first)
                }
            }
        } catch (e: CancellationException) {
            throw e
        } catch (e: LiveException) {
            throw e
        } catch (_: Exception) {
            throw LiveException(CONNECTION_ERROR)
        }
    }

    // Only retry a transient server failure before setupComplete. Never replay audio after connect.
    private suspend fun connect(
        factory: WebSocket.Factory,
        request: Request,
        handle: String? = null,
    ): Pair<WebSocket, Listener> {
        for (attempt in 0..(if (handle == null) 1 else 0)) {
            val listener = Listener(model, languageCode, onFailureCode, handle)
            val socket = factory.newWebSocket(request, listener)
            var ready = false
            try {
                val first = withTimeoutOrNull(12_000) { listener.receive() }
                    ?: throw LiveException("Gemini Live timed out. Check your connection and try again.")
                if (first.optJSONObject("setupComplete") == null) throw LiveException(CONNECTION_ERROR)
                currentCoroutineContext().ensureActive()
                ready = true
                return socket to listener
            } catch (error: LiveException) {
                if (listener.status !in recoverable || listener.status == 1006 || attempt > 0 || handle != null) {
                    throw error
                }
            } finally {
                if (!ready) listener.dispose(socket)
            }
            delay(1_000)
        }
        throw LiveException("Gemini Live is unavailable. Try again later or switch to Android Speech.")
    }

    private class Session(
        val scope: CoroutineScope,
        val events: Events,
    ) {
        private var input = ""
        private var speaking = false
        private var finish: Job? = null
        val busy: Boolean get() = speaking || input.isNotBlank()

        fun cancel() {
            finish?.cancel()
            finish = null
        }

        fun accept(message: JSONObject) {
            scope.ensureActive()
            when (message.optJSONObject("voiceActivity")?.optString("type")) {
                "ACTIVITY_START" -> {
                    speaking = true
                    finish?.cancel()
                    finish = null
                    events.speechStarted()
                }
                "ACTIVITY_END" -> {
                    speaking = false
                    finishInput()
                    events.speechEnded()
                }
            }
            message.optJSONObject("serverContent")?.let { content ->
                val interrupted = content.optBoolean("interrupted")
                if (interrupted) {
                    cancel()
                    input = ""
                    speaking = false
                    events.interrupt()
                }
                content.optJSONObject("interimInputTranscription")?.let { interim ->
                    val partial = (input + interim.optString("text")).takeLast(MAX_TEXT)
                    if (partial.isNotBlank()) events.heard(partial, false)
                }
                content.optJSONObject("inputTranscription")?.let { chunk ->
                    input = (input + chunk.optString("text")).takeLast(MAX_TEXT)
                    if (chunk.optBoolean("finished")) {
                        speaking = false
                        finishInput()
                        events.speechEnded()
                    } else if (input.isNotBlank()) {
                        events.heard(input, false)
                        // Transcription can arrive after VAD or without an explicit end signal.
                        // Emit final after 650 ms of quiet so commands execute promptly (matching SkyTaps).
                        if (!speaking) {
                            finish?.cancel()
                            finish = scope.launch {
                                delay(QUIET_END_MS)
                                finish = null
                                finishInput()
                                events.speechEnded()
                            }
                        }
                    }
                }
                if (!interrupted && !speaking && (
                        content.has("modelTurn") ||
                            content.has("outputTranscription") ||
                            content.optBoolean("turnComplete") ||
                            content.optBoolean("generationComplete") ||
                            content.optBoolean("waitingForInput")
                        )
                ) {
                    finishInput()
                }
            }
        }

        private fun finishInput() {
            finish?.cancel()
            finish = null
            val text = input.trim()
            input = ""
            if (text.isNotBlank()) events.heard(text, true)
        }
    }

    private class Listener(
        private val model: String,
        private val languageCode: String?,
        private val onFailureCode: (Int?) -> Unit,
        private val handle: String?,
    ) : WebSocketListener() {
        val messages = Channel<JSONObject>(32)

        @Volatile
        private var disposed = false

        @Volatile
        var status: Int? = null
            private set

        @Volatile
        private var failure: LiveException? = null

        fun dispose(socket: WebSocket) {
            if (disposed) return
            disposed = true
            messages.cancel()
            socket.cancel()
        }

        suspend fun receive(): JSONObject = messages.receive().also {
            // Never deliver queued messages from a disconnected session.
            failure?.let { throw it }
        }

        override fun onOpen(webSocket: WebSocket, response: Response) {
            if (!webSocket.send(buildSetup(model, languageCode, handle))) fail()
        }

        override fun onMessage(webSocket: WebSocket, bytes: ByteString) {
            if (bytes.size > MAX_MESSAGE) fail() else onMessage(webSocket, bytes.utf8())
        }

        override fun onMessage(webSocket: WebSocket, text: String) {
            if (text.length > MAX_MESSAGE) return fail()
            val message = try {
                JSONObject(text)
            } catch (_: JSONException) {
                return fail()
            }
            when {
                message.has("error") -> {
                    val error = message.optJSONObject("error") ?: message
                    fail(
                        error.optInt("code"),
                        error.optString("code") + " " + error.optString("status") + " " + error.optString("message"),
                    )
                }
                messages.trySend(message).isFailure -> fail()
            }
        }

        override fun onClosing(webSocket: WebSocket, code: Int, reason: String) = fail(code, reason)
        override fun onClosed(webSocket: WebSocket, code: Int, reason: String) = fail(code, reason)
        override fun onFailure(webSocket: WebSocket, t: Throwable, response: Response?) =
            fail(response?.code ?: 1006)

        private fun fail(code: Int? = null, reason: String = "") {
            if (failure != null || disposed) return
            // Never print a provider reason. It may contain account, key or input details.
            status = if (code in setOf(1011, 429, 0, null) && exhausted.containsMatchIn(reason)) 429 else code
            onFailureCode(status)
            val notice = LiveException(
                when (status) {
                    401, 403 -> KEY_ERROR
                    429 -> "Gemini Live usage limit reached. Check the project quota in AI Studio before retrying."
                    499, 1000 -> "Gemini Live session ended."
                    1011 -> "Gemini Live is unavailable. Check quota in AI Studio or try again later."
                    1007 -> "Gemini rejected the session settings. Check your model access in AI Studio."
                    else -> CONNECTION_ERROR
                },
            )
            failure = notice
            messages.close(notice)
        }
    }

    companion object {
        const val DEFAULT_MODEL = "models/gemini-live-1"
        const val ENDPOINT = "wss://generativelanguage.googleapis.com/ws/" +
            "google.ai.generativelanguage.v1beta.GenerativeService.BidiGenerateContent"
        internal const val QUIET_END_MS = 650L
        private const val KEY_ERROR = "Check your Gemini API key and access to Gemini Live."
        private const val CONNECTION_ERROR = "Gemini Live disconnected. Try again."
        private const val MAX_MESSAGE = 256 * 1024
        private const val MAX_TEXT = 16_384
        private const val LISTEN_ONLY_INSTRUCTION =
            "You are a passive speech transcription listener for an Android assistant. " +
                "Another agent executes all user requests. Do not reply aloud, do not give instructions, " +
                "and do not answer questions; simply listen silently."

        private val recoverable = setOf(1006, 1011, 500, 502, 503, 504)
        private val exhausted = Regex("429|resource.exhausted|rate.limit|too.many.requests|quota", RegexOption.IGNORE_CASE)

        private val client = OkHttpClient.Builder()
            .followRedirects(false)
            .followSslRedirects(false)
            .pingInterval(15, TimeUnit.SECONDS)
            .build()

        internal fun buildSetup(
            model: String = DEFAULT_MODEL,
            languageCode: String? = null,
            handle: String? = null,
        ): String = JSONObject().put("setup", JSONObject().apply {
            put("model", model)
            put("generationConfig", JSONObject().apply {
                put("responseModalities", JSONArray().put("AUDIO"))
                if (!languageCode.isNullOrBlank()) {
                    put("speechConfig", JSONObject().put("languageCode", languageCode))
                }
            })
            put("contextWindowCompression", JSONObject().put("slidingWindow", JSONObject()))
            put("sessionResumption", JSONObject().apply { if (handle != null) put("handle", handle) })
            put("inputAudioTranscription", JSONObject())
            put("systemInstruction", JSONObject().put("parts", JSONArray().put(JSONObject().put("text", LISTEN_ONLY_INSTRUCTION))))
        }).toString()

        private fun WebSocket.write(frame: String) {
            if (queueSize() + frame.length > 1024 * 1024 || !send(frame)) {
                throw LiveException("Gemini Live couldn't keep up. Check your connection and try again.")
            }
        }
    }
}
