package com.spacejump.app.speech.geminilive

import android.os.SystemClock
import com.spacejump.app.agent.Echo
import com.spacejump.app.agent.SpeechLanguage
import com.spacejump.app.agent.Words
import com.spacejump.app.speech.VoiceInput
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.channels.BufferOverflow
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.buffer
import kotlinx.coroutines.flow.produceIn
import kotlinx.coroutines.flow.receiveAsFlow
import kotlinx.coroutines.launch

/**
 * Adapter connecting SkyTaps' Gemini Live listening system ([GeminiMicCapture] + [GeminiLiveSocket])
 * directly to SpaceJump's existing [com.spacejump.app.agent.Pilot] voice callbacks.
 *
 * Guarantees:
 * - Partial transcripts call [onPartial] only and never trigger final task execution.
 * - Final transcripts are deduplicated inside a short window so duplicate events never repeat actions.
 * - SpaceJump's own TTS voice ([speaking]) is filtered using SpaceJump's [Echo] matcher;
 *   user speech that is not echo triggers [onBargeIn] and interrupts playback.
 * - Callbacks are dispatched on [Dispatchers.Main.immediate] (matching [com.spacejump.app.speech.SpeechListener]).
 * - After [stop], no further callbacks are delivered and microphone + socket resources are released.
 */
class GeminiLiveListener(
    private val apiKey: String,
    private val language: String,
    private val onPartial: (String) -> Unit,
    private val onFinal: (String, List<String>) -> Unit,
    private val onProblem: (String) -> Unit,
    private val onVoice: () -> Unit = {},
    private val onSpeechEnd: () -> Unit = {},
    private val onNote: (String) -> Unit = {},
    private val onBargeIn: () -> Unit = {},
    private val clock: () -> Long = { SystemClock.elapsedRealtime() },
    private val micSource: (onNote: (String) -> Unit) -> Flow<ByteArray> = { note -> GeminiMicCapture.capture(onNote = note) },
    private val socketFactory: (String, String?, (Int?) -> Unit) -> GeminiLiveSocket = { key, lang, onCode ->
        GeminiLiveSocket(apiKey = key, languageCode = lang, onFailureCode = onCode)
    },
    private val parentScope: CoroutineScope? = null,
    private val dispatcher: kotlinx.coroutines.CoroutineDispatcher = Dispatchers.Main.immediate,
) : VoiceInput {

    override var bias: List<String> = emptyList()

    private var recentSpeech: String? = null
    private var recentUntil = 0L

    override var speaking: String? = null
        set(value) {
            if (field != null && field != value) {
                recentSpeech = field
                recentUntil = clock() + ECHO_TAIL_MS
            }
            field = value
        }

    private var scope: CoroutineScope? = null
    private var ownScope = false
    private var job: Job? = null
    @Volatile private var running = false
    private var lastVoiceAt = 0L
    private var lastFinalText = ""
    private var lastFinalAt = 0L

    override fun start() {
        if (running) return
        running = true
        lastFinalText = ""
        lastFinalAt = 0L
        val activeScope = parentScope ?: CoroutineScope(SupervisorJob() + dispatcher).also {
            ownScope = true
        }
        scope = activeScope
        val langCode = when {
            language == SpeechLanguage.AUTO -> null // Let Gemini Live auto-detect English, Telugu & mixed speech
            language.isBlank() -> null
            else -> language
        }
        val socket = socketFactory(apiKey, langCode) { code ->
            if (running) onNote("Gemini Live connection closed ${code ?: "transport"}")
        }
        job = activeScope.launch(dispatcher) {
            try {
                coroutineScope {
                    val audio = micSource { note ->
                        if (running) activeScope.launch(dispatcher) { onNote(note) }
                    }.buffer(100, BufferOverflow.DROP_OLDEST).produceIn(this)
                    try {
                        socket.run(audio.receiveAsFlow(), eventAdapter())
                    } finally {
                        audio.cancel()
                    }
                }
            } catch (e: CancellationException) {
                throw e
            } catch (e: GeminiLiveSocket.LiveException) {
                if (running) onProblem(e.message ?: "Gemini Live disconnected.")
            } catch (e: Exception) {
                if (running) onProblem(e.message ?: "Gemini Live listening stopped.")
            } finally {
                running = false
            }
        }
    }

    override fun stop() {
        running = false
        job?.cancel()
        job = null
        if (ownScope) {
            scope?.let { (it.coroutineContext[Job])?.cancel() }
        }
        scope = null
        ownScope = false
    }

    /** Visible for unit tests: converts raw Gemini Live events to SpaceJump callbacks. */
    internal fun eventAdapter(): GeminiLiveSocket.Events = object : GeminiLiveSocket.Events {
        override fun ready() {
            if (!running) return
            onNote("Gemini Live listening ready (${GeminiLiveSocket.DEFAULT_MODEL})")
        }

        override fun reconnecting() {
            if (!running) return
            onNote("Gemini Live reconnecting…")
        }

        override fun resumed() {
            if (!running) return
            onNote("Gemini Live session resumed")
        }

        override fun speechStarted() {
            if (!running || speaking != null) return
            val now = clock()
            if (now - lastVoiceAt < VOICE_EVERY_MS) return
            lastVoiceAt = now
            onVoice()
        }

        override fun speechEnded() {
            if (!running) return
            onSpeechEnd()
        }

        override fun interrupt() {
            if (!running) return
            onSpeechEnd()
        }

        override fun note(message: String) {
            if (!running) return
            onNote(message)
        }

        override fun heard(text: String, final: Boolean) {
            if (!running) return
            val clean = text.trim()
            if (clean.isEmpty()) return
            if (isOwnVoice(clean)) {
                if (final) onNote("Ignored while speaking: $clean")
                return
            }
            if (!final) {
                onPartial(clean)
                return
            }
            val now = clock()
            if (lastFinalText.isNotEmpty() && now - lastFinalAt < DEDUP_WINDOW_MS && Words.same(clean, lastFinalText)) {
                onNote("Ignored duplicate transcript: $clean")
                return
            }
            lastFinalText = clean
            lastFinalAt = now
            onFinal(clean, emptyList())
        }
    }

    private fun isOwnVoice(text: String): Boolean {
        if (clock() < recentUntil && Echo.isDelayedEcho(text, recentSpeech.orEmpty())) return true
        val now = speaking ?: return false
        if (Echo.isEcho(text, now)) return true
        speaking = null
        onBargeIn()
        return false
    }

    companion object {
        private const val ECHO_TAIL_MS = 1200L
        private const val VOICE_EVERY_MS = 700L
        private const val DEDUP_WINDOW_MS = 1500L
    }
}
