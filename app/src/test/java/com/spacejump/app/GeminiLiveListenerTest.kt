package com.spacejump.app

import com.spacejump.app.agent.Echo
import com.spacejump.app.speech.VoiceEngine
import com.spacejump.app.speech.geminilive.GeminiLiveListener
import com.spacejump.app.speech.geminilive.GeminiLiveSocket
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.emptyFlow
import kotlinx.coroutines.flow.flow
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import okhttp3.Protocol
import okhttp3.Request
import okhttp3.Response
import okhttp3.WebSocket
import okhttp3.WebSocketListener
import okio.ByteString
import org.json.JSONObject
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertTrue
import org.junit.Test

@OptIn(ExperimentalCoroutinesApi::class)
class GeminiLiveListenerTest {

    @Test
    fun voiceEngineResolutionPreservesLocalFallback() {
        assertEquals(VoiceEngine.GEMINI_LIVE, VoiceEngine.resolve(VoiceEngine.AUTO, hasGeminiKey = true))
        assertEquals(VoiceEngine.LOCAL_ANDROID, VoiceEngine.resolve(VoiceEngine.AUTO, hasGeminiKey = false))
        assertEquals(VoiceEngine.GEMINI_LIVE, VoiceEngine.resolve(VoiceEngine.GEMINI_LIVE, hasGeminiKey = true))
        assertEquals(VoiceEngine.LOCAL_ANDROID, VoiceEngine.resolve(VoiceEngine.GEMINI_LIVE, hasGeminiKey = false))
        assertEquals(VoiceEngine.LOCAL_ANDROID, VoiceEngine.resolve(VoiceEngine.LOCAL_ANDROID, hasGeminiKey = true))
        assertEquals(VoiceEngine.LOCAL_ANDROID, VoiceEngine.resolve(VoiceEngine.LOCAL_ANDROID, hasGeminiKey = false))
    }

    @Test
    fun setupMessageUsesVerifiedGeminiLiveModelAndTranscriptionConfig() {
        val json = JSONObject(GeminiLiveSocket.buildSetup(languageCode = "en-IN"))
        val setup = json.getJSONObject("setup")
        assertEquals("models/gemini-live-1", setup.getString("model"))
        assertTrue(setup.has("inputAudioTranscription"))
        assertTrue(setup.getJSONObject("contextWindowCompression").has("slidingWindow"))
        assertTrue(setup.has("sessionResumption"))
        assertFalse(setup.getJSONObject("sessionResumption").has("handle"))
        assertEquals("en-IN", setup.getJSONObject("generationConfig").getJSONObject("speechConfig").getString("languageCode"))
        assertFalse(setup.has("tools"))
    }

    @Test
    fun setupMessageIncludesResumeHandleWhenReconnecting() {
        val json = JSONObject(GeminiLiveSocket.buildSetup(handle = "resume-123"))
        val setup = json.getJSONObject("setup")
        assertEquals("resume-123", setup.getJSONObject("sessionResumption").getString("handle"))
        assertFalse(setup.getJSONObject("generationConfig").has("speechConfig"))
    }

    @Test
    fun streamsAudioAndDeliversPartialAndFinalTranscripts() = runBlocking {
        val fakeSocket = FakeSocket()
        val heard = Channel<Pair<String, Boolean>>(Channel.UNLIMITED)
        val voiceStarts = mutableListOf<Unit>()
        val voiceEnds = mutableListOf<Unit>()
        val ready = Channel<Unit>(1)

        val pcm: Flow<ByteArray> = flow {
            ready.receive()
            emit(byteArrayOf(0, 1, -2, -1))
        }
        val live = GeminiLiveSocket("test-gemini-key", languageCode = "en-IN")
        val job = launch {
            live.stream(
                factory = WebSocket.Factory { req, listener -> fakeSocket.attach(req, listener) },
                audio = pcm,
                events = object : GeminiLiveSocket.Events {
                    override fun ready() {
                        ready.trySend(Unit)
                    }
                    override fun speechStarted() { voiceStarts.add(Unit) }
                    override fun speechEnded() { voiceEnds.add(Unit) }
                    override fun heard(text: String, final: Boolean) { heard.trySend(text to final) }
                },
            )
        }

        withTimeout(5_000) {
            val setup = JSONObject(fakeSocket.sent.receive()).getJSONObject("setup")
            assertEquals("test-gemini-key", fakeSocket.request.header("X-Goog-Api-Key"))
            assertEquals("models/gemini-live-1", setup.getString("model"))
            assertFalse(setup.toString().contains("test-gemini-key"))

            fakeSocket.receive("""{"setupComplete":{}}""")
            val audioFrame = JSONObject(fakeSocket.sent.receive()).getJSONObject("realtimeInput").getJSONObject("audio")
            assertEquals("audio/pcm;rate=16000", audioFrame.getString("mimeType"))
            assertEquals("AAH+/w==", audioFrame.getString("data"))

            fakeSocket.receive("""{"voiceActivity":{"type":"ACTIVITY_START"}}""")
            fakeSocket.receive("""{"serverContent":{"interimInputTranscription":{"text":"open"}}}""")
            fakeSocket.receive("""{"serverContent":{"inputTranscription":{"text":"open youtube"}}}""")
            fakeSocket.receive("""{"voiceActivity":{"type":"ACTIVITY_END"}}""")

            assertEquals("open" to false, heard.receive())
            assertEquals("open youtube" to false, heard.receive())
            assertEquals("open youtube" to true, heard.receive())
            assertEquals(1, voiceStarts.size)
            assertEquals(1, voiceEnds.size)

            job.cancel()
            job.join()
        }
    }

    @Test
    fun emitsFinalAfterQuietGapWithoutExplicitActivityEnd() = runBlocking {
        val fakeSocket = FakeSocket()
        val heard = Channel<Pair<String, Boolean>>(Channel.UNLIMITED)
        val live = GeminiLiveSocket("test-key")
        val job = launch {
            live.stream(
                factory = WebSocket.Factory { req, listener -> fakeSocket.attach(req, listener) },
                audio = emptyFlow(),
                events = object : GeminiLiveSocket.Events {
                    override fun heard(text: String, final: Boolean) { heard.trySend(text to final) }
                },
            )
        }
        withTimeout(5_000) {
            fakeSocket.sent.receive()
            fakeSocket.receive("""{"setupComplete":{}}""")
            fakeSocket.receive("""{"serverContent":{"inputTranscription":{"text":"go home"}}}""")
            assertEquals("go home" to false, heard.receive())
            assertEquals("go home" to true, heard.receive())
            job.cancel()
            job.join()
        }
    }

    @Test
    fun mapsQuotaAndAuthErrorsWithoutLeakingSecrets() = runBlocking {
        val fakeSocket = FakeSocket()
        var failureCode: Int? = null
        val live = GeminiLiveSocket("secret-key-xyz", onFailureCode = { failureCode = it })
        var caught: GeminiLiveSocket.LiveException? = null
        try {
            live.stream(
                factory = WebSocket.Factory { req, listener ->
                    val ws = fakeSocket.attach(req, listener)
                    listener.onMessage(ws, """{"error":{"code":1011,"status":"RESOURCE_EXHAUSTED","message":"quota for secret-key-xyz"}}""")
                    ws
                },
                audio = emptyFlow(),
                events = object : GeminiLiveSocket.Events {
                    override fun heard(text: String, final: Boolean) = Unit
                },
            )
        } catch (e: GeminiLiveSocket.LiveException) {
            caught = e
        }
        assertEquals(429, failureCode)
        assertTrue(caught != null)
        assertFalse(caught!!.message!!.contains("secret-key-xyz"))
        assertTrue(caught.message!!.contains("usage limit"))
    }

    @Test
    fun adapterDeduplicatesFinalTranscriptsAndFiltersEcho() = runBlocking {
        var now = 1_000L
        val partials = mutableListOf<String>()
        val finals = mutableListOf<String>()
        var bargeIns = 0

        val adapter = GeminiLiveListener(
            apiKey = "test-key",
            language = "auto",
            onPartial = { partials.add(it) },
            onFinal = { text, _ -> finals.add(text) },
            onProblem = {},
            onBargeIn = { bargeIns++ },
            clock = { now },
            micSource = { emptyFlow() },
            socketFactory = { _, _, _ ->
                object : GeminiLiveSocket("test-key") {
                    override suspend fun run(audio: Flow<ByteArray>, events: Events) {
                        events.ready()
                        kotlinx.coroutines.awaitCancellation()
                    }
                }
            },
            parentScope = this,
            dispatcher = kotlinx.coroutines.Dispatchers.Unconfined,
        )
        adapter.start()
        val events = adapter.eventAdapter()

        // Partial must never trigger final
        events.heard("open maps", final = false)
        assertEquals(listOf("open maps"), partials)
        assertTrue(finals.isEmpty())

        // Final triggers once; duplicate within 1.5s is suppressed
        events.heard("open maps", final = true)
        now += 500L
        events.heard("Open Maps.", final = true)
        assertEquals(listOf("open maps"), finals)

        // Same command after dedup window is allowed
        now += 2_000L
        events.heard("open maps", final = true)
        assertEquals(2, finals.size)

        // Echo of SpaceJump's own TTS is ignored
        adapter.speaking = "Opening calculator now"
        assertTrue(Echo.isEcho("opening calculator", "Opening calculator now"))
        events.heard("opening calculator", final = true)
        assertEquals(2, finals.size)
        assertEquals(0, bargeIns)

        // Non-echo while speaking triggers barge-in and delivers command
        events.heard("stop cancel", final = true)
        assertEquals(1, bargeIns)
        assertEquals("stop cancel", finals.last())

        // After stop(), no further callbacks are delivered
        adapter.stop()
        events.heard("go home", final = true)
        assertEquals(3, finals.size)
    }

    private class FakeSocket : WebSocket {
        lateinit var request: Request
        lateinit var listener: WebSocketListener
        val sent = Channel<String>(Channel.UNLIMITED)
        var cancelled = false

        fun attach(req: Request, l: WebSocketListener): WebSocket {
            request = req
            listener = l
            val response = Response.Builder()
                .request(req)
                .protocol(Protocol.HTTP_1_1)
                .code(101)
                .message("Switching Protocols")
                .build()
            l.onOpen(this, response)
            return this
        }

        fun receive(text: String) {
            listener.onMessage(this, text)
        }

        override fun request(): Request = request
        override fun queueSize(): Long = 0
        override fun send(text: String): Boolean = sent.trySend(text).isSuccess
        override fun send(bytes: ByteString): Boolean = send(bytes.utf8())
        override fun close(code: Int, reason: String?): Boolean = true
        override fun cancel() { cancelled = true }
    }
}
