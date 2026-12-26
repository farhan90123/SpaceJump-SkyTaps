package com.spacejump.app

import com.spacejump.app.data.GeminiKeyPool
import com.spacejump.app.model.GeminiPlanner
import com.spacejump.app.model.Move
import com.spacejump.app.model.PlanRequest
import com.spacejump.app.model.PlannerException
import com.spacejump.app.model.Screen
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.runBlocking
import okhttp3.Interceptor
import okhttp3.MediaType.Companion.toMediaType
import okhttp3.OkHttpClient
import okhttp3.Protocol
import okhttp3.Response
import okhttp3.ResponseBody.Companion.toResponseBody
import org.json.JSONObject
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertTrue
import org.junit.Test

class GeminiPlannerTest {

    @Test
    fun keyPoolParsesDeduplicatesAndSkipsRateLimitedKeys() {
        var now = 1_000L
        val pool = GeminiKeyPool(
            rawKeys = listOf("key-1\nkey-2, key-1 ;  key-3"),
            clock = { now },
            cooldownMs = 10_000L,
        )
        assertEquals(listOf("key-1", "key-2", "key-3"), pool.keys)
        assertEquals("key-1", pool.nextKey())
        assertEquals("key-2", pool.nextKey())
        assertEquals("key-3", pool.nextKey())

        pool.markRateLimited("key-1")
        // Next round-robin skips key-1 during cooldown
        assertEquals("key-2", pool.nextKey())
        assertEquals("key-3", pool.nextKey())

        // After cooldown expires, key-1 is eligible again
        now += 15_000L
        pool.markHealthy("key-1")
        val seen = (1..3).map { pool.nextKey() }.toSet()
        assertEquals(setOf("key-1", "key-2", "key-3"), seen)
    }

    @Test
    fun buildsGeminiRequestBodyWithSystemInstructionAndOptionalImage() {
        val screen = Screen(1080, 2400, emptyList(), "Home", "launcher", keyboard = false, jpeg = null, takenAt = 1L)
        val body = GeminiPlanner.buildRequestBody(PlanRequest("open calculator", false, emptyList(), screen), includeImage = false)
        assertTrue(body.getJSONObject("systemInstruction").getJSONArray("parts").getJSONObject(0).getString("text").isNotBlank())
        assertEquals("user", body.getJSONArray("contents").getJSONObject(0).getString("role"))
        assertEquals(1, body.getJSONArray("contents").getJSONObject(0).getJSONArray("parts").length())
    }

    @Test
    fun extractsTextAndSkipsThoughtParts() {
        val event = JSONObject(
            """{"candidates":[{"content":{"parts":[{"thought":true,"text":"internal"},{"text":"{\"do\":\"home\"}\n"}]}}]}"""
        )
        assertEquals("{\"do\":\"home\"}\n", GeminiPlanner.extractText(event))
    }

    @Test
    fun failsOverToNextKeyOnHttp429AndStreamsMoves() = runBlocking {
        val usedKeys = mutableListOf<String>()
        val client = OkHttpClient.Builder()
            .addInterceptor(Interceptor { chain ->
                val key = chain.request().header("X-Goog-Api-Key").orEmpty()
                usedKeys.add(key)
                if (key == "key-a") {
                    Response.Builder()
                        .request(chain.request())
                        .protocol(Protocol.HTTP_1_1)
                        .code(429)
                        .message("Too Many Requests")
                        .body("""{"error":{"code":429,"status":"RESOURCE_EXHAUSTED","message":"quota for key-a"}}"""
                            .toResponseBody("application/json".toMediaType()))
                        .build()
                } else {
                    val sse = "data: " + JSONObject()
                        .put("candidates", org.json.JSONArray().put(
                            JSONObject().put("content", JSONObject().put("parts",
                                org.json.JSONArray().put(JSONObject().put("text", "{\"do\":\"launch\",\"app\":\"Calculator\"}\n"))
                            ))
                        )) + "\n\n"
                    Response.Builder()
                        .request(chain.request())
                        .protocol(Protocol.HTTP_1_1)
                        .code(200)
                        .message("OK")
                        .body(sse.toResponseBody("text/event-stream".toMediaType()))
                        .build()
                }
            })
            .build()

        val notes = mutableListOf<String>()
        val moves = mutableListOf<Move>()
        val planner = GeminiPlanner(
            modelId = "gemini-3.8-flash",
            keyPool = GeminiKeyPool(listOf("key-a", "key-b")),
            http = client,
            note = { notes.add(it) },
            onMoveDispatcher = Dispatchers.Unconfined,
        )
        val screen = Screen(1080, 2400, emptyList(), "Home", "launcher", keyboard = false, jpeg = null, takenAt = 1L)
        planner.plan(PlanRequest("open calculator", false, emptyList(), screen)) { moves.add(it) }

        assertEquals(listOf("key-a", "key-b"), usedKeys)
        assertEquals(1, moves.size)
        assertTrue(moves[0] is Move.Launch)
        assertEquals("Calculator", (moves[0] as Move.Launch).app)
        assertTrue(notes.any { it.contains("switching to next Gemini API key") })
    }

    @Test
    fun errorMessageNeverLeaksApiKey() = runBlocking {
        val secret = "AIzaSecretLeakCheck123"
        val client = OkHttpClient.Builder()
            .addInterceptor(Interceptor { chain ->
                Response.Builder()
                    .request(chain.request())
                    .protocol(Protocol.HTTP_1_1)
                    .code(403)
                    .message("Forbidden")
                    .body("""{"error":{"code":403,"message":"invalid key $secret"}}"""
                        .toResponseBody("application/json".toMediaType()))
                    .build()
            })
            .build()
        val planner = GeminiPlanner(
            modelId = "gemini-3.8-flash",
            keyPool = GeminiKeyPool(listOf(secret)),
            http = client,
            onMoveDispatcher = Dispatchers.Unconfined,
        )
        val screen = Screen(1080, 2400, emptyList(), "Home", "launcher", keyboard = false, jpeg = null, takenAt = 1L)
        var msg = ""
        try {
            planner.plan(PlanRequest("home", false, emptyList(), screen)) {}
        } catch (e: PlannerException) {
            msg = e.message.orEmpty()
        }
        assertTrue(msg.contains("HTTP 403"))
        assertFalse(msg.contains(secret))
    }
}
