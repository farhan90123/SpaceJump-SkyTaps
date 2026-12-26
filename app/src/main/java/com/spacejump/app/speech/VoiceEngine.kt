package com.spacejump.app.speech

/**
 * Selects which listening backend SpaceJump uses for speech recognition.
 * Both backends remain available; SpaceJump's AI agent (OpenRouter + Pilot) is unchanged.
 */
object VoiceEngine {
    /** Uses SkyTaps' Gemini Live listener when a Gemini API key is saved, otherwise Android Speech. */
    const val AUTO = "auto"

    /** Real-time Gemini Live WebSocket listening adapted from SkyTaps. */
    const val GEMINI_LIVE = "gemini_live"

    /** SpaceJump's existing Android SpeechRecognizer (online + on-device offline pack). */
    const val LOCAL_ANDROID = "local_android"

    /** Resolves which concrete engine should run given the saved preference and whether a Gemini key exists. */
    fun resolve(setting: String, hasGeminiKey: Boolean): String = when (setting) {
        GEMINI_LIVE -> if (hasGeminiKey) GEMINI_LIVE else LOCAL_ANDROID
        LOCAL_ANDROID -> LOCAL_ANDROID
        else -> if (hasGeminiKey) GEMINI_LIVE else LOCAL_ANDROID
    }
}
