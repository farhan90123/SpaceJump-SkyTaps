package com.spacejump.app.ui

import com.spacejump.app.agent.SpeechLanguage
import com.spacejump.app.model.Models
import com.spacejump.app.speech.VoiceEngine

object Names {
    private val models = linkedMapOf(
        Models.GEMINI_38_FLASH to "Gemini 3.8 Flash",
        Models.GEMINI_35_FLASH_LITE to "Gemini 3.5 Flash-Lite",
        Models.GEMINI_36_FLASH to "Gemini 3.6 Flash",
        Models.GEMINI_31_FLASH_LITE to "Gemini 3.1 Flash-Lite",
    )

    val modelIds: List<String> get() = models.keys.toList()

    fun model(id: String): String = when {
        id.isBlank() -> "None"
        else -> models[id] ?: id.substringAfter('/')
    }

    val languages = linkedMapOf(
        SpeechLanguage.AUTO to "Auto: English and Telugu",
        "en-IN" to "English (India)",
        "te-IN" to "Telugu",
        "en-US" to "English (US)",
        "hi-IN" to "Hindi",
        "ta-IN" to "Tamil",
        "kn-IN" to "Kannada",
        "" to "Phone default",
    )

    /** A second, smaller line under some choices in the language picker. */
    val languageNotes = mapOf(
        SpeechLanguage.AUTO to "Hears either one, or both mixed",
        "te-IN" to "English words mixed in are fine",
    )

    fun language(code: String): String = languages[code] ?: code

    val voiceEngines = linkedMapOf(
        VoiceEngine.AUTO to "Auto (Gemini Live if key saved)",
        VoiceEngine.GEMINI_LIVE to "Gemini Live (SkyTaps)",
        VoiceEngine.LOCAL_ANDROID to "Android / Local Speech",
    )

    val voiceEngineNotes = mapOf(
        VoiceEngine.AUTO to "Uses Gemini Live when a Gemini key is saved, otherwise Android Speech",
        VoiceEngine.GEMINI_LIVE to "Real-time Gemini Live WebSocket listening (requires Gemini API key)",
        VoiceEngine.LOCAL_ANDROID to "SpaceJump's built-in online and offline Android recognizer",
    )

    fun voiceEngine(code: String): String = voiceEngines[code] ?: voiceEngines.getValue(VoiceEngine.AUTO)
}
