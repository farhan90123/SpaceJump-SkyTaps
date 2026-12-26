package com.spacejump.app.speech

/**
 * Common interface for SpaceJump's voice listening engines so [com.spacejump.app.service.SpaceJumpService]
 * can switch between the SkyTaps-based Gemini Live listener and the existing Android/local speech
 * recognizer while guaranteeing exclusive microphone ownership.
 */
interface VoiceInput {
    /** App names and command words used to bias recognition when supported by the engine. */
    var bias: List<String>

    /** What SpaceJump itself is saying out loud right now, or null when quiet (used for echo suppression). */
    var speaking: String?

    /** Begin listening for speech. Safe to call once per session; ignored if already running. */
    fun start()

    /** Stop listening and immediately release microphone, network, and coroutine resources. */
    fun stop()
}
