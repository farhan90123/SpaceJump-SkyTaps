package com.spacejump.app.speech.geminilive

import android.annotation.SuppressLint
import android.media.AudioFormat
import android.media.AudioRecord
import android.media.MediaRecorder
import android.media.audiofx.AcousticEchoCanceler
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.buffer
import kotlinx.coroutines.flow.flow
import kotlinx.coroutines.flow.flowOn
import kotlinx.coroutines.isActive

/**
 * Real-time microphone capture pipeline adapted from SkyTaps' `ListeningService.microphone()`.
 *
 * Captures 16 kHz mono 16-bit PCM in 30 ms chunks (960 bytes) using
 * [MediaRecorder.AudioSource.VOICE_COMMUNICATION] with optional hardware [AcousticEchoCanceler]
 * for barge-in and low-latency Gemini Live streaming.
 *
 * Original SkyTaps code: Copyright (c) 2026 Skytaps contributors (MIT / AGPL-3.0-or-later).
 */
object GeminiMicCapture {
    const val SAMPLE_RATE = 16_000
    const val CHUNK_MS = 30
    const val CHUNK_BYTES = SAMPLE_RATE * 2 * CHUNK_MS / 1000 // 960 bytes of PCM16 mono

    @SuppressLint("MissingPermission")
    fun capture(
        rate: Int = SAMPLE_RATE,
        onNote: (String) -> Unit = {},
    ): Flow<ByteArray> = flow {
        val channel = AudioFormat.CHANNEL_IN_MONO
        val encoding = AudioFormat.ENCODING_PCM_16BIT
        val minimum = AudioRecord.getMinBufferSize(rate, channel, encoding)
        if (minimum <= 0) throw IllegalStateException("The microphone is unavailable.")
        val recorder = AudioRecord(
            MediaRecorder.AudioSource.VOICE_COMMUNICATION,
            rate,
            channel,
            encoding,
            maxOf(minimum * 2, rate),
        )
        var echo: AcousticEchoCanceler? = null
        try {
            if (AcousticEchoCanceler.isAvailable()) {
                echo = runCatching { AcousticEchoCanceler.create(recorder.audioSessionId) }.getOrNull()
                try {
                    echo?.enabled = true
                    if (echo?.enabled == true) {
                        onNote("Gemini Live mic: hardware echo canceler enabled")
                    }
                } catch (_: RuntimeException) {
                    // Some vendor audio paths already apply a fixed echo canceller.
                }
            }
            recorder.startRecording()
            if (recorder.recordingState != AudioRecord.RECORDSTATE_RECORDING) {
                throw IllegalStateException("Couldn't start the microphone.")
            }
            val data = ByteArray(rate * 2 * CHUNK_MS / 1000)
            while (currentCoroutineContext().isActive) {
                val n = recorder.read(data, 0, data.size)
                if (n <= 0) throw IllegalStateException("Microphone disconnected.")
                emit(data.copyOf(n))
            }
        } finally {
            try {
                if (recorder.recordingState == AudioRecord.RECORDSTATE_RECORDING) {
                    runCatching { recorder.stop() }
                }
            } finally {
                runCatching { echo?.release() }
                runCatching { recorder.release() }
            }
        }
    }.flowOn(Dispatchers.IO).buffer(0)
}
