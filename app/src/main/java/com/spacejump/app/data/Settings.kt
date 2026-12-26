package com.spacejump.app.data

import android.content.Context
import android.security.keystore.KeyGenParameterSpec
import android.security.keystore.KeyProperties
import android.util.Base64
import com.spacejump.app.agent.SpeechLanguage
import com.spacejump.app.model.Models
import java.security.KeyStore
import javax.crypto.Cipher
import javax.crypto.KeyGenerator
import javax.crypto.SecretKey
import javax.crypto.spec.GCMParameterSpec

/** Gemini API keys, encrypted with a key that never leaves the phone's Android Keystore. */
class SecretStore(context: Context) {
    private val prefs = context.getSharedPreferences("secrets", Context.MODE_PRIVATE)

    private fun key(): SecretKey {
        val store = KeyStore.getInstance("AndroidKeyStore").apply { load(null) }
        (store.getKey(ALIAS, null) as? SecretKey)?.let { return it }
        val generator = KeyGenerator.getInstance(KeyProperties.KEY_ALGORITHM_AES, "AndroidKeyStore")
        generator.init(
            KeyGenParameterSpec.Builder(ALIAS, KeyProperties.PURPOSE_ENCRYPT or KeyProperties.PURPOSE_DECRYPT)
                .setBlockModes(KeyProperties.BLOCK_MODE_GCM)
                .setEncryptionPaddings(KeyProperties.ENCRYPTION_PADDING_NONE)
                .build()
        )
        return generator.generateKey()
    }

    /** All saved Gemini API keys (one or more, in order, deduplicated). */
    var geminiApiKeys: List<String>
        get() {
            val multi = readSecret(GEMINI_KEYS)
            if (multi.isNotBlank()) return GeminiKeyPool.parse(multi)
            val single = readSecret(GEMINI)
            return if (single.isNotBlank()) GeminiKeyPool.parse(single) else emptyList()
        }
        set(value) {
            val clean = value.flatMap { GeminiKeyPool.parse(it) }.distinct()
            writeSecret(GEMINI_KEYS, clean.joinToString("\n"))
            writeSecret(GEMINI, clean.firstOrNull().orEmpty())
        }

    var geminiApiKey: String
        get() = geminiApiKeys.firstOrNull().orEmpty()
        set(value) {
            geminiApiKeys = if (value.isBlank()) emptyList() else GeminiKeyPool.parse(value)
        }

    private fun readSecret(name: String): String {
        val stored = prefs.getString(name, null) ?: return ""
        return try {
            val bytes = Base64.decode(stored, Base64.NO_WRAP)
            val cipher = Cipher.getInstance(TRANSFORMATION)
            cipher.init(Cipher.DECRYPT_MODE, key(), GCMParameterSpec(128, bytes, 0, 12))
            String(cipher.doFinal(bytes, 12, bytes.size - 12), Charsets.UTF_8)
        } catch (e: Exception) {
            ""
        }
    }

    private fun writeSecret(name: String, value: String) {
        if (value.isBlank()) {
            prefs.edit().remove(name).apply()
            return
        }
        val cipher = Cipher.getInstance(TRANSFORMATION)
        cipher.init(Cipher.ENCRYPT_MODE, key())
        val sealed = cipher.iv + cipher.doFinal(value.trim().toByteArray(Charsets.UTF_8))
        prefs.edit().putString(name, Base64.encodeToString(sealed, Base64.NO_WRAP)).apply()
    }

    companion object {
        private const val ALIAS = "spacejump_secrets"
        private const val GEMINI = "gemini_api_key"
        private const val GEMINI_KEYS = "gemini_api_keys"
        private const val TRANSFORMATION = "AES/GCM/NoPadding"
    }
}

class AppSettings(context: Context) {
    private val prefs = context.getSharedPreferences("settings", Context.MODE_PRIVATE)

    var primaryModel: String
        get() = prefs.getString("model_main", Models.DEFAULT_MAIN) ?: Models.DEFAULT_MAIN
        set(value) = prefs.edit().putString("model_main", value.trim()).apply()

    var fallbackModel: String
        get() = prefs.getString("model_backup", Models.DEFAULT_BACKUP) ?: Models.DEFAULT_BACKUP
        set(value) = prefs.edit().putString("model_backup", value.trim()).apply()

    var language: String
        get() = prefs.getString("language", SpeechLanguage.AUTO) ?: SpeechLanguage.AUTO
        set(value) = prefs.edit().putString("language", value.trim()).apply()

    var voiceEngine: String
        get() = prefs.getString("voice_engine", com.spacejump.app.speech.VoiceEngine.AUTO)
            ?: com.spacejump.app.speech.VoiceEngine.AUTO
        set(value) = prefs.edit().putString("voice_engine", value.trim()).apply()
}
