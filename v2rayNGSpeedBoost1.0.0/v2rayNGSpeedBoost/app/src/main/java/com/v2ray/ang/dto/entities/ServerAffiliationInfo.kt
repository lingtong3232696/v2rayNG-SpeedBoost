package com.v2ray.ang.dto.entities

import java.util.Locale

private const val BITS_PER_BYTE = 8.0
private const val KIB_PER_MIB = 1024.0

data class ServerAffiliationInfo(
    var testDelayMillis: Long = 0L,
    // Download speed in Kbps (kilobits per second). 0 = not tested, -1 = failed.
    var downloadSpeedKbps: Long = 0L,
    var lastSpeedTestTime: Long = 0L
) {
    fun getTestDelayString(): String {
        if (testDelayMillis == 0L) return ""
        return "${testDelayMillis}ms"
    }

    fun getSpeedString(): String {
        if (downloadSpeedKbps <= 0L) return ""
        val speedKiBps = downloadSpeedKbps / BITS_PER_BYTE
        return if (speedKiBps >= KIB_PER_MIB) {
            String.format(Locale.getDefault(), "%.1f MB/s", speedKiBps / KIB_PER_MIB)
        } else {
            String.format(Locale.getDefault(), "%.1f KB/s", speedKiBps)
        }
    }

    /** Combined display string shown in the server list item, e.g. "123ms | 5.7 MB/s". */
    fun getFullTestResultString(): String {
        val delay = getTestDelayString()
        val speed = getSpeedString()
        return when {
            delay.isNotEmpty() && speed.isNotEmpty() -> "$delay | $speed"
            delay.isNotEmpty() -> delay
            speed.isNotEmpty() -> speed
            else -> ""
        }
    }
}
