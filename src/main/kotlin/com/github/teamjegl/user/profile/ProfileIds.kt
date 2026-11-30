package com.github.teamjegl.user.profile

import java.time.Instant
import java.util.UUID

private const val TIMESTAMP_SHIFT = 16
private const val VERSION_SEVEN = 0x7000L
private const val RANDOM_MASK = 0x0fffL

internal fun newProfileId(): UUID {
    val random = UUID.randomUUID()
    val timestamp = Instant.now().toEpochMilli() shl TIMESTAMP_SHIFT
    val mostSignificantBits = timestamp or VERSION_SEVEN or (random.mostSignificantBits and RANDOM_MASK)
    return UUID(mostSignificantBits, random.leastSignificantBits)
}
