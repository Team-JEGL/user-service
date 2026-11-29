package com.github.teamjegl.user.storage

import java.nio.ByteBuffer
import java.nio.ByteOrder
import java.util.zip.CRC32

@Suppress("MagicNumber", "ReturnCount") // Offsets and markers are defined by the image formats.
internal object PngStructure {
    fun matches(bytes: ByteArray): Boolean {
        val buffer = ByteBuffer.wrap(bytes)
        val crc = CRC32()
        var offset = 8
        var imageData = false
        while (bytes.size - offset >= 12) {
            val length = buffer.getInt(offset)
            if (length !in 0..bytes.size - offset - 12) return false
            val type = buffer.getInt(offset + 4)
            val data = offset + 8
            val end = data + length
            crc.reset()
            crc.update(bytes, offset + 4, length + 4)
            if (buffer.getInt(end) != crc.value.toInt()) return false
            if (offset == 8 && (type != IHDR || !pngHeader(buffer, data, length))) return false
            if (offset != 8 && type == IHDR) return false
            if (type == IDAT && length > 0) imageData = true
            offset = end + 4
            if (type == IEND) return length == 0 && imageData && offset == bytes.size
        }
        return false
    }

    private fun pngHeader(
        buffer: ByteBuffer,
        data: Int,
        length: Int,
    ): Boolean =
        length == 13 && buffer.getInt(data) > 0 && buffer.getInt(data + 4) > 0 &&
            buffer[data + 10].toInt() == 0 && buffer[data + 11].toInt() == 0 &&
            buffer[data + 12].toInt() in 0..1

    private const val IHDR = 0x49484452
    private const val IDAT = 0x49444154
    private const val IEND = 0x49454e44
}

@Suppress("MagicNumber", "ReturnCount") // Marker values and offsets are defined by JPEG.
internal object JpegStructure {
    fun matches(bytes: ByteArray): Boolean {
        var offset = 2
        var frame = false
        var scan = false
        while (offset < bytes.size) {
            val markerOffset = jpegMarkerOffset(bytes, offset)
            if (markerOffset == bytes.size) return false
            val marker = octet(bytes, markerOffset)
            offset = markerOffset + 1
            if (marker == 0xd9) return frame && scan && offset == bytes.size
            val length = jpegSegmentSize(bytes, offset, marker) ?: return false
            when (marker) {
                in jpegFrameMarkers -> {
                    if (!jpegFrame(bytes, offset, length)) return false
                    frame = true
                }

                0xda -> {
                    if (!frame || !jpegScan(bytes, offset, length)) return false
                    scan = true
                }
            }
            offset += length
            if (marker == 0xda) offset = nextJpegMarker(bytes, offset)
        }
        return false
    }

    private fun jpegMarkerOffset(
        bytes: ByteArray,
        start: Int,
    ): Int {
        if (octet(bytes, start) != 0xff) return bytes.size
        var offset = start + 1
        while (offset < bytes.size && octet(bytes, offset) == 0xff) offset++
        return offset
    }

    private fun jpegSegmentSize(
        bytes: ByteArray,
        offset: Int,
        marker: Int,
    ): Int? {
        if (marker == 0x01) return 0
        if (marker !in 0xc0..0xfe || marker in 0xd0..0xd8 || bytes.size - offset < 2) return null
        return jpegShort(bytes, offset).takeIf { it in 2..bytes.size - offset }
    }

    private fun jpegScan(
        bytes: ByteArray,
        offset: Int,
        length: Int,
    ): Boolean = length >= 8 && length == 6 + 2 * octet(bytes, offset + 2)

    private fun jpegFrame(
        bytes: ByteArray,
        offset: Int,
        length: Int,
    ): Boolean =
        length >= 11 && length == 8 + 3 * octet(bytes, offset + 7) &&
            jpegShort(bytes, offset + 3) > 0 && jpegShort(bytes, offset + 5) > 0

    private fun nextJpegMarker(
        bytes: ByteArray,
        start: Int,
    ): Int {
        var offset = start
        while (offset < bytes.lastIndex) {
            if (octet(bytes, offset++) != 0xff) continue
            while (offset < bytes.lastIndex && octet(bytes, offset) == 0xff) offset++
            if (octet(bytes, offset) != 0 && octet(bytes, offset) !in 0xd0..0xd7) return offset - 1
            offset++
        }
        return bytes.size
    }

    private fun jpegShort(
        bytes: ByteArray,
        offset: Int,
    ): Int = (octet(bytes, offset) shl 8) or octet(bytes, offset + 1)

    private fun octet(
        bytes: ByteArray,
        offset: Int,
    ): Int = bytes[offset].toInt() and 0xff

    private val jpegFrameMarkers = setOf(0xc0, 0xc1, 0xc2, 0xc3, 0xc5, 0xc6, 0xc7, 0xc9, 0xca, 0xcb, 0xcd, 0xce, 0xcf)
}

@Suppress("MagicNumber", "ReturnCount") // Chunk lengths and offsets are defined by WebP.
internal object WebpStructure {
    fun matches(bytes: ByteArray): Boolean {
        if (bytes.size < 20 || bytes.decodeToString(8, 12) != "WEBP") return false
        val buffer = ByteBuffer.wrap(bytes).order(ByteOrder.LITTLE_ENDIAN)
        return buffer.getInt(4) == bytes.size - 8 && webpChunks(buffer, 12, bytes.size, true)
    }

    private fun webpChunks(
        buffer: ByteBuffer,
        start: Int,
        end: Int,
        topLevel: Boolean,
    ): Boolean {
        var offset = start
        var image = false
        while (end - offset >= 8) {
            val type = buffer.array().decodeToString(offset, offset + 4)
            val next = webpChunkEnd(buffer, offset, end) ?: return false
            val length = buffer.getInt(offset + 4)
            val data = offset + 8
            val firstChunk = offset == start
            if (!validWebpChunk(buffer, type, data, length, topLevel, firstChunk)) return false
            image = image || type in imageChunks
            offset = next
        }
        return image && offset == end
    }

    @Suppress("LongParameterList") // The chunk layout depends on its position in the RIFF container.
    private fun validWebpChunk(
        buffer: ByteBuffer,
        type: String,
        data: Int,
        length: Int,
        topLevel: Boolean,
        firstChunk: Boolean,
    ): Boolean =
        when (type) {
            "VP8 ", "VP8L" -> webpImage(buffer, type, data, length)
            "VP8X" -> topLevel && firstChunk && length == 10
            "ANMF" -> topLevel && !firstChunk && webpFrame(buffer, data, length)
            else -> !topLevel || !firstChunk
        }

    private fun webpChunkEnd(
        buffer: ByteBuffer,
        offset: Int,
        end: Int,
    ): Int? {
        val length = buffer.getInt(offset + 4)
        val data = offset + 8
        if (length !in 0..end - data) return null
        val dataEnd = data + length
        val padding = length and 1
        if (padding > 0 && (dataEnd == end || buffer[dataEnd].toInt() != 0)) return null
        return dataEnd + padding
    }

    private fun webpFrame(
        buffer: ByteBuffer,
        data: Int,
        length: Int,
    ): Boolean = length > 16 && webpChunks(buffer, data + 16, data + length, false)

    private fun webpImage(
        buffer: ByteBuffer,
        type: String,
        data: Int,
        length: Int,
    ): Boolean =
        if (type == "VP8L") {
            length >= 5 && buffer[data].toInt() == 0x2f
        } else {
            length >= 10 && buffer[data + 3] == 0x9d.toByte() &&
                buffer[data + 4].toInt() == 0x01 && buffer[data + 5].toInt() == 0x2a
        }

    private val imageChunks = setOf("VP8 ", "VP8L", "ANMF")
}
