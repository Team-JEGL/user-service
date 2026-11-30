package com.github.teamjegl.user.storage

import java.awt.image.BufferedImage
import java.io.ByteArrayOutputStream
import javax.imageio.IIOImage
import javax.imageio.ImageIO
import javax.imageio.ImageWriteParam

internal fun jpegFixture(): ByteArray =
    ByteArrayOutputStream().use { output ->
        check(ImageIO.write(BufferedImage(1, 1, BufferedImage.TYPE_INT_RGB), "jpeg", output))
        output.toByteArray()
    }

internal fun progressiveJpegFixture(): ByteArray =
    ByteArrayOutputStream().use { output ->
        val writer = ImageIO.getImageWritersByFormatName("jpeg").next()
        try {
            ImageIO.createImageOutputStream(output).use { imageOutput ->
                writer.output = imageOutput
                val parameters = writer.defaultWriteParam
                parameters.progressiveMode = ImageWriteParam.MODE_DEFAULT
                val image = BufferedImage(1, 1, BufferedImage.TYPE_INT_RGB)
                writer.write(null, IIOImage(image, null, null), parameters)
            }
        } finally {
            writer.dispose()
        }
        output.toByteArray()
    }
