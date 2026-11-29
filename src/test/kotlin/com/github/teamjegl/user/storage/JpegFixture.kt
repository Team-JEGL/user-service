package com.github.teamjegl.user.storage

import java.awt.image.BufferedImage
import java.io.ByteArrayOutputStream
import javax.imageio.ImageIO

internal fun jpegFixture(): ByteArray =
    ByteArrayOutputStream().use { output ->
        check(ImageIO.write(BufferedImage(1, 1, BufferedImage.TYPE_INT_RGB), "jpeg", output))
        output.toByteArray()
    }
