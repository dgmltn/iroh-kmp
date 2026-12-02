package app.azula.iroh

import java.nio.file.Files
import java.nio.file.Path

fun tempDir(): String = Files.createTempDirectory("iroh-blobs-test").toString()

fun writeText(path: String, text: String) {
    Files.writeString(Path.of(path), text)
}

fun readText(path: String): String = Files.readString(Path.of(path))
