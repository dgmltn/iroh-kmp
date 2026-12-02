@file:OptIn(ExperimentalForeignApi::class)

package app.azula.iroh

import kotlinx.cinterop.ExperimentalForeignApi
import kotlinx.cinterop.addressOf
import kotlinx.cinterop.cstr
import kotlinx.cinterop.memScoped
import kotlinx.cinterop.toKString
import kotlinx.cinterop.usePinned
import platform.posix.SEEK_END
import platform.posix.SEEK_SET
import platform.posix.fclose
import platform.posix.fopen
import platform.posix.fread
import platform.posix.fseek
import platform.posix.ftell
import platform.posix.fwrite
import platform.posix.getenv
import platform.posix.mkdtemp

fun tempDir(): String {
    val base = getenv("TMPDIR")?.toKString()?.trimEnd('/') ?: "/tmp"
    val template = "$base/iroh-blobs-test-XXXXXX"
    return memScoped {
        // mkdtemp rewrites the XXXXXX in place, so it needs a mutable C copy.
        checkNotNull(mkdtemp(template.cstr.getPointer(this))) { "mkdtemp failed" }.toKString()
    }
}

fun writeText(path: String, text: String) {
    val file = checkNotNull(fopen(path, "wb")) { "cannot open $path for writing" }
    val bytes = text.encodeToByteArray()
    try {
        if (bytes.isNotEmpty()) {
            val written = bytes.usePinned { fwrite(it.addressOf(0), 1u, bytes.size.toULong(), file) }
            check(written == bytes.size.toULong()) { "short write to $path" }
        }
    } finally {
        fclose(file)
    }
}

fun readText(path: String): String {
    val file = checkNotNull(fopen(path, "rb")) { "cannot open $path for reading" }
    try {
        fseek(file, 0, SEEK_END)
        val size = ftell(file).toInt()
        fseek(file, 0, SEEK_SET)
        val bytes = ByteArray(size)
        if (size > 0) {
            val read = bytes.usePinned { fread(it.addressOf(0), 1u, size.toULong(), file) }
            check(read == size.toULong()) { "short read from $path" }
        }
        return bytes.decodeToString()
    } finally {
        fclose(file)
    }
}
