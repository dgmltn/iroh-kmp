package app.azula.iroh

import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertIs

class BlobNodeTest {
    private fun local() = EndpointOptions(
        alpns = emptyList(), relayMode = RelayModeOption.Disabled, addressLookup = false,
        warmUpOnline = false, bindAddr = "127.0.0.1:0",
    )

    @Test
    fun serveListFetchExportOnLoopback() = runBlocking {
        withTimeout(60_000) {
            val root = tempDir()
            val senderStore = tempDir()
            val receiverStore = tempDir()
            val sourceFile = "$root/note.txt"
            val target = "${tempDir()}/exported.txt"
            writeText(sourceFile, "hello")

            val sender = BlobNode.open(senderStore, local())
            val receiver = BlobNode.open(receiverStore, local())
            val share = sender.serve(listOf(sourceFile))
            assertEquals(listOf("note.txt" to 5uL), receiver.list(share.ticket()).items.map { it.name to it.size })
            val fetch = receiver.fetch(share.ticket())
            val events = buildList { while (true) add(fetch.next() ?: break) }
            assertIs<FetchEvent.Started>(events.first())
            assertIs<FetchEvent.Done>(events.last())
            receiver.export(share.listing().items.single().hash, target)
            assertEquals("hello", readText(target))
            assertEquals(blobHashOfFile(target), share.listing().items.single().hash)
            assertFailsWith<IrohException> { parseBlobTicket("not a ticket") }
            share.stop(); receiver.shutdown(); sender.shutdown()
        }
    }
}
