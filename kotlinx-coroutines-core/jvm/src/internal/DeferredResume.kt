package kotlinx.coroutines.internal

internal class DeferredResume {
    private val queue: ArrayDeque<Runnable> = ArrayDeque()

    fun drain(): List<Throwable> = buildList {
        while (queue.isNotEmpty()) {
            try {
                queue.removeFirst().run()
            } catch (e: Throwable) {
                add(e)
            }
        }
    }

    fun submit(r: Runnable) {
        queue.add(r)
    }
}

internal val deferredResume: ThreadLocal<DeferredResume> = ThreadLocal()

internal fun <T> possibleDeferredResumeOwner(block: () -> T): T {
    if (deferredResume.get() != null) return block()

    val resume = DeferredResume()
    deferredResume.set(resume)
    val result = runCatching(block)
    val exceptions = resume.drain()
    deferredResume.remove()

    exceptions.fold(result.exceptionOrNull()) { acc, e ->
        acc?.apply { addSuppressed(e) } ?: e
    }?.let { throw it }

    return result.getOrThrow()
}

internal fun submitDeferredResume(r: Runnable): Boolean {
    val resume = deferredResume.get() ?: return false
    resume.submit(r)
    return true
}
