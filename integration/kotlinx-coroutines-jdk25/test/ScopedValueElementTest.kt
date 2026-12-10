package kotlinx.coroutines.jdk25

import kotlinx.coroutines.testing.*
import kotlinx.coroutines.*
import kotlinx.coroutines.channels.*
import kotlinx.coroutines.flow.*
import org.junit.Test
import java.util.concurrent.*
import kotlin.coroutines.*
import kotlin.test.*

class ScopedValueElementTest : TestBase() {
    private val scopedValue: ScopedValue<String> = ScopedValue.newInstance()
    private val otherScopedValue: ScopedValue<String> = ScopedValue.newInstance()
    private val threadLocal: ThreadLocal<String?> = ThreadLocal()

    @Test
    fun testElementKeyIsPerScopedValue() {
        val a = scopedValue.asContextElement("a")
        val b = otherScopedValue.asContextElement("b")
        val context = a + b
        assertSame(a, context[a.key])
        assertSame(b, context[b.key])
        assertSame(b, context.minusKey(a.key)[b.key])
        assertNull(context.minusKey(a.key)[a.key])
        val overridden = context + scopedValue.asContextElement("c")
        assertNotSame(a, overridden[a.key])
        assertSame(b, overridden[b.key])
    }

    @Test
    fun testPresence() = runTest {
        assertFalse(scopedValue.isPresent())
        assertFailsWith<IllegalStateException> { scopedValue.ensurePresent() }
        withScopedValue(scopedValue, "x") {
            assertTrue(scopedValue.isPresent())
            scopedValue.ensurePresent()
            assertFalse(otherScopedValue.isPresent())
        }
    }

    @Test
    fun testCaptureUnboundFails() {
        assertFailsWith<NoSuchElementException> { scopedValue.asContextElement() }
    }

    @Test
    fun testCaptureFromBinding() = runTest {
        val element = ScopedValue.where(scopedValue, "captured").call(
            ScopedValue.CallableOp {
                scopedValue.asContextElement()
            }
        )
        withContext(Dispatchers.Default + element) {
            assertEquals("captured", scopedValue.get())
        }
    }

    @Test
    fun testBoundAfterDispatch() = runTest {
        withContext(Dispatchers.Default + scopedValue.asContextElement("v")) {
            assertEquals("v", scopedValue.get())
            delay(1)
            assertEquals("v", scopedValue.get())
            yield()
            assertEquals("v", scopedValue.get())
        }
        assertFalse(scopedValue.isBound)
    }

    @Test
    fun testInheritanceAndOverride() = runTest {
        withContext(Dispatchers.Default + scopedValue.asContextElement("parent") + otherScopedValue.asContextElement("other")) {
            launch {
                assertEquals("parent", scopedValue.get())
                assertEquals("other", otherScopedValue.get())
            }.join()
            launch(scopedValue.asContextElement("child")) {
                assertEquals("child", scopedValue.get())
                assertEquals("other", otherScopedValue.get())
            }.join()
            assertEquals("parent", scopedValue.get())
        }
    }

    @Test
    fun testDispatchedWithContextRestoresOuter() = runTest {
        withContext(Dispatchers.Default + scopedValue.asContextElement("outer")) {
            withContext(Dispatchers.IO + scopedValue.asContextElement("inner")) {
                assertEquals("inner", scopedValue.get())
                delay(1)
                assertEquals("inner", scopedValue.get())
            }
            assertEquals("outer", scopedValue.get())
        }
    }

    @Test
    fun testUndispatchedWithContextRestoresOuterWhenOuterHasKey() = runTest {
        withContext(Dispatchers.Default + scopedValue.asContextElement("outer")) {
            withContext(scopedValue.asContextElement("inner")) {
                assertEquals("inner", scopedValue.get())
            }
            assertEquals("outer", scopedValue.get())
            withContext(scopedValue.asContextElement("inner")) {
                delay(1)
                assertEquals("inner", scopedValue.get())
            }
            assertEquals("outer", scopedValue.get())
        }
    }

    @Test
    fun testUnconfined() = runTest {
        withContext(Dispatchers.Unconfined + scopedValue.asContextElement("v")) {
            assertEquals("v", scopedValue.get())
            withContext(Dispatchers.Default) {
                assertEquals("v", scopedValue.get())
            }
            assertEquals("v", scopedValue.get())
        }
    }

    @Test
    fun testStartUndispatched() = runTest {
        withContext(Dispatchers.Default) {
            launch(scopedValue.asContextElement("v"), start = CoroutineStart.UNDISPATCHED) {
                assertEquals("v", scopedValue.get())
                delay(1)
                assertEquals("v", scopedValue.get())
            }.join()
        }
    }

    @Test
    fun testFlowOn() = runTest {
        val values = flow {
            emit(scopedValue.get())
        }.flowOn(Dispatchers.Default + scopedValue.asContextElement("upstream"))
            .map { it to scopedValue.get() }
            .flowOn(scopedValue.asContextElement("downstream"))
            .toList()
        assertEquals(listOf("upstream" to "downstream"), values)
    }

    @Test
    fun testRunBlockingSeesCallerBinding() {
        val seen = ScopedValue.where(scopedValue, "caller").call(
            ScopedValue.CallableOp {
                runBlocking { scopedValue.get() }
            }
        )
        assertEquals("caller", seen)
    }

    @Test
    fun testStructuredTaskScopeForkSeesValue() = runTest {
        withContext(Dispatchers.IO + scopedValue.asContextElement("v")) {
            StructuredTaskScope.open<String>().use { scope ->
                val task = scope.fork(Callable { scopedValue.get() })
                scope.join()
                assertEquals("v", task.get())
            }
        }
    }

    @Test
    fun testMixWithThreadLocal() = runTest {
        val threadLocal = ThreadLocal<String?>()
        withContext(Dispatchers.Default + scopedValue.asContextElement("sv") + threadLocal.asContextElement("tl")) {
            assertEquals("sv", scopedValue.get())
            assertEquals("tl", threadLocal.get())
            delay(1)
            assertEquals("sv", scopedValue.get())
            assertEquals("tl", threadLocal.get())
        }
    }

    @Test
    fun testCancellationInsideBoundResumption() = runTest {
        val job = launch(Dispatchers.Default + scopedValue.asContextElement("v")) {
            try {
                awaitCancellation()
            } finally {
                assertEquals("v", scopedValue.get())
            }
        }
        delay(10)
        job.cancelAndJoin()
    }

    @Test
    fun testExceptionPropagates() = runTest {
        val e = assertFailsWith<IllegalStateException> {
            withContext(Dispatchers.Default + scopedValue.asContextElement("v")) {
                delay(1)
                throw IllegalStateException(scopedValue.get())
            }
        }
        assertEquals("v", e.message)
    }

    // Tests that showcase leaks

    // withContext(el) under the same dispatcher is undispatched. When the block finishes,
    // afterResume resumes the outer continuation in place, still inside the inner Carrier.call frame.
    // A scoped value can't be unbound early, so the outer code sees "inner" until its next suspension.
    // Fixed if the outer context has its own element: afterResume binds it again on top.
    @Test
    fun testUndispatchedWithContextLeaksWhenOuterLacksKey() = runTest {
        withContext(Dispatchers.Default) {
            withContext(scopedValue.asContextElement("inner")) {
                delay(1)
                assertEquals("inner", scopedValue.get())
            }
            assertFalse(scopedValue.isBound)
            assertFailsWith(NoSuchElementException::class) {
                scopedValue.get()
            }
        }
    }

    // Thread-local twin. afterResume restores threadStateToRecover (the value saved when
    // withContext started) before resuming the outer code, so the outer code sees null.
    // This hand-off is the one case where thread locals behave better than scoped values.
    @Test
    fun testUndispatchedWithContextDoesNotLeakThreadLocal() = runTest {
        withContext(Dispatchers.Default) {
            withContext(threadLocal.asContextElement("inner")) {
                delay(1)
                assertEquals("inner", threadLocal.get())
            }
            assertNull(threadLocal.get())
        }
    }

    // bound.join() resumes the Unconfined joiner in place, on the stack of the bound
    // coroutine's completion, inside its Carrier.call. The joiner has no element of its own,
    // so it sees "joined". Fixed if the joiner has its own element.
    @Test
    fun testUnconfinedJoinerOfBoundCoroutineLeaks() = runTest {
        val gate = CompletableDeferred<Unit>()
        val bound = launch(Dispatchers.Default + scopedValue.asContextElement("joined")) {
            gate.await()
        }
        var seen: String? = null
        val joiner = launch(Dispatchers.Unconfined) {
            bound.join()
            seen = currentValue()
        }
        gate.complete(Unit)
        joiner.join()
        assertEquals("joined", seen)
    }

    // Thread-local twin. Same mechanism: the joiner runs while the bound coroutine's
    // thread-local value is still set on the thread. Same leak.
    @Test
    fun testUnconfinedJoinerOfBoundCoroutineLeaksThreadLocal() = runTest {
        val gate = CompletableDeferred<Unit>()
        val bound = launch(Dispatchers.Default + threadLocal.asContextElement("joined")) {
            gate.await()
        }
        var seen: String? = null
        val joiner = launch(Dispatchers.Unconfined) {
            bound.join()
            seen = threadLocal.get()
        }
        gate.complete(Unit)
        joiner.join()
        assertEquals("joined", seen)
    }

    // send() resumes the Unconfined receiver in place on the sender's stack, inside the
    // sender's Carrier.call, so the receiver sees "sender". Fixed if the receiver has its own element.
    @Test
    fun testUnconfinedReceiverResumedByBoundSenderLeaks() = runTest {
        val channel = Channel<Int>()
        var seen: String? = null
        val receiver = launch(Dispatchers.Unconfined) {
            channel.receive()
            seen = currentValue()
        }
        withContext(Dispatchers.Default + scopedValue.asContextElement("sender")) {
            channel.send(1)
        }
        receiver.join()
        assertEquals("sender", seen)
    }

    // Thread-local twin. The receiver runs while the sender's value is set. Same leak.
    @Test
    fun testUnconfinedReceiverResumedByBoundSenderLeaksThreadLocal() = runTest {
        val channel = Channel<Int>()
        var seen: String? = null
        val receiver = launch(Dispatchers.Unconfined) {
            channel.receive()
            seen = threadLocal.get()
        }
        withContext(Dispatchers.Default + threadLocal.asContextElement("sender")) {
            channel.send(1)
        }
        receiver.join()
        assertEquals("sender", seen)
    }

    // An UNDISPATCHED start runs the new coroutine on the caller's stack until its first
    // suspension. The foreign scope doesn't inherit the caller's context, so the child has no
    // element, and it sees the caller's "caller" binding. Fixed if the child has its own element.
    @Test
    fun testUndispatchedStartInForeignScopeLeaks() = runTest {
        var seen: String? = null
        val job = withContext(Dispatchers.Default + scopedValue.asContextElement("caller")) {
            CoroutineScope(Dispatchers.Default).launch(start = CoroutineStart.UNDISPATCHED) {
                seen = currentValue()
            }
        }
        job.join()
        assertEquals("caller", seen)
    }

    // Thread-local twin. The child starts while the caller's value is set. Same leak.
    @Test
    fun testUndispatchedStartInForeignScopeLeaksThreadLocal() = runTest {
        var seen: String? = null
        val job = withContext(Dispatchers.Default + threadLocal.asContextElement("caller")) {
            CoroutineScope(Dispatchers.Default).launch(start = CoroutineStart.UNDISPATCHED) {
                seen = threadLocal.get()
            }
        }
        job.join()
        assertEquals("caller", seen)
    }

    // The Unconfined dispatcher doesn't dispatch, so the start also runs on the caller's
    // stack, inside its Carrier.call. Same as the UNDISPATCHED start above. Fixed if the child has its own element.
    @Test
    fun testUnconfinedStartInForeignScopeLeaks() = runTest {
        var seen: String? = null
        val job = withContext(Dispatchers.Default + scopedValue.asContextElement("caller")) {
            CoroutineScope(Dispatchers.Unconfined).launch {
                seen = currentValue()
            }
        }
        job.join()
        assertEquals("caller", seen)
    }

    // Thread-local twin. Same leak.
    @Test
    fun testUnconfinedStartInForeignScopeLeaksThreadLocal() = runTest {
        var seen: String? = null
        val job = withContext(Dispatchers.Default + threadLocal.asContextElement("caller")) {
            CoroutineScope(Dispatchers.Unconfined).launch {
                seen = threadLocal.get()
            }
        }
        job.join()
        assertEquals("caller", seen)
    }

    // Completion handlers run synchronously on the completer's stack, inside its
    // Carrier.call. A handler has no coroutine context, so no element can fix it.
    @Test
    fun testCompletionHandlerSeesCompleterBinding() = runTest {
        val deferred = CompletableDeferred<Unit>()
        var seen: String? = null
        deferred.invokeOnCompletion { seen = currentValue() }
        withContext(Dispatchers.Default + scopedValue.asContextElement("completer")) {
            deferred.complete(Unit)
        }
        assertEquals("completer", seen)
    }

    // Thread-local twin. The handler sees whatever the completer set. Same leak, same lack of fix.
    @Test
    fun testCompletionHandlerSeesCompleterThreadLocal() = runTest {
        val deferred = CompletableDeferred<Unit>()
        var seen: String? = null
        deferred.invokeOnCompletion { seen = threadLocal.get() }
        withContext(Dispatchers.Default + threadLocal.asContextElement("completer")) {
            deferred.complete(Unit)
        }
        assertEquals("completer", seen)
    }

    // Without an interceptor, intercepted() returns the continuation itself, so resume()
    // calls BaseContinuationImpl.resumeWith directly. No withContinuationContext/runInScopes runs,
    // so nothing binds the value again after the suspension: the block reads it as unbound.
    @Test
    fun testNoDispatcherLosesBindingAfterSuspension() {
        var continuation: Continuation<Unit>? = null
        var before: String? = null
        var after: String? = "not resumed"
        suspend {
            withContext(scopedValue.asContextElement("v")) {
                before = currentValue()
                suspendCoroutine { continuation = it }
                after = currentValue()
            }
        }.startCoroutine(Continuation(EmptyCoroutineContext) { it.getOrThrow() })
        assertEquals("v", before)
        continuation!!.resume(Unit)
        assertNull(after)
    }

    // Thread-local twin. Same raw resume, so nothing sets the thread local again after
    // the suspension: the block reads null. The init hack doesn't help inside the block.
    @Test
    fun testNoDispatcherLosesThreadLocalAfterSuspension() {
        var continuation: Continuation<Unit>? = null
        var before: String? = null
        var after: String? = "not resumed"
        suspend {
            withContext(threadLocal.asContextElement("v")) {
                before = threadLocal.get()
                suspendCoroutine { continuation = it }
                after = threadLocal.get()
            }
        }.startCoroutine(Continuation(EmptyCoroutineContext) { it.getOrThrow() })
        assertEquals("v", before)
        continuation!!.resume(Unit)
        assertNull(after)
    }

    // Resumer variant. The raw resume runs inside the resumer's ScopedValue.where frame,
    // so the block sees the resumer's binding instead of "v". The resumer's binding is untouched afterwards.
    @Test
    fun testNoDispatcherSeesResumerBindingAfterSuspension() {
        var continuation: Continuation<Unit>? = null
        var after: String? = "not resumed"
        suspend {
            withContext(scopedValue.asContextElement("v")) {
                suspendCoroutine { continuation = it }
                after = currentValue()
            }
        }.startCoroutine(Continuation(EmptyCoroutineContext) { it.getOrThrow() })
        ScopedValue.where(scopedValue, "resumer").run { continuation!!.resume(Unit) }
        assertEquals("resumer", after)
    }

    // Thread-local twin of the resumer variant. The block sees the resumer's thread-local
    // value. Not tested here: when withContext then finishes, afterResume restores the
    // state saved by the init hack (null) and overwrites the resumer's "resumer". Scoped values can't do that.
    @Test
    fun testNoDispatcherSeesResumerThreadLocalAfterSuspension() {
        var continuation: Continuation<Unit>? = null
        var after: String? = "not resumed"
        suspend {
            withContext(threadLocal.asContextElement("v")) {
                suspendCoroutine { continuation = it }
                after = threadLocal.get()
            }
        }.startCoroutine(Continuation(EmptyCoroutineContext) { it.getOrThrow() })
        threadLocal.set("resumer")
        try {
            continuation!!.resume(Unit)
        } finally {
            threadLocal.remove()
        }
        assertEquals("resumer", after)
    }

    private fun currentValue(): String? = if (scopedValue.isBound) scopedValue.get() else null
}
