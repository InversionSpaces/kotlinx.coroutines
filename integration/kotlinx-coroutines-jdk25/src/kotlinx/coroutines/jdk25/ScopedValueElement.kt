package kotlinx.coroutines.jdk25

import kotlinx.coroutines.*
import kotlin.coroutines.*

public fun <T> ScopedValue<T>.asContextElement(value: T = get()): ScopeContextElement =
    ScopedValueElement(this, value)

public suspend fun ScopedValue<*>.isPresent(): Boolean =
    currentCoroutineContext()[ScopedValueKey(this)] !== null

public suspend fun ScopedValue<*>.ensurePresent() {
    check(isPresent()) { "ScopedValue $this is missing from the context" }
}

public suspend fun <T, R> withScopedValue(
    scopedValue: ScopedValue<T>,
    value: T,
    block: suspend CoroutineScope.() -> R
): R = withContext(scopedValue.asContextElement(value), block)

internal data class ScopedValueKey(
    private val scopedValue: ScopedValue<*>
) : CoroutineContext.Key<ScopedValueElement<*>>

internal class ScopedValueElement<T>(
    private val scopedValue: ScopedValue<T>,
    private val value: T
) : ScopeContextElement {
    override val key: CoroutineContext.Key<*> = ScopedValueKey(scopedValue)

    private val carrier: ScopedValue.Carrier = ScopedValue.where(scopedValue, value)

    override fun <R> runInScope(context: CoroutineContext, block: () -> R): R =
        carrier.call(ScopedValue.CallableOp(block))

    override fun toString(): String = "ScopedValueElement(value=$value, scopedValue=$scopedValue)"
}
