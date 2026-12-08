package kotlinx.coroutines

import kotlin.coroutines.CoroutineContext

@DelicateCoroutinesApi
@ExperimentalCoroutinesApi
public interface ScopeContextElement : CoroutineContext.Element {
    public fun <R> runInScope(context: CoroutineContext, block: () -> R): R
}
