I want to create a python project called "guzzi" (like the italian motocycle) that implements the reactive observable pattern similar to rxpy. However, it improves rxpy as follows.

# Foundations

An observable can be though as a tree, which can be traverse by calling the `subscribe`. For example, the `zip` observable traverses its upstream observables by calling the `subscribe` method on each upstream observable.
A source observable represents the leave of this tree.

# Improvements compared to rxpy


## State Object

### The Problem: Mutable Observable State

In RxPy, `Observable` objects are not always stateless blueprints. They often store execution state internally, which leads to non-idempotent behavior. This means that subscribing to the same `Observable` instance multiple times can yield different results.

The `share` operator is a primary example of this issue. It maintains a reference to its upstream subscription and its list of observers within the `Observable` instance itself.

```python
shared = rx.just(3).share()

rx.run(shared)      # returns [3]
rx.run(shared)      # returns [] - the internal state was mutated by the first run
```

This mutation breaks the expectation that an `Observable` is a reusable definition. In a complex system, this "one-time use" nature makes it difficult to compose and reuse streams safely.

### The Solution: Externalized Execution State

Guzzi enforces a strict separation between the **Observable Definition** (the tree structure) and the **Execution State** (the runtime data). 

Instead of storing runtime state (like active connections) inside the `Observable` instance, this state is externalized. The `subscribe` method explicitly requires a `State` object that acts as the execution context for that specific subscription lifecycle.

```python
def subscribe(
    self,
    state: State,
    observer: Observer,
    args: SubscribeArgs,
) -> tuple[State, SubscriptionResult]:
```

The arguments of the `subscribe` method are structured as follows:

* State: The state object is pass through the entire Observable tree structure. To achieve this, the `subscribe` method must return the updated `State` object before subscribing the next branch.
* Observer: The observer object implementing the `Observer` interface.
* SubscribeArgs: All other arguments are summarized into `SubscribeArgs` object. 

The arguments `observers` and `args` traverse the tree from the root down to leave of the Observable tree structure.

The return value of the `subscribe` method include:

* State: The updated state after the subscription of the current branch finished.
* SubscriptionResult: All other results are summarized into `SubscribeResult` object.

**Key Benefits:**

* **Idempotency**: Running the same `Observable` definition with a new `State` object will always produce the same result, regardless of previous executions.
* **Referential Transparency**: Observables become pure blueprints that can be shared, reused, and composed without side effects impacting their definition.
* **Thread Safety**: By passing state explicitly, we avoid hidden shared state between concurrent executions of the same observable tree.


## Synchronize Item Emissions

### The Problem: Missing Items when subscribing

Rxpy has the problem of missing a message when subscribing to an observable. This is especially true when working with the shared operator. This can be demonstrated by the following example:

``` python
scheduler = rx.CurrentThreadScheduler()

source = rx.just(3, scheduler).share()

left = source.first()
right = source.first()

r = rx.zip(left, right)
```
The obove code will raise a `rx.internal.exceptions.SequenceContainsNoElementsError: Sequence contains no elements` error.

What happened?

1. The zip operator subscribes the first observable `left`.
2. The `left` observable subscribes observable `source`.
3. The observable `source` subscribes `just` observable, which schedules the element "3" on the `scheduler`. In case of an inactive `CurrentThreadScheduler`, the element "3" is sent before `subscribe` method of the `just` observable returns.
4. Element "3" is sent to `left` observer and then to `zip` observer
5. The `just` observable completes.
6. The `right` observable subscribes to `shared` observable, but does not receive any elements, and therefore raises a SequenceContainsNoElementsError exception.

### The Solution: Schedule items on a dedicated Trampoline

Guzzi proposes a dedicated Trampoline whose first task traverses the observable tree through `subscribe` call. The subsequent tasks then initiate the emmision of the items. For example, the `just` source schedules a task on the dedicated Trampoline that will emit the item "3".

## Lambda Trace

### The Problem: Opaque Stack Traces

In reactive programming, there is a sharp divide between **Composition Time** (when the stream is defined) and **Execution Time** (when data flows).
Standard Python tracebacks only capture the execution stack, which is often uninformative for debugging.

When an exception occurs inside an operator (like `map` or `filter`), the traceback points to the line where the stream was **run** (e.g., `.subscribe()` or `.run()`), or deep inside the library's internal machinery.
It fails to show the line of code where the operator was actually **added** to the chain.

```python
# 1. Definition: The logic error is introduced here
divide_five_by = lambda v: 5 / v
stream = guzzi.just(0).map(divide_five_by)

# ... much later or in a different module ...

# 2. Execution: The traceback will point here, not to the .map() call above.
stream.run() 
```

This "context loss" makes it extremely difficult to track down which specific part of a complex pipeline injected the faulty logic, especially when streams are composed across asynchronous boundaries.

### The Solution: Lambda Trace (Composition Tracking)

A custom traceback is introduced that contains not only contains the stack that points to the line of the code that raised an exception, but also additional stacks (called lambda stacks) that point to the operator.
This lambda stack extended traceback is send to the logger in case an exception is raised in divide_five_by.

```python
# when calling the map operator, the current stack is persisted in the observable
stream = guzzi.just(0).map(divide_five_by)

stream.run() 
```

## Continuation Certificate

### Problem: Observable execution stops silently

The Observable pattern uses a continuation passing style to propagate items.
In a simple scenario, an observer either:

 * calls the `notify` method of the downstream observer, or
 * schedules a task on a scheduler, which calls the `notify` method of the downstream observer

In a more elaborate scenario, an observerble may:

 * call multiple the `notify` method of multiple downstream observers,
 * further downstream observers are subscribed after the observable bas been started
 * upstream observables must be requested for further items when backpressuring is involved

The continuations that an observer must call can depend on an internal state.

Such scenarios introduces bugs where a continuation is not called by mistake.
This silently stops the propagation of items in the observable stream.
The schedulers are still active, but their eventloops are empty, being equivalent to an infinite while loop.
