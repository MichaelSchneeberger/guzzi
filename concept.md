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

### The Problem: The Traceback is uninformative

The traceback prints the stack of function calls that lead to the raised `Exception`, helping the developper to fix the issue.
However, when using lambda object, the traceback points to the execution of the lambda object and not to the execution of the function that creates or links the lambda object.
In the following example, the lambda object `divide_five_by` raises an `Exception` when applied with 0.
It is supplied to the `map` operator of an `Observable` object emitting a single item 0.
Therefore, the execution of the resulting `Observable` object is raising an `Exception`.
However, the traceback does not point to where `divide_five_by` is wrongly applied to an `Observable` object emitting 0, but to the line of code that runs the resulting `Observable` object.

``` python
# raises Exception when applied with 0
divide_five_by = lambda v: ...

# The problem is here
s = rx.just(0).map(divide_five_by)

# However, the exception is raised here
s.run()
```

### The Solution: A custom Traceback includes multiple Lambda Traces




## Continuation Certificate-
