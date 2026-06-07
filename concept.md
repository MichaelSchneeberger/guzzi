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

The state that is passed through the Observable tree is composed of different Mixins like the `ShareObservableStateMixin`:

```
@dataclass
class ShareObservableStateMixin(ABC):
    @property
    @abstractmethod
    def share_connections(self) -> dict[Observable, Observer]: ...
```

The concrete State class inherits from these Mixin classes and implements the abstract methods.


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

This trampoline is integrated into the State object and propagated through the entire Observable tree.

```python
class BaseStateMixin(ABC):
    @property
    @abstractmethod
    def p_item_scheduler(self) -> LoopLikeScheduler:
        """
        schedule emition of items on dedicated trampoline
        to ensure that no items are emitted before subscription terminated
        """

    @abstractmethod
    def update_item_scheduler(self, scheduler: LoopLikeScheduler) -> Self: ...
```

##  Asynchronous share operator

The share observable allows multiple downstream observers to subscribe to the same upstream observable.
To ensure no items are missed, all downstream observers must be subscribing on the first task of the dedicated Trampoline.
However, there are use cases where a subscription to a share operator must happen at different point in time.
Therefore, Guzzi introduces two kind of share operators:

* synchronous share - The subscribe method of the synchronous share operator can only be called during the first task of the dedicated scheduler.
* asynchronous share - The subscribe method of the asynchronous share operator can be called any time after the first subscription.

```python
subject = guzzi.AsyncSubject()

source = create_source(subject).async_share()

guzzi.run(source)
```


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
# When calling the map operator, the frame stack - that is involved when `map` is called - is persisted in the observable
stream = guzzi.just(0).map(divide_five_by)

# The traceback together with the persisted frame stack is logged to a dedicated logger
stream.run() 
```


## Continuation Certificate

### The Problem: Silent Stream Stalls (Continuation Leaks)

Guzzi uses a **Continuation Passing Style (CPS)** to propagate items. Every operator is responsible for "continuing" the execution by calling the next observer or scheduling a future task. 

In complex scenarios—such as dynamic re-subscription, backpressure handling, or multi-cast branching—it is easy to introduce a logic branch where a continuation is accidentally **dropped**. 

When a continuation is leaked:
- **Silent Failure**: The stream stops moving, but no exception is raised.
- **Empty Event Loops**: The scheduler remains alive, but has no tasks left to process.
- **Undebuggable State**: From the outside, the application appears "frozen" but healthy, making it difficult to identify which operator in a deep pipeline failed to propagate the signal.

This is effectively a "logic leak" similar to a memory leak, where the chain of causality is severed without warning.

Furthermore, even when using a well tested rx library, continuation leak occurs through the horizontal composition of official with custom rx components.

### The Solution: Continuation Certificate

Guzzi introduces a **Continuation Certificate** to enforce the "conversation of continuity", ensuring there is at least one active taks - either scheduled on a scheduler or currently executed - at all times.

This concept is build around two mechanisms:

* A continuation certificate is obtained when a task is scheduled on a scheduler
* Every task (a function) must return a continuation certificate when called.

The only way to end a task is to either schedule a follow-up task or return an existing certificate from a prevously scheduled task.

``` python
def add_three(num=num):
    n_num = num + 3

    # A task must return a continuation certificate, which is obtained by scheduling the next task.
    c = scheduler.schedule(next_task)
    return c

task = guzzi.create_task(add_three)
```
If a task fails to return a valid continuation certificate, a exception is raised.

A continuation certificate can only be used (or consumed) once.

``` python
c = scheduler.schedule(task)

c.consume()
# Raises an excepted as the certificate has already been consumed
c.consume()

```


#### Quaratine

To detect silent stalls, Guzzi keeps exactly one certificate in **quarantine** during the lifecycle of an `Observable` execution. The system is intentionally "one certificate short" while active. This certificate is only released when the  `Observable` completes or errors.

#### Virtual Count

Multiple continuation certificates can be merged into one continuation certificate.
To ensure preservation of these certificates, a counter `virtual_count` is maintained wihtin the certificate that counts the virtual multiplicity of a certificate.

In the following example, two certificates of virtual counter 1 are merged into a certificate of virtual_count 3.

```
# c1.virtual_count == 1, c2.virtual_count == 1
c3 = guzzi_scheduler.merge(c1, c2)

# prints "3"
print(c3.p_virtual_count())

# c1 and c2 are consumed after the merge, prints "True"
print(c1.p_is_consumed() and c2.p_is_consumed())
```

In the following example

```python
shared = guzzy.just(3).share()
source = guzzy.zip((shared, shared))

guzzi.run(source)      # returns [(3, 3)]
```

#### Asynchonous Index

Continuation certificates exist within ordered execution given by `async_index`.
A certificate from a lower async_index index can be consumed to spawn certificates in higher async_indexs.
The original certificate can be reproduced from certificates with the same higher async_index_index and virtual_count.

