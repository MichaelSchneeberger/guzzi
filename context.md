*Guzzi* (named after the Italian motocycle) is a Python project that implements the reactive observable pattern.
It builds upon and improves reactive paradigms (such as RxPy) to make execution more:

* reliable - silent stalls are eliminated through a runtime continuation certification mechanism; violation are logged without stopping the operation
* deterministic - states are strictly passed through the subscription mechansim, rendering observables as stateless blueprints
* user-friendly - raised exceptions are furnished with additional composition stack information, making it easier to debug complex reactive pipelines

# Foundations

 An observable can be thought of as a tree structure that is traversed when calling `subscribe`.
 For example, the `zip` observable traverses its upstream observables by calling `subscribe` on each upstream branch.
 A source observable represents a leaf in this tree.
 An observable *terminates* if it either completes or errors.

# Project structure

The project contains three Python packages:

* guzzi_do - introduces a function decorator the nests flat_map calls through the yield instruction.
* guzzi_common - common data structures
* guzzi_lambdastack - Utilities to record not just the function stack leading to an exception but also stack leading to the creation of the lambda function whose execution raises the exception.
* guzzi_contcert - Implements Continuation Certificates to prevent silent pipeline stalls.
* guzzi_scheduler - The package contains the schedulers, on which the observables run 
* guzzi_reactive_primitives - Contains datastructures that are used by guzzi_single, guzzi_observable and guzzi_flowable
* guzzi_single - A monadic primitive representing a stream that emits exactly one item (similar to a Promise or Future). This framework is used for the `create` operator and for implementing backpressure in flowables.
* guzzi_observable - The package implements push-based observables.
* guzzi_flowable - The package implements pull-based observables called `Flowables`.
* guzzi_multicast - A multicast is like an observable emitting observables that can be shared and merged at different instances. 

# Prerequisites

## Monadic do operation

The python package [`do-notation`](https://github.com/MichaelSchneeberger/do-notation) introduces Haskell-like do-notation in Python based on decorator and the yield instruction.
It can be used with all Python objects that implement a `flat_map` method.
Using this package, many examples in this document can be simplified and hence made more readible.

The following example:

```python
@do()
def example(init):
    x = yield collect_even_numbers(init + 1)
    y = yield collect_even_numbers(x + 1)
    z = yield collect_even_numbers(y + 1)

    # The generator function must return a `StateMonad` rather than the 
    # containerized value itself (unlike in other do-notation implementations).
    return collect_even_numbers(z + 1)
```
is translated into the following nested `flat_map` calls:

```python
def example(init):
    def _donotation_flatmap_func_0(x):
        def _donotation_flatmap_func_1(y):
            def _donotation_flatmap_func_2(z):
                return collect_even_numbers(z + 1)

            return collect_even_numbers(y + 1).flat_map(_donotation_flatmap_func_2)

        return collect_even_numbers(x + 1).flat_map(_donotation_flatmap_func_1)

    return collect_even_numbers(init + 1).flat_map(_donotation_flatmap_func_0)
```


# Design Decisions

## Lambda Trace

### The Problem: Opaque Stack Traces

Reactive streams are built in two distinct phases:

* **Composition Time** - when the stream is defined by chaining operators.
* **Execution Time** - when values flow through the stream.

Standard Python tracebacks only capture the execution stack. While this identifies where an exception was ultimately raised, it does not reveal where the corresponding operators were added to the stream.

For example:

```python
from guzzi_do import do
import guzzi_single as gs

@do()
def gen_error():
    _ = yield from gs.from_value("hello 1")
    _ = yield from gs.from_value("hello 2")
    raise Exception("hello exception")


# Stream composition
source = gen_error()

# Stream execution
result = gs.run(source)
print(result)
```
If an exception occurs while executing the stream, the traceback primarily reflects the execution path, including the library's internal implementation.
It provides little insight into where the stream itself was composed.

```
Traceback (most recent call last):
  File "/home/mike/workspace/python/guzzi/src/guzzi_single/examples/fromvalue.py", line 15, in <module>
    result = gs.run(source)
  File "/home/mike/workspace/python/guzzi/src/guzzi_single/src/guzzi_single/single_tree/run.py", line 132, in run
    raise received_exception[0]
  File "/home/mike/workspace/python/guzzi/src/guzzi_single/src/guzzi_single/single_tree/operations/flat_map.py", line 35, in notify
    inner = self.func(notification.p_item)
  File "/home/mike/workspace/python/guzzi/src/guzzi_single/examples/fromvalue.py", line 9, in _donotation_flatmap_func_1
    raise Exception("velo exception")
Exception: hello exception
```

This becomes particularly challenging in larger applications where operators such as flat_map are nested or reused multiple times.
The execution traceback alone is often insufficient to determine which operator instance introduced the failing logic.


### The Solution: Lambda Trace (Composition Tracking)

Lambda Trace augments the standard Python traceback with composition stack information.

Whenever a composition operator such as flat_map is created, the current stack is captured and stored alongside the resulting observable.
If an exception later occurs during execution, these captured stack summaries are combined with the normal exception traceback and emitted through a dedicated logger.

```python
@do()
def gen_error():
    # When calling the flat_map operator, the frame stack - that is involved when `flat_map` is called - is persisted in the observable
    _ = yield from gs.from_value("hello 1")
    _ = yield from gs.from_value("hello 2")
    raise Exception("velo exception")

source = gen_error()

# The traceback, along with the persisted call stack, is logged to a dedicated logger
result = gs.run(source)
```

The logged output looks like this:

```
Lambda Traceback:
  File "/home/mike/workspace/python/guzzi/src/guzzi_single/examples/fromvalue.py", line 12
    source = gen_error()
  File "/home/mike/workspace/python/guzzi/src/guzzi_single/examples/fromvalue.py", line 8
    _ = yield from gs.from_value("hello 1")
  ~~~~~~
  File "/home/mike/workspace/python/guzzi/src/guzzi_single/examples/fromvalue.py", line 9
    _ = yield from gs.from_value("hello 2")
  ~~~~~~
  File "/home/mike/workspace/python/guzzi/src/guzzi_single/examples/fromvalue.py", line 10
    raise Exception("hello exception")
```

In this example, two flat_map operators are involved, so the Lambda Traceback contains three stack summaries:

The composition stack where the first flat_map was created.
The composition stack where the second flat_map was created.
The execution stack where the exception was raised.

Together, these form a composition-aware traceback that shows not only where the failure occurred, but also how the failing execution path was constructed. 
This makes it much easier to debug complex reactive pipelines by connecting runtime failures back to the code that assembled the pipeline.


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

The arguments `observers` and `args` traverse the tree from the root down to leaf of the Observable tree structure.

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
The above code will raise a `rx.internal.exceptions.SequenceContainsNoElementsError: Sequence contains no elements` error.

What happened?

1. The zip operator subscribes the first observable `left`.
2. The `left` observable subscribes observable `source`.
3. The observable `source` subscribes `just` observable, which schedules the element "3" on the `scheduler`. In case of an inactive `CurrentThreadScheduler`, the element "3" is sent before `subscribe` method of the `just` observable returns.
4. Element "3" is sent to `left` observer and then to `zip` observer
5. The `just` observable completes.
6. The `right` observable subscribes to `shared` observable, but does not receive any elements, and therefore raises a SequenceContainsNoElementsError exception.

### The Solution: Schedule items on a dedicated Trampoline

Guzzi proposes a dedicated Trampoline (specifically a LoopLikeScheduler called `item_scheduler`), on which the subscription of an `Observable` during a single task: The task traverses the observable tree through `subscribe` calls.
The items sent by the `Observable` sources must then be scheduled on subsequent tasks.
For example, the `just` source schedules a task on the `item_scheduler` that will emit the item "3".

This scheduler `item_scheduler` is integrated into the State object and propagated through the entire Observable tree.

```python
class BaseStateMixin(ABC):
    @property
    @abstractmethod
    def p_item_scheduler(self) -> LoopLikeScheduler:
        """
        schedule emission of items on dedicated trampoline
        to ensure that no items are emitted before subscription terminated
        """

    @abstractmethod
    def update_item_scheduler(self, scheduler: LoopLikeScheduler) -> Self: ...
```

A `LoopLikeScheduler` generalizes the concept of a `Trampoline` by only guaranteeing that the task are executed in order.

Furthermore, the scheduler `item_scheduler` is passed together with the item downstream.
A task executed on `item_scheduler` is like a lightning: It passes an item through the observable stream. 
If the observable involves backpressure (in this case the observable is called Flowable) the lighting continues backward down to the observable leafs, where new item are scheduled on the `item_scheduler`.

### Trampoline

In addition to `item_scheduler`, an additional `trampoline` scheduler is nested on each `item_scheduler` task.

This `trampoline`
* allows to limit the call stack depth
* eagerly produce a continuation certificate (that can be used to stop the contiunuation at a specific point in the code) instead of executing the rest of the code first
by scheduling the continuation code on the `trampoline`.

Scheduling tasks on `trampoline` does not alter the behavior of coordinated item emissions through `item_scheduler`.


### Default scheduler


## Create operator based on Singles

The `create` operator subscribes to the provided Single from guzzi_single package.

The Single operators `on_next`, `on_next_and_complete`, `on_completed` and `on_error` (define by guzzi_observable) can be used to call the appropriate Observer interface.


```python
import guzzi_single as gs
import guzzi_observable as go

@do()
def create_observable_source():
    yield from go.on_next(1)
    yield from gs.sleep(1)
    return go.on_next_and_complete(2)

source = go.create(create_observable_source())

# yields [1, 2]
result = go.run(source)
```

## Connect operator

```python
source = go.loop(0)

obs = source.zip((go.range(3))).share()

go.run(
    obs,
    loops=(source, obs)
)
```

## Synchronous vs. Asynchronous Share

### The Problem: Subscription Race Conditions

In a reactive system using a `item_scheduler`, there is a strict "Subscription Phase" followed by an "Emission Phase".
For a standard `share()` operator, if an observer attempts to subscribe *after* the Subscription Phase, they might miss the first messages.
In RxPy, this often leads to the "Missing First Message" problem.

In Guzzi, subscribing after the Submission Phase is avoided through how the state object is passed down the observable tree.
For example, a `flat_map` observable initiates the subscription of the inner observable only when the item is received from upstream.
However, when subscribing to an inner observable, the state object's `share_connections` is reset to an empty dictionary.
This way, the same `share` observable is interpretated as a new observable, leading to a new upstream ("upstream" relative to the share observable) subscription.

```python
import guzzi_observable as go

# guzzi.just is subscribed twice, even through it is behind a share() observable
shared = go.just(1).share()

source = go.zip((shared, guzzi.just(shared).flatten()))
go.run(source)
```

However, it is often desired to subscribe to a "hot" observable, whose subscription was initiated at a previous instance.
In this case, the subscription can be initiated at a arbitrary moment after the subscription phase.
For example, a chat server listening to new users must subscribe to the hot observable whenever a user requests for it.

### The Solution: Explicit Sharing Modes

Guzzi acknowledges that different use cases require different timing guarantees. It splits multicasting into two distinct behaviors:

1.  **Synchronous Share (`share`)**:
    *   **Behavior**: All downstream observers must subscribe during a single task of the dedicated `item_scheduler`.
    *   **Use Case**: When you have a fixed set of observers (like in a `zip`) and need 100% integrity from the first item.
    *   **Constraint**: Late subscriptions are treated as errors to prevent silent data loss.

2.  **Asynchronous Share (`HotSubject`)**:
    *   **Behavior**: Allows observers to subscribe to the `HotSubject` at any point after the subscription of the associated `connect` observable.
    *   **Use Case**: UI event streams or "hot" services where observers (like logging or monitoring) might attach and detach dynamically.
    *   **Implementation**: A `HotSubject` is initialized using `init` operator, and connected to a upstream source using the `connect` operator. The `init_and_connect` operator performs both operations at once.

The operator manages a dynamic list of observers that can grow after the upstream has been started.
The `init` observable extends the state object with a the dynamic list of observers that subscribed to a specific `HotSubject`.
The state is then propagated down the observable tree through the `arg` argument in the `subscribe` method.
After subscription, `init` removes the dynamic list.
Hence, the hot subject can only be used inside observables that are located in a child node of the observable tree.

The following example illustrates the use of a `HotSubject`.
The `HotSubject` can only be subscribed after it is initialize using the `init_and_connect` operator, defining the moment where it becomes "hot".
In this example, the subject is synchronously subscribed between item "1" and "2", resulting in that `tab` operator printing "2".


```python
import guzzi_sinlge as gs
import guzzi_observable as go


@do()
def run_hot_subject(hot_subject):
    yield from go.on_next(1)

    # subscribes to the hot subject
    # prints "2"
    yield from go.run(hot_subject.tab(print))

    yield from gs.sleep(1.2)
    return go.on_next_and_complete(2)


@do()
def init_stream():
    hot_subject = yield from go.init_hot_subject()

    return go.create(run_hot_subject(hot_subject)).init_and_connect(hot_subject)

source = go.create(init_stream())

# return [1]
result = guzzi.run(source) 
```

```python
import guzzi_sinlge as gs
import guzzi_observable as go


@do()
def run_hot_subject(hot_subject):
    yield from go.on_next(1)

    # subscribes to the hot subject
    # prints "2"
    yield from go.run(hot_subject.tab(print))

    yield from gs.sleep(1.2)
    return go.on_next_and_complete(2)


@do()
def init_stream():
    # A hot subject is an observable whose underlying observer is created through the `init` operator,
    # and propagated down to the leafs of the observable tree.
    # It is created using the `init_hot_subject` function, which returns a guzzi_single.
    # Internally, the hot subject serves as a key to retrieve the corresponding observer from the dictionary within the state.
    # To do so, a unique ID must be attached to the hot subject.
    hot_subject = yield from go.init_hot_subject()

    return go.create(run_hot_subject(hot_subject)).init_and_connect(hot_subject)

source = go.create(init_stream())

# return [1]
result = guzzi.run(source) 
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

Guzzi introduces a **Continuation Certificate** to enforce the "conversation of continuity", ensuring there is at least one active task - either scheduled on a scheduler or currently executed - at all times.

This concept is build around two mechanisms:

* A continuation certificate is obtained when a task is scheduled on a scheduler
* Every task (a function) must return a continuation certificate when called.

The only way to return from a task is to obtain a certificate from scheduling task.

``` python
def add_three(num=num):
    n_num = num + 3

    # A task must return a continuation certificate, which is obtained by scheduling the next task.
    c = scheduler.schedule(next_task)
    return c

task = guzzi_scheduler.create_task(add_three)
```

If a task fails to return a valid continuation certificate, a exception is raised.

A continuation certificate can only be consumed once.

``` python
scheduler = guzzi_scheduler.init_event_loop_scheduler()

c = scheduler.schedule(task)

c.consume()
# Raises an exception as the certificate has already been consumed
c.consume()

```

#### Quaratine

The `SubscriptionResult` returns when subscribing to an observable contains a continuation certificate, meaning at least one task is scheduled in the process of subscription at every moment.

```python
state, result = observable.subscribe(state, observer, args)

# the result contains a valid continuation certificate
result.certificate
```

By keeping this single certificate in **quarantine**, the system is "one certificate short" during the lifecycle of an `Observable` execution.
This certificate is only released when the `Observable` completes or errors.
This ensures that the some tasks are executed or scheduled until the `Observable` terminates, prevening silent stalls from happening.

The sequence of scheduled tasks whose existence is guarantee by the continuation certificate is called an *execution chain*.

#### Observable vs. Flowable

A certificate is returned when completing or erroring an observer for both Observable and Flowable.
However, sending a item to the observer in case of an `Observable` does not return a certificate, whereas a certificate is returned for a `Flowable`.


#### Virtual Count

Multiple continuation certificates can be merged into one continuation certificate.
To ensure preservation of these certificates, a counter `virtual_count` is maintained that counts the "virtual multiplicity" of the execution chain that the certificate references.

In the following example, two certificates of virtual counter 1 are merged into a certificate of virtual_count 3.

```
# Assume c1.virtual_count == 1 and c2.virtual_count == 1.
c3 = guzzi_scheduler.merge(c1, c2)

# prints "3"
print(c3.p_virtual_count())

# c1 and c2 are consumed after the merge, prints "True"
print(c1.p_is_consumed() and c2.p_is_consumed())
```

A single certificate can be split into two certificates using the `split` operator.

```python
import guzzi_scheduler as gs

# a certificate of virtual_count == 2 is split into two certificates of virtual_count == 1
c1, c2 = gs.split(c, (1, 1))
```

The virtual_count must be specified when subscribing to an observable, upon which a certificate is returned of the specified virtual_count.
Furthermore, when terminating an observable or flowable (through on_next_and_complete, on_completed or on_error calls), the calle must return the certificate of the same virtual_count.
In case of a flowable, the on_next call returns a certificate of the same virtual_count.

#### Virtual Count adaptation for share observable

The share observable subscribes upstream upon the first downstream subscription.
The continuation certificate returned from the upstream subscription must be split and returned for each downstream subscription, requiring the upstream certificate to contain "enough" virtual count to serve all downstream observers.
In fact, the virtual_count of the upstream subscription must be set equal to the sum of virtual_counts requested from the downstream observers.

On the other hand, when the share observer is terminated, a certificate (with virtual_count equal to the virtual_count requested at subscription) must be returned.
This certificate is obtained from merging the certificates returned when terminating all downstream observers.


```python
import guzzi_observable as go

# The share obserable subscribes to just with virtual_count == 2
shared = go.just(3).share()

source = go.zip((shared, shared))

# subscribe with virtual_count == 1
guzzi.run(source)      # returns [(3, 3)]
```

#### Asynchonous Index

To allow the creation of arbitrary number of certificates based on a specific active execution chain, an additional index called `async_index` is introduced.
A continuation certificate of a given `async_index` can produce (by consuming itself) as many continuation certificate of a lower `async_index`.
A `AsyncIndexTranslator` translates the higher indexed continuation certificates into as many lower indexed certificates.
This translator can then be used to recreate the original continuation certificate when providing all higher asnyc indexed continuation certificates.

```python
# consumes the certificate having async_index = 1
translator = AsyncIndexTranslator(cert)

cert1 = translator.increase(async_index = 2)
cert2 = translator.increase(async_index = 2)

translator.decrease(cert1)
translator.decrease(cert2)

# returns a new continuation certificate having async_index = 1
cert = translator.consume()
```

#### Asynchronous Index adaptation for `HotSubject`s

Compared to the share operator, a `HotSubject` can be subscribed an arbitrary number of times.
The `AsyncIndexTranslator` can be used to produce a certificate for every subscription.
When the `HotSubject`'s source terminates, it can reproduce the origianl certificate (with a higher async_index) by consuming the translator with the certificates obtained from terminating the downstream observers.


```python
import guzzi_sinlge as gs
import guzzi_observable as go

hot_subject = go.init_hot_subject()

@do()
def run_hot_subject(hot_subject=hot_subject):
    yield from go.on_next(1)

    # The HotSubject is subscribed with async_index == 0
    yield from go.run(hot_subject.tab(print))

    yield from gs.sleep(1.2)
    return go.on_next_and_complete(2)

# the async_index is decreased by once, hence `create` operator is subscribed with the async_index == 1
source = go.create(run_hot_subject).init_and_connect(hot_subject)

# subscribes source with async_index == 0
result = go.run(source) 
```

Another example is shown belows:

```python
import guzzi_sinlge as gs
import guzzi_observable as go

hot_subject = go.init_hot_subject()

# go.range(3) is subscribed with asnyc_index == 1
source = go.range(3).connect(hot_subject).merge(

    ## hot_subject is subscribed with async_index == 0
    go.single(hot_subject).flatten(),

).init(hot_subject)

# Subscribes source with async_index == 0
# results in [0, 1, 2]
result = go.run(source) 
```

#### Asynchronous Index adaptation for `mutex` single

This technique can be used to introduce an asynchronous mutex.
In the following example, a mutex is acquired twice during subscription.
However, since both subscription accesses the same data, one of them must be stalled until the other subscription releases the data again.
To do so, a continuation certificate must be provided.

```python
import guzzi_single as gs

mutex = gs.init_mutex(3)

s1 = mutex.acquire(lambda s: (s+1, s))
s2 = mutex.acquire(lambda s: (s+1, s))

guzzi.run(s1.zip(s2).init(mutex))
```

#### Discovery and Assignment

The two indices `virtual_count` and `async_index` require the correctly setting their values throught the observable tree.
Specifically, the `share` observable must subscribe upstream the moment the first observer subscribes.
However, the upstream subscription depends on two indices of all subscribing observers.

```python
# The virtual count must be set to 2 when the first downstream observable subscribes to the share observable
shared = guzzi.just(3).share()

guzzi.run(shared.zip(shared))
```
To ensure correct index numbers, the observable tree is traverse twice before traversing it when subscribing.

1. Discovery traversal - Find how many times the share observable is subscribed
2. Assignment traversal - Preassign the `virtual_count` and `async_index` for every `share` observable, such that the correct indices are progagated upstream when the first observer subscribes. The `virtual_count` is set to the sum of the upstream `virtual_count` values, whereas the `async_index` is set to the largest upstream `async_index` value.

```python
import guzzi_sinlge as gs
import guzzi_observable as go

hot_subject = go.init_hot_subject()

shared = go.range(3).share()

# the share observable is subscribed with async_index == 0 and async_index == 1
# It automatically introduces a AsnycIndexTranslation between the `init` and `share` observable.
source = shared.connect(hot_subject).merge(
    shared
).init(hot_subject)

result = go.run(source) 
```

#### ContCert Logging

##### The Problem: Finding the origin of a broken Execution

Every scheduler in Guzzi verifies that a task returns a valid continuation certificate (ContCert). If a task returns an invalid, already-consumed, or otherwise inconsistent certificate, the scheduler raises an error

Unfortunately, the point where this verification fails is rarely the place where the actual bug was introduced. In practice, the scheduler only discovers that the execution chain has already been broken.

A conventional traceback therefore provides limited information. It typically points to:

* the scheduler that detected the invalid certificate,
* not the code that created the certificate,
* nor the code that created the task that returned it.

For complex reactive pipelines, this makes continuation leaks difficult to diagnose.

##### Solution: Coomposition-Aware Certificate Tracebacks

To make continuation-related failures easier to debug, every continuation certificate records its origin.

Whenever a certificate is created, Guzzi captures the current stack summary. Likewise, every scheduled task stores the stack summary corresponding to where the task itself was created.

If a scheduler later detects an invalid continuation certificate, the logger combines all available information into a single diagnostic report containing three independent stack traces:

Certificate creation – where the continuation certificate originated.
Task creation – where the task that returned the certificate was scheduled.
Verification failure – where the scheduler detected that the returned certificate was invalid.

This is analogous to the Lambda Trace mechanism described earlier. Lambda Trace connects an execution failure back to the code that composed the observable pipeline, whereas ContCert Logging connects a continuation failure back to the code that created both the certificate and the task responsible for returning it.

The following example illustrates this behavior.

```python
import logging
from guzzi_contcert import capture_stack_summary
from guzzi_contcert.errors import ErrorTrace
import guzzi_scheduler as gs

error_logger = logging.getLogger()

s = gs.init_contained_trampoline(error_logger=error_logger, async_index=0)

def callable():
    match cert := s.acquire_certificate(
        virtual_count=1,
    ):
        case ErrorTrace():
            raise Exception("Unexpected Error")
        case _:
            pass

    # Force the consumption of the Continuation Certificate by calling the `consume` method.
    # This will result in error when returning the consumed certificate back to the scheduler.
    _ = cert.consume(
        virtual_count=1, async_index=0,
        stack=capture_stack_summary(),
    )

    return cert


task = gs.init_task(
    callable=callable,
    virtual_count=1,
    async_index=0,
    cancellation=None,
)

_ = s.run(
    task,
)
```
The scheduler detects that the returned certificate has already been consumed and logs the following diagnostic report.

```
ContCert Traceback (creation -> failure):

ContCert created at:
  File "/home/mike/workspace/python/guzzi/src/guzzi_scheduler/examples/trampoline.py", line 39
    _ = s.run(
  File "/home/mike/workspace/python/guzzi/src/guzzi_scheduler/src/guzzi_scheduler/schedulers/trampoline.py", line 149
    cert = self.schedule(
  File "/home/mike/workspace/python/guzzi/src/guzzi_scheduler/src/guzzi_scheduler/schedulers/trampoline.py", line 85
    return gc.init_atomic_contcert(

Exception raise after returning from task:
  File "/home/mike/workspace/python/guzzi/src/guzzi_scheduler/examples/trampoline.py", line 32
    task = gs.init_task(

Exception raised at:
  File "/home/mike/workspace/python/guzzi/src/guzzi_scheduler/examples/trampoline.py", line 39
    _ = s.run(
  File "/home/mike/workspace/python/guzzi/src/guzzi_scheduler/src/guzzi_scheduler/schedulers/trampoline.py", line 157
    self._loop()
  File "/home/mike/workspace/python/guzzi/src/guzzi_scheduler/src/guzzi_scheduler/schedulers/trampoline.py", line 58
    match result := self._execute_task(next_task):
  File "/home/mike/workspace/python/guzzi/src/guzzi_scheduler/src/guzzi_scheduler/instant_scheduler.py", line 38
    return cont_cert.consume(

The certificate has already been verified.
```

Instead of merely indicating where the scheduler discovered the problem, the report reconstructs the complete lifecycle of the continuation certificate—from its creation, through the task that propagated it, to the point where the invalid state was detected.

This significantly reduces the effort required to debug continuation leaks, especially in deeply nested reactive pipelines where the code creating a certificate, the code returning it, and the scheduler verifying it may all be separated by many layers of abstraction.


## Cancellation Mechanism

There are two concellation concepts implemented in guzzi; `Cancellation` for the schedulers and `Cancellable` for sinlges, observables, and flowables.
A Cancellation is shared object that holds the information if a task is cancelled.
A Cancellable is an object that can be called to cancel a task.

### Cancellation

The `Cancellation` interface is defined in @src/guzzi_scheduler/src/guzzi_scheduler/cancellation.py:

```python
class Cancellation(ABC):
    """Used to cancel a task scheduled on a rxscheduler."""

    @abstractmethod
    def is_cancelled(self) -> ContCert | None: ...
```

### Cancellable

For Singles, Observables and Flowables, the cancellation must be implemented in form of a `cancel` method.

The upstream obserable nodes stop the continuation by using the provided ContCert object.

```python
class Cancellable(ABC):
    @abstractmethod
    def cancel(self, certificate: ContCert):
        ...
```

<!-- ## Notification -->
<!---->
<!-- The classes OnNext, OnCompleted and OnError are derived from a Notification base class. -->


## Flatmap

The flat_map operator subscribes to each observable received from the upstream observable.

The following `from_` source emits two Observables which get flattened into a single Observable using `flat_map`:

```python
guzzi_observable.from_([
    guzzi_observable.single(1),
    guzzi_observable.single(2),
]).flat_map(lambda v: v)
```

The state used for subscribing to the inner Observable is derived from the state object provided to the subscribe function of the flat_map observable:

* item_scheduler is updated with the notification's item_scheduler 
* the share observers dictionary is emptied


## Mulcasting

### Problem: Flatten initializes a new State object



Shared observables does not propagate through the `flat_map` operator, because the state objects that contains the shared observers is reinitialized for each received item.

The following example assumes a shared source `source` that emits sharable inner observables:

```python
# observable emitting sharable observables
source = ...

first = source.flat_map(lambda v: v)
second = source.flat_map(lambda v: v)

first.zip(second)
```

However, because the state object is reinitialized for each items send by `source`, inner observables are not shared.
This has the consequence that zip operation receives items for two distinct subscribed observables.



# Guzzi Single versus asyncio

## From asyncio to guzzi_single

Claim: Async functions can be written using Guzzi Singles with the do notation

| asyncio | guzzi_single
|-|-
| async def | @do() def
| await | yield from
| `asyncio.Future` / `Task` | `Single[S, A, U, E]` |

### Example

The following `asyncio` code:

``` python
from asyncio import sleep

async def compute_value() -> int: ...

async def delay_computation():
    await sleep(1)
    result = await compute_value()
    await sleep(1)
    return result

source = delay_computation()
```

translates to `guzzi_single` as follows:


```python
from guzzi_do import do
from guzzi_single import sleep, from_
from guzzi_single.typing import Single

def compute_value() -> Single[State, SubscribeArgs, int, Exception]: ...

@do()
def delay_computation():
    yield from sleep(1)
    result = yield from compute_value()
    yield from sleep(1)
    return from_(result)

source = delay_computation()
```

Under the hood, yield from expressions inside @do() decorated functions are transformed into chained .flat_map() calls.

```python
from guzzi_do import do
from guzzi_single import sleep
from guzzi_single.typing import Single

def compute_value() -> Single[State, SubscribeArgs, int, Exception]: ...

source = sleep(1).flat_map(
    lambda _: compute_value().flat_map(
        lambda result: sleep(1).flat_map(
            lambda _: from_(result),
        ),
    ),
)
```
Note that all operations in `delay_computation` are contained inside the function provided to the `flat_map` operation.


```python
source = sleep(1).flat_map(...)

# 
mapped = source.map(lambda v: v+1)
```

## Inversion of Control

Beyond standard sequential awaiting, guzzi_single allows the continuation of an asynchronous computation to be injected later through the subscription mechanism.

```python
from guzzi_single import from_, run

# 1. Define source blueprint
source = from_value(10)

# 2. Compose additional stages later
mapped = source.map(lambda v: v + 1)
```

The source does not decide what happens after producing its value.
Instead, downstream operators (map, flat_map, etc.) contribute their own continuation, which is wired together only when the pipeline is subscribed.
Each operator contributes a continuation without modifying the upstream computation, allowing independent pipeline stages to be composed declaratively rather than by manually threading callbacks or higher-order coroutines through the code.

In traditional asyncio, achieving similar extensibility typically requires passing the continuation explicitly as a callback or wrapping the computation in a higher-order coroutine:

```python
async def apply_pipeline(then_cb):
    # Apply some computation
    source_val = await ...

    # Eager imperative execution
    await then_cb(source_val)
```

With guzzi_single, this inversion of control is built into the abstraction.

The analogy, however, only holds when the callback is invoked as the final step of the coroutine.
If the callback participates in computing the coroutine's return value, it becomes part of the coroutine's semantics rather than an externally supplied continuation.

```python
async def apply_pipeline(then_cb):
    source_val = await ...

    # The callback determines the coroutine's result.
    return await then_cb(source_val)
```

In this version, the coroutine's result depends on the callback itself.
The callback is no longer merely a continuation attached to the computation—it becomes an integral part of the computation.
Consequently, there is no direct correspondence to a `guzzi_single` source, whose responsibility is only to produce a value while leaving downstream processing to the subscribed pipeline.


## Traceback Comparison

# Todo

- `subscribe` should not be called, `run` should be called once
