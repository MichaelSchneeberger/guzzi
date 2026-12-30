# Continuation Certificate

Guzzi uses a **Continuation Passing Style (CPS)** to propagate data through the pipeline. Every operator is responsible for "continuing" the execution by calling the next observer or scheduling a new task.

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

#### Quaratine Analogy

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
