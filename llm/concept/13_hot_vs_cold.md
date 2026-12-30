# Hot vs. Cold



A cold observable is an observable whose child nodes get subscribed within the same subscription process that subscribes to the cold observable itself.
A cold observable can be turned hot by forking.

A similar concept can be established for `guzzi_single`, where the hot Single takes the role of asyncio Task.
Subscribing to a hot Single is equivalent to awaiting a asyncio task.

In classic rx, a cold observable can turn into a hot observable the moment it is shared among multiple downstream observers.
This is because the underlying observable is subscribed the moment the first downstream observer is subscribing.
Subsequent downstream subscriptions may occur only after items were already sent by the underlying observable.
This introduces a somewhat ambiguous behavior.
For example, if the subscription of the underlying observable is performed on a separate thread, it becomes unpredictable if the subsequent downstream subscription happen before or after the first item is emitted.

In `guzzi`, two different kind of "share" operators are defined.
In both cases, a Subject is produced, which only holds an `id: int` and defines a subscribe function.
All other data (like the list of subscribed downstream observers) are persisted in the state or subscription argument provided to the `subscribe` function.

* Cold "share" - will always keep a cold observable cold.
  Persists data (like the list of subscribed downstream observers) to the state.
  If the state object does not contain subscribed downstream observers for a given `id`, the underlying observable is subscribed.
  Therefore, the behavior of the shared observable depends on the state object and not on the share observable object itself.
  A subscription at a later point in time (e.g., subscribing the observable returned by the `flat_map` function) is done with a new state, initiating a new upstream subscription.

  A `SharedContext` is introduced to ensure a unique ID for each Subject.

    ``` python
    @do()
    def gen_shared_example(source):
        subject = yield from gs.share(source)

        result = gs.zip(subject, subject)
        return gs.shared_contex(result)

    gs.run(gen_shared_example())
    ```

* Hot "share" - the upstream subscription is initiated when the Subject is created instead of the first downstream subscription.
  Persists data (like the list of subscribed downstream observers) to the subscription argument.
``` python
    @do()
    def gen_shared_example(source):
        subject = yield from gs.create_task(source)

        v = yield from subject
```

In Guzzi, subscribing after the Subscription Phase is avoided through how the state object is passed down the observable tree.
This ensures that a cold observable remains cold even when sharing it among multiple downstream observers.
But what happens when subscribing to a shared observable after the Subscription Phase?
For example, a `flat_map` observable initiates the subscription of the inner observable only when the item is received from upstream.
In this case, the state object used for the subscription of the inner observable is different to 


However, when subscribing to an inner observable, the state object's `share_connections` is reset to an empty dictionary.
This way, the same `share` observable is interpretated as a new observable, leading to a new upstream ("upstream" relative to the share observable) subscription.





# The Problem: Subscription Race Conditions

In a reactive system using a `item_scheduler`, there is a strict "Subscription Phase" followed by an "Emission Phase".
For a standard `share()` operator, if an observer attempts to subscribe *after* the Subscription Phase, they might miss the first messages.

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
