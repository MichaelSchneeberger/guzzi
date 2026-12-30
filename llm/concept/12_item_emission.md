# Item Scheduler

The **Execution Time** of a reactive stream (which follows the **Composition Time**) can be further split into two phases:

* **Subscription Phase** - starts when the `subscribe` method of the root Flowable is called - typically from the `run` method or the `flat_map` operator-, and ends when the `subscribe` method call returns.
* **Item Emission Phase** - when Flowables of the tree emit items.

**Contract**: A Flowable can only emit items after the subscription phase is finished.

This ensures synchronization between the sources and the sinks of the stream.
The following section describes what can go wrong without this contract.

## The Problem: Missing Items when subscribing

Rxpy has the problem of missing messages when subscribing to a share Observable.
This can be demonstrated by the following example:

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

## The Solution: Schedule items on a dedicated Item Scheduler

Guzzi proposes a dedicated Item Scheduler called `item_scheduler`, that sequentially subscribes and emits items.
The subscription is performed within a task executed by `item_scheduler`.

the emission of items after the subscription phase finishes.
For example, the `just(3)` source schedules a task on the `item_scheduler` that will emit the item "3".
This behavior is implemented by convention; every Flowable source must comply with this convention without it being enforced by the framework itself.
Downstream Flowable may report an error on the dedicated error_logger when a notification is received before the subscription phase ended.

This scheduler `item_scheduler` is integrated into the State object provided when calling the `subscribe` method of a Flowable.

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

# Trampoline

In addition to `item_scheduler`, an additional `trampoline` scheduler is nested on each `item_scheduler` task.

This `trampoline`
* allows to limit the call stack depth
* eagerly produce a continuation certificate (that can be used to stop the contiunuation at a specific point in the code) instead of executing the rest of the code first
by scheduling the continuation code on the `trampoline`.

Scheduling tasks on `trampoline` does not alter the behavior of coordinated item emissions through `item_scheduler`.


# Default scheduler



This is ensured using a dedicated scheduler called `item_scheduler`.
The subscription phase happens within a single task scheduled on that scheduler.
Upon subscription, source Flowables schedule the emission of the first item on that scheduler.


## Who/Why schedule new task at source/sink?

Avoid reciving the next item when processing a new item request.
What about the inverse? Reciving a new request while processing the new item.
The problem seems symmetrical.

Problem for fan-in and fan-out nodes: Scheduling the new item must happen on the item scheduler that sent the last item.

What if we get rid of it? And let sources and link optionally schedule new task on the current scheduler.


