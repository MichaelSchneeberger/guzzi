I want to create a python project called "guzzi" (like the italian motocycle) that implements the reactive observable pattern similar to rxpy. However, it improves rxpy as follows.

# Foundations

An observable can be though as a tree, which can be traverse by calling the `subscribe`. For example, the `zip` observable traverses its upstream observables by calling the `subscribe` method on each upstream observable.
A source observable represents the leave of this tree.

# Improvements compared to rxpy

## State Object


```python

def unsafe_subscribe(
    self,
    state: State,
    observer: Observer,
    args: SubscribeArgs,
) -> tuple[S, SubscriptionResult]:
```

## Synchronize Item Emissions

### Problem Description

Rxpy has the problem of missing a message when subscribing to an observable. This is especially true when working with the shared operator. This can be demonstrated by the following example:

``` python
scheduler = CurrentThreadScheduler()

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

### Proposed Solution

Guzzi proposes a dedicated Trampoline whose first task traverses the observable tree through `subscribe` call. The subsequent tasks then initiate the emmision of the items. For example, the `just` source schedules a task on the dedicated Trampoline that will emit the item "3".

## Lambda Trace

## Continuation Certificate-
