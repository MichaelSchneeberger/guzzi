# Multicast

A multicast is like an Observable except that it returns an element on an `on_next` notification.
This is expressed by the type variable `R` in the multicast `Observer`:

```python
class Observer[U, R, E](ABC):
    @abstractmethod
    def notify_next(
        self,
        notification: NotificationNext[U],
    ) -> R: ...

    @abstractmethod
    def notify_last(
        self,
        notification: NotificationTerminate[E],
    ) -> ContCert: ...
```

A multicast is used to share Flowables synchronously, ensuring that Flowable observers are fully passed to its subscribers before the first item is emitted.
Shared Flowables are sent over the Multicast to its subscribers:

* `to_flowable(multicast)` - is a function that converts a Multicast of Flowables `MultiCast[Flowable]` to a Flowable. The resulting Flowable emits the items of the Flowables received by the Multicast. The Multicast Observer subscribes to the incoming Flowables, buffers its 
* `multicast.on_event()` - is a Multicast operator that creates a new Multicast collecting the Flowables of the source and emitting an item for each item emitted by the inner Flowables.


A multicast can be though of as a stream of Flowables.
For example, when recording multiple signals through a low-level sensor, each measured quantity would represent a Flowable.
This set of Flowables is sent over the multicast to each subscribers.

Subscribers create a subscription object that is then returned from the `notify_next` call.
In this fashion, the source of the recording obtains a list of subscriptions, which can be activated via the `apply` method.

