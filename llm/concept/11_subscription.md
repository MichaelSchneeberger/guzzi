# Subscription


## Subscription State

### RxPy

In RxPy, Observable objects are not always stateless blueprints.
They often store execution state internally, which leads to non-idempotent behavior: subscribing to the same Observable multiple times can yield different results.

The `share` operator is a primary example of this issue.
It maintains a reference to its upstream subscription and its list of downstream observers within the Observable instance itself.

```python
shared = rx.just(3).share()

rx.run(shared)      # returns [3]
rx.run(shared)      # returns [] - the internal state was mutated by the first run
```

This mutation breaks the expectation that an Observable is a reusable object.
In a complex system, this "one-time use" nature makes it difficult to compose and reuse streams safely.

### Externalized Subscription State

Guzzi enforces a strict separation between the **Flowable Definition** (the tree structure) and the **Execution State** (the runtime data). 

Instead of storing the active connections inside a share Observable, this state is externalized.
The `subscribe` method explicitly requires a Subscription State object that maintains the active connections.

```python
def subscribe(
    self,
    state: State,
    observer: Observer,
    args: SubscribeArgs,
) -> tuple[State, SubscriptionResult]:
```

The arguments of the `subscribe` method are structured as follows:

* State: The subscription state is pass through the entire Observable tree structure. To achieve this, every `subscribe` method must return the updated `State`.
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
