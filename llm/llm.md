*Guzzi* (named after the Italian motocycle) is a Python project that builds upon and improves the reactive observable pattern (as in RxPy) to make it more:

* reliable - silent stalls are eliminated through a runtime continuation certification mechanism, making the framework scalable; violations are logged without stopping the operation
* deterministic - states are strictly passed through the subscription method call, rendering observables as stateless blueprints
* user-friendly - raised exceptions are furnished with additional composition stack information to facilitate debugging complex reactive pipelines

# Foundations

 An observable is a tree structure that is traversed by calling subscrption method `subscribe`.
 For example, the `zip` observable traverses its upstream observables by calling the `subscribe` method on each of them.
 A source observable represents the leaf of the tree, whereas the observable of the last operation is the root of the tree.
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
