# Foundations

The following section summarize the foundations of reactive programming.
They are tailored to the `guzzi` framework, but equially apply to any reactive framework that is based on Observables.
The terms Flowables and Observables can be used interchangably in this section.

## Tree structure analogy

A Flowable stream can be thought of as a tree structure, where the Flowable represents the root node and the Flowables, from which the root Flowable is build from, represent the child nodes.
A source Flowable represents a leaf in this tree structure.

In the following example, the `zipped` Flowable consists of the following nodes:

* root node "zip"
* child node "filter" (i.e., the root node of `filtered`)
* child node "range" (i.e., the root node of `source_2`)
* child node "from_" (i.e., the root node of `source_1`)

```python
from guzzi_flowable import from_iter, from_range, zip

source_1 = from_iter([1, 2, 3])
source_2 = from_range(4)
filtered = source_2.filter(lambda v: v <= 3)
zipped = zip([source_1, filtered])
```

To simplify the notation, we say "`filtered` is the child node of `zipped`" even though `filtered` is a subtree structure of `zipped`.

The parent Flowables are refered to as downstream Flowables, whereas child Flowables are called upstream Flowables.
For example, the `source_2` is an upstream Flowable of `filtered`, and `zipped` is a downstream Flowable of `zipped`.

An Observer object is provided to the upstream *Flowable* when calling the `subscribe` method.
For example, `zipped` subscribes to `filtered` and `source_1` with a zip *Observer* object.
A Flowable *terminates* if its underlying Observer is either completed or errored.

In guzzi, the subscription of a Flowable tree is initiated through the `run` method.

```python
from guzzi_flowable import run

result = run(zipped)
```

The `run` method subscribe to the `zipped` Flowable with an Observer that collects the received items and returns it in `result`.
The `zipped` Flowable propagates the subscription upstream by calling the `subscribe` method of `filtered` and `source_1`.
This subscription mechanism traverses the entire tree structure before returning from the first `subscribe` method call on `zipped`.

## Fan out Flowables

The tree analogy falls a bit short, because some Flowables fan out.
For example, the `share` operators emit items to multiple Flowables.
In the following example, the `merge` Flowable subscribes twice to the same Flowable `shared`.

```python
shared = share(from_range(3))
merged = merge([shared, shared])
```

In this case, multiple downstream Flowables subscribe to the same Flowable.
However, only the first `subscribe` call to `shared` leads to the `subscribe` call of its upstream Flowable `from_range`.

