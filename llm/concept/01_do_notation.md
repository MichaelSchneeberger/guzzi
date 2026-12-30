# Async vs. Monadic do Notation

This sections discusses the async and monadic do notation, excessively used in examples and documentation of the `guzzi` framework.
Both notations are very useful to turn nested `flat_map` code much more readable.

The following example illustrates such a use case.

```python
from guzzi_flowable import from_value, sleep, from_error

def retrieve_single(n): ...

def delay_1_second(n):
    def retrieve_externally(m):
        def handle_result(r):
            if r.ok:
                return from_value(r.value)
            else:
                return from_error(r.error)
        return retrieve_single(n).flat_map(handle_result)
    return sleep(seconds=1).flat_map(retrieve_externally)
source = from_value(3).flat_map(delay_1_second)
```

Multiple nested functions used by the `flat_map` operations makes the code hard to read.

The async and monadic do notation are syntatic sugar that converts a more readible notation into nested `flat_map` calls.

## Await Operation

The `guzzi` Flowable implements the `__await__` dunder method that allows to await the items of a `guzzi` Single (i.e. an Observable that emits exactly one item).

```python
async def retrieve_from_single():
    n = await from_value(3)
    _ = await sleep(seconds=1)
    r = await retrieve_single(n)
    if r.ok:
        return from_value(r.value)
    else:
        return from_error(r.error)
```

The awaiting syntax allows to delay the execution of the code that follows the `await` instruction.
Specifically, the code that follows `n = await from_value(3)` is only executed once the `from_value` Single returns the item `n`, equivalent to calling the `delay_1_second` method.

Internally, Python `async` functions operate on a pointer that points to the instruction that is currently awaited.
Once the `guzzi` Single receives the item, the pointer advances to the next `await` instruction (or the end of the function).

The usage of pointer limits the application of this mechanism to Flowables.
Flowables possibly emit multiple items, resulting in simultanous passes through the `retrieve_from_single` async function.
This would require multiple pointers tracking each item, which is not possible in Python.
Therefore, the async approach cannot be used with `guzzi` Flowables.


## Monadic do operation

The python package `guzzi_do` introduces Haskell-like do-notation in Python based on decorator and the yield instruction.
It can be used with all Python objects that implement a `flat_map` method (similar to the `__await__` dunder method for the async framework).

```python
@do()
def retrieve_from_single():
    n = yield from from_value(1)
    _ = yield from sleep(seconds=n)
    r = yield from retrieve_single(n)
    if r.ok:
        return from_value(r.value)
    else:
        return from_error(r.error)
```

The function `retrieve_from_single` would define a generator emitting Flowables.
The macro `do()` operates on the AST of `retrieve_from_single` and rewrites the function to the example shown in the beginning of this section.
The advantages of rewriting the AST instead of relying on a pointer (as it is the case with async) is that it also works with Flowables.

The following example, the `retrieve_flowable` is called for each item in the range `range(3)`.

```python
from guzzi_flowable import from_range, delay, from_value, from_error

@do()
def retrieve_from_flowable():
    n = yield from from_range(3)
    _ = yield from delay(seconds=n)
    r = yield from retrieve_flowable(n)
    if r.ok:
        return from_value(r.value)
    else:
        return from_error(r.error)
```

The limitation of using the do operations is that loops like `while` and `for` are not allowed inside a `do` decorated function.
Loops must be implemented by recusively method calling.

The following code snippets illustrate how a `for` loop using Singles can be translated to a recursive method call based on Flowables.

```python
async def retrieve_from_single():
    acc = []
    for n in range(3):
        _ = await sleep(seconds=n)
        r = await retrieve_single(n)
        if r.ok:
            acc.append(r.value)
        else:
            return from_error(r.error)
    return from_value(acc)
```

The recursive method call is based on an auxilliary function `inner` that is called for each incremented value `n`.


```python
def retrieve_from_single():
    @do()
    def inner(acc, n):
        _ = yield from sleep(seconds=n)
        r = yield from retrieve_flowable(n)
        if r.ok:
            n_acc = acc + [r.value]
            return inner(n_acc, n+1)
        else:
            return from_error(r.error)
    return inner([], 0)
```
