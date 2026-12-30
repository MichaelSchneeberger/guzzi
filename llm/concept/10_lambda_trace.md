# Lambda Trace

`guzzi` streams like Singles and Flowables operate in two distinct phases:

* **Composition Phase** - when the stream is defined by chaining operators.
* **Execution Phase** - when items flow through the stream.

Standard Python tracebacks only capture the execution stack. While this identifies where an exception was ultimately raised, it does not reveal where the corresponding operators were added to the stream.

The following example illustrates how the traceback fails to indicate where the failing logic was introduced.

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


# The Solution: Lambda Trace (Composition Tracking)

The Lambda Trace augments the standard Python traceback with composition stack information.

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
