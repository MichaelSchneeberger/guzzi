# Dead lock prevention

## Task example

```python
async def source1(task2: Task):
    await task2


async def source2(task1: Task):
    await task1


async def create():
    task1 = await gs.create_task(source1())
    task2 = await gs.create_task(source2())

    # do something else
    # ...

    # task1 remembers the value in case that the source has already completed
    result = await task1
```
