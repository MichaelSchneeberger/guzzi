# Async vs. generator syntax



# Task

``` python
@do()
async def create():
    # start the task
    task1 = yield from source.create_task()

    # do something else
    # ...

    # task1 remembers the value in case that the source has already completed
    result = yield from task1
```

# Lock
