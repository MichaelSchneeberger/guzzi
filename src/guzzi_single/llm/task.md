# Task

A task involves

* source
* task subject
* 


``` python
async def create():
    # start the task
    task1 = await gs.create_task(source)

    # do something else
    # ...

    # task1 remembers the value in case that the source has already completed
    result = await task1
```
