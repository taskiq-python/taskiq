---
order: 10
---

# Testing with taskiq

Every time we write programs, we want them to be correct. To achieve this, we use tests.
Taskiq allows you to write tests easily as if tasks were normal functions.

Let's dive into examples.

## Preparations

### Environment setup

For testing you may not want to use an actual distributed broker. But still you want to validate your logic.
Since python is an interpreted language, you can easily replace your broker with another one if the expression is correct.

We can set an environment variable, that indicates that currently we're running in testing environment.

::: tabs

@tab linux|macos

```bash
export ENVIRONMENT="pytest"
pytest -vv
```

@tab windows

```powershell
$env:ENVIRONMENT = 'pytest'
pytest -vv
```

:::

Or we can even tell pytest to set this environment for us, just before executing tests using [pytest-env](https://pypi.org/project/pytest-env/) plugin.

::: tabs

@tab pytest.ini

```ini
[pytest]
env =
    ENVIRONMENT=pytest
```

@tab pyproject.toml

```toml
[tool.pytest.ini_options]
env = [
    "ENVIRONMENT=pytest",
]
```

:::

### Async tests

Since taskiq is fully async, we suggest using [anyio](https://anyio.readthedocs.io/en/stable/testing.html) to run async functions in pytest. Install the [lib](https://pypi.org/project/anyio/) and place this fixture somewhere in your root `conftest.py` file.

```python
@pytest.fixture
def anyio_backend():
    return 'asyncio'
```

After the preparations are done, we need to modify the broker's file in your project.

@[code python](../examples/testing/main_file.py)

As you can see, we added an `if` statement. If the expression is true, we replace our broker with an inmemory broker.
The main point here is to not have an actual connection during testing. It's useful because inmemory broker has
the same interface as a real broker, but it doesn't send tasks actually.

## Testing tasks

Let's define a task.

```python
from your_project.tkq import broker

@broker.task
async def parse_int(val: str) -> int:
    return int(val)
```

This simple task may be defined anywhere in your project. If you want to test it,
just import it and call as a normal function.

```python
import pytest
from your_project.tasks import parse_int

@pytest.mark.anyio
async def test_task():
    assert await parse_int("11") == 11
```

And that's it. Test should pass.

What if you want to test a function that uses task. Let's define such function.

```python
from your_project.tkq import broker

@broker.task
async def parse_int(val: str) -> int:
    return int(val)


async def parse_and_add_one(val: str) -> int:
    task = await parse_int.kiq(val)
    result = await task.wait_result()
    return result.return_value + 1
```

And since we replaced our broker with `InMemoryBroker`, we can just call it.
It would work as you expect and tests should pass.

```python
@pytest.mark.anyio
async def test_add_one():
    assert await parse_and_add_one("11") == 12
```

### Unawaitable tasks

When a function calls an asynchronous task but doesn't await its result,
it can be challenging to test.

In such cases, the `InMemoryBroker` provides two convenient ways to help you:
the `await_inplace` constructor parameter and the `wait_all` method.

Consider the following example where we define a task and a function that calls it:

```python
from your_project.tkq import broker

@broker.task
async def parse_int(val: str) -> int:
    return int(val)


async def parse_int_later(val: str) -> int:
    await parse_int.kiq(val)
    return 1
```

To test this function, we can do two things:

1. By setting the `await_inplace=True` parameter when creating the broker.
   In that case all tasks will be automatically awaited as soon as they are called.
   In such a way you don't need to manually call the `wait_result` in your code.

To set it up, define the broker as the following:

```python
broker = InMemoryBroker(await_inplace=True)
```

With this setup all `await function.kiq()` calls will behave similarly to `await function()`, but
with dependency injection and all taskiq-related functionality.
For async task functions, successful inline execution remains in the caller's
asyncio task and context. Sync task functions still run in the broker's thread
pool with a copy of the current `ContextVars`.
The normal middleware boundary is preserved in both execution modes: all
`post_send` hooks finish before `pre_execute` and the task body begin.
With `await_inplace=True`, the `kiq()` call also returns only after inline
execution completes.

2. Alternatively, you can manually await all tasks after invoking the
   target function by using the `wait_all` method.
   This gives you more control over when to wait for tasks to complete.

```python
from your_project.tkq import broker

@pytest.mark.anyio
async def test_add_one():
    # Call the function that triggers the async task
    assert await parse_int_later("11") == 1
    await broker.wait_all()  # Waits for all tasks to complete
    # At that time we can guarantee that all sent tasks
    # have been completed and do all the assertions.
```

`wait_all()` also surfaces the first pending background callback failure even
if that callback completed before `wait_all()` was called. The failure is
consumed after it is raised, so a later `wait_all()` only observes newer work.
Cancelling a `wait_all()` call cancels only that waiter; accepted executions
remain tracked and can be drained by a later call.
Calling `shutdown()` rejects new sends, performs the same drain, then closes
middleware, result backend, and executor resources. If shutdown is cancelled
while draining accepted work, it finishes that drain and cleanup before
propagating the cancellation.
Cancellation from a shutdown event, middleware, or result backend hook instead
propagates immediately. A later `shutdown()` resumes at the interrupted hook
without repeating completed cleanup, while calls after completed cleanup are
no-ops.
An invocation already running `pre_send` is part of that drain; a later
invocation is rejected before `pre_send` can produce side effects.
Both drain methods must be called by the external test or application lifecycle
owner. Calling `wait_all()` or `shutdown()` from a task or `post_send` hook
managed by the same broker raises `RuntimeError` instead of waiting on itself.

## Dependency injection

If you use dependencies in your tasks, you may think that this can become a problem for tests. But it's not.
Taskiq provides a way to set both first-level and local dependencies for dependency_resolution.

### First-level dependencies

If your dependency does not have a function -> this is what we can call a first-level dependency.

In order to override first-level dependency, you use the same method as to add it.

Use a method called `add_dependency_context` on the broker.
It sets first-level dependencies for dependency resolution based on the type.

---

Let's add a task that depends on `Path`.

::: tabs

@tab Annotated 3.10+

```python
from typing import Annotated
from pathlib import Path
from taskiq import TaskiqDepends

from your_project.tkq import broker


@broker.task
async def modify_path(some_path: Annotated[Path, TaskiqDepends()]):
    return some_path.parent / "taskiq.py"

```

@tab default values

```python
from pathlib import Path
from taskiq import TaskiqDepends

from your_project.tkq import broker


@broker.task
async def modify_path(some_path: Path = TaskiqDepends()):
    return some_path.parent / "taskiq.py"

```

:::

To test the task itself, it's not different from the example without dependencies, but we just need to pass all
expected dependencies manually as function's arguments or key-word arguments.

```python
import pytest
from your_project.tkq import broker

from pathlib import Path

@pytest.mark.anyio
async def test_modify_path():
    modified = await modify_path(Path.cwd())
    assert str(modified).endswith("taskiq.py")

```

But what if we want to test task execution? Well, you don't need to provide dependencies manually, you
must mutate dependency_context before calling a task. We suggest doing it in fixtures.

```python
import pytest
from your_project.tkq import broker
from pathlib import Path


# We use autouse, so this fixture
# is called automatically before all tests.
@pytest.fixture(scope="function", autouse=True)
async def init_taskiq_dependencies():
    # Here we use Path, but you can use other
    # pytest fixtures here. E.G. FastAPI app.
    broker.add_dependency_context({Path: Path.cwd()})

    yield

    # After the test we clear all custom dependencies.
    broker.custom_dependency_context = {}

```

This fixture will update dependency context for our broker before
every test. Now tasks with dependencies can be used. Let's try it out.

```python
@pytest.mark.anyio
async def test_modify_path():
    task = await modify_path.kiq()
    result = await task.wait_result()
    assert str(result.return_value).endswith("taskiq.py")

```

This should pass.

### Dependencies

To override dependencies that depend on some function you can use `broker.dependency_overrides` attribute.

For example you have a task that depends on function `get_async_session` that yields `AsyncSession`

::: tabs

@tab Annotated 3.10+

```python
from collections.abc import AsyncGenerator
from typing import Annotated

from pathlib import Path
from taskiq import TaskiqDepends

from your_project.database import AsyncSession
from your_project.tkq import broker

async def get_async_session(context: Annotated[Context, TaskiqDepends()]) -> AsyncGenerator[AsyncSession]:
    session = context.state.async_session

    try:
        yield session
    except:
        await session.rollback()
        raise
    else:
        await session.commit()

@broker.task
async def do_some_work(session: Annotated[AsyncSession, TaskiqDepends(get_async_session)]) -> None:
    result = await session.execute(select())
    # ...
```

@tab default values

```python
from pathlib import Path
from taskiq import TaskiqDepends

from your_project.database import AsyncSession
from your_project.tkq import broker

async def get_async_session(context: Context = TaskiqDepends()) -> AsyncGenerator[AsyncSession]:
    session = context.state.async_session

    try:
        yield session
    except:
        await session.rollback()
        raise
    else:
        await session.commit()


@broker.task
async def do_some_work(session: AsyncSession = TaskiqDepends(get_async_session)):
    result = await session.execute(select())
    # ...
```

:::

```python
import pytest

from your_project.database import AsyncSession
from your_project.tkq import broker

# We use autouse, so this fixture
# is called automatically before all tests.
@pytest.fixture(autouse=True)
def patch_broker_dependencies(
    session: AsyncSession
):
    # Here we override function get_async_session
    broker.dependency_overrides[get_async_session] = lambda: session

    yield

    # Here we clear the override (for something like session it is good idea)
    broker.dependency_overrides.pop(get_async_session)
```
