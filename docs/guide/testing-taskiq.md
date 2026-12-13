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

When you send a task through `InMemoryBroker` with `.kiq()`, the broker
finishes `post_send` before it starts `pre_execute` in both modes.
If a custom `kick()` fails after accepting a message, `post_send` still runs
in the sender's context before the error reaches the caller. The broker
finishes the accepted work in the background.

### Run tasks inline

```python
broker = InMemoryBroker(await_inplace=True)
```

With this setting, `await parse_int.kiq("11")` waits for execution to finish.
Async tasks run in the caller's asyncio task and context. Sync tasks run in
the thread pool with a copy of the current context.

### Wait for background tasks

With the default settings, call `wait_all()` before checking side effects.

```python
import pytest

from your_project.tkq import broker


@pytest.mark.anyio
async def test_parse_int_later():
    assert await parse_int_later("11") == 1
    await broker.wait_all()
```

`wait_all()` includes sends already in progress and retries enqueued by running
tasks. It raises the first unreported background callback error once, even
if the callback finished before the call. Cancelling the wait leaves accepted
tasks running. You can call `wait_all()` again.

Call `wait_all()` and `shutdown()` from outside the broker's sends and tasks.
Calling either from a task or send hook on the same broker raises `RuntimeError`.
You can exit `async with broker` without calling `wait_all()` first.
Shutdown waits for local retries by `SimpleRetryMiddleware` and
`SmartRetryMiddleware`. Retries scheduled through a separate schedule source
are outside the broker's control.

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
