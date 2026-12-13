---
order: 2
---

# Available brokers

In this section we'll list officially supported brokers.

## InMemoryBroker

`InMemoryBroker` runs tasks in the current process. Async functions run on
the event loop and sync functions run in a thread pool. The default result
backend is `InmemoryResultBackend`.

The broker acts as both client and worker. At startup it runs client events,
worker events, middleware and the result backend, in that order. Repeating
`startup()` within the same cycle has no effect. If startup fails, the broker
attempts shutdown before propagating the original error.

`shutdown()` rejects new sends before `pre_send`. It waits for active sends,
callbacks and their local retries before closing the thread pool. It then
runs shutdown hooks in the same order as startup. A failing hook does not
skip the remaining hooks.
After cleanup, repeated calls to `shutdown()` have no effect. Use `startup()`
to start another cycle with a fresh thread pool.

Cancellation while waiting for tasks or the thread pool is deferred while
the broker drains work and closes the pool. If cancellation interrupts a
shutdown hook, call `shutdown()` again outside the cancelled scope to resume
at that hook. If closing the thread pool fails, retry `shutdown()` before
restarting the broker. Completed hooks will not run again.

## ZeroMQBroker

This broker uses [ZMQ](https://zeromq.org/) to communicate between worker and client processes.
It's suitable for small projects with only ONE worker process, because of the ZMQ architecture.

It publishes messages on the local port. All worker processes are reading messages from this port.
If you run many worker processes, all tasks will be executed `N` times, where `N` is the total number of worker processes.

::: caution Be careful!
If you choose this type of broker, please run taskiq with `-w 1` parameter,
otherwise you may encounter undefined behavior.
:::

To run this broker please install the [pyzmq](https://pypi.org/project/pyzmq/) lib. Or you can install taskiq with `zmq` extra.

::: tabs

@tab Only PyZMQ

```bash
pip install pyzmq
```

@tab Taskiq with ZMQ

```bash
pip install "taskiq[zmq]"
```

:::

## Async shared broker and shared tasks

This is also a special broker. You cannot use it directly. It's used to create shared tasks.
These tasks can be imported along with user defined tasks. To define a shared task please use this broker.

```python
from taskiq.brokers.shared_broker import async_shared_broker

@async_shared_broker.task
def my_task() -> bool:
    return True
```

To kiq this task you have two options:

- Explicitly define broker using kicker for this kiq;
- Add default broker for all shared tasks.

::: tabs

@tab Defining default broker

```python
from taskiq.brokers.shared_broker import async_shared_broker

async_shared_broker.default_broker(broker)
```

@tab using kicker

```python
await my_task.kicker().with_broker(broker).kiq()
```

:::


## MultiBroker

This broker combines multiple real brokers into one, so a single worker
can consume messages from all of them at the same time.
Every inner broker keeps its own connection and queue. The `MultiBroker`
only merges the listening and routes kicks.

This is useful when queues live in different clusters or even different
technologies (two RabbitMQ clusters, RabbitMQ and Kafka, etc.), but you
want a single worker deployment processing all of them.

### Usage

Tasks are registered on the `MultiBroker` itself and routed to inner
brokers with a `routing` mapping and the `queue_name` label:

```python
# broker.py
from taskiq import MultiBroker
from taskiq_aio_pika import AioPikaBroker, Queue

fast_broker = AioPikaBroker(
    "amqp://guest:guest@localhost:5672/",
    task_queues=[Queue(name="fast_tasks")],
)
slow_broker = AioPikaBroker(
    "amqp://guest:guest@localhost:5672/",
    task_queues=[Queue(name="slow_tasks")],
)
broker = MultiBroker(
    routing={"fast": fast_broker, "slow": slow_broker},
    default_routing_label="fast",
)
```

```python
# tasks.py
from my_project.broker import broker

@broker.task(labels={"queue_name": "fast"})
async def fast_task() -> None:
    ...

@broker.task(labels={"queue_name": "slow"})
async def slow_task() -> None:
    ...
```

With this setup a single worker command consumes messages from both queues:

```bash
taskiq worker my_project.broker:broker my_project.tasks
```

Messages without the `queue_name` label are kicked using the broker mapped
to `default_routing_label`. If no default label is configured, unlabeled
messages are rejected with an error.

Tasks cannot be registered on inner brokers directly: the `MultiBroker`
disables the `task` decorator of every broker it manages, so such mistakes
fail loudly instead of silently breaking task lookup in the worker.

### How it works

- Every inner broker is a full broker with its own connection, queue
  declarations and settings (for example, its own `qos` when using
  taskiq-aio-pika). The composite opens one connection per inner broker
  in every worker process.
- `listen()` of all inner brokers run concurrently and are merged into
  a single stream for the worker. There are no ordering or fairness
  guarantees between queues: messages are processed as they arrive.
- Kicks are routed by the `queue_name` label of the message: the composite
  looks the label value up in the `routing` mapping and kicks the message
  with the mapped broker.
- Startup and shutdown are delegated to all inner brokers. A failing
  shutdown of one broker is logged and doesn't prevent the others
  from stopping. The `is_worker_process` and `is_scheduler_process`
  flags propagate, so inner brokers fire their WORKER_* events.
- All tasks live in the registry of the `MultiBroker`, since only it
  accepts task registration. The worker finds every task there.
- On shutdown the merged listening and all inner generators are closed
  deterministically: every inner broker runs its cleanup logic, and
  running tasks are awaited (bounded by `--wait-tasks-timeout`).

### Failure handling

The MultiBroker fails soft: an error of one broker doesn't stop the others.

- **Connection flaps are handled by brokers themselves.** For example,
  taskiq-aio-pika uses aio-pika's RobustConnection and reconnects
  automatically. Such errors never reach the MultiBroker and change
  nothing in the worker.
- **If an inner broker's listening fails anyway** (an unrecoverable
  error, or a dead cluster for brokers without built-in reconnection),
  the error is logged with a traceback, the failed broker is excluded
  from listening, and the worker keeps consuming the remaining brokers.
- **Exclusion is permanent for the lifetime of the worker process.**
  The MultiBroker doesn't re-subscribe failed brokers in place. Restart
  the worker (or let the supervisor do it) to re-enable all brokers;
  messages accumulated in the recovered queues are picked up after that.
- **If every inner broker is down**, the listening ends and the worker
  process stops. The supervisor restarts it: with the default
  `--max-fails -1` it restarts indefinitely until the brokers come back.
- **In-flight messages keep processing.** Messages already handed over
  to the worker before the failure complete normally. Messages that
  stayed in the failed broker follow that broker's delivery semantics
  (see the guarantees table below).
- **Kicks are not affected by worker-side degradation.** Exclusion only
  stops consuming. If the target cluster is down, a kick fails on the
  caller side with the inner broker's own error.
- **Task-level errors don't degrade anything.** As with any taskiq
  broker, an exception inside a task is logged and saved to the result
  backend, the message is acknowledged, and the worker keeps running.

### Guarantees

The composite only merges brokers. All delivery guarantees come from
the inner brokers:

| Aspect | MultiBroker | Inner brokers |
| --- | --- | --- |
| One worker consuming all queues | yes | |
| Kick routing by `queue_name` label | yes | |
| Partial degradation on broker failure | yes | |
| Graceful shutdown of all brokers | yes | |
| Reconnection of a failed broker | no | broker's own (aio-pika reconnects; Redis list queues don't) |
| Delivery guarantee (at-least/at-most once) | no | broker's own: RabbitMQ requeues unacked messages; Redis list queues lose popped messages on crash |
| Message redelivery, dead-lettering | no | broker's own |
| Per-queue concurrency limits | no | configured per inner broker (e.g. `qos` of taskiq-aio-pika) |
| Cross-queue ordering or fairness | no (messages arrive interleaved) | per-queue ordering per broker |

::: caution Be careful!
The worker side uses formatters and serializers of the `MultiBroker`,
while kicks go through inner brokers. Default settings are compatible,
but if you customize them, make sure they match on both sides.

Also, middlewares of inner brokers work only on the kick side,
and middlewares of the `MultiBroker` — only on the execution side.

Use `MultiBroker.with_result_backend()` to set a result backend:
it propagates the backend to all inner brokers, keeping client-side
polling and worker-side saving in sync.
:::

If all of your queues live in a single RabbitMQ broker, prefer the native
multi-queue support of [taskiq-aio-pika](https://github.com/taskiq-python/taskiq-aio-pika)
(it listens to all `task_queues` over a single connection).
The `MultiBroker` is useful when queues are served by different brokers,
or by brokers without native multi-queue support. Note that it opens
one connection per inner broker in every worker process.


## Custom brokers

These brokers are not part of the core Taskiq lib. But they are maintained by Taskiq developers.
You can install them as separate packages.

You can read more about parameters and abilities of these brokers in README.md of each repo.


###  AioPikaBroker (for RabbitMQ)

Project link: [taskiq-aio-pika](https://github.com/taskiq-python/taskiq-aio-pika).

```bash
pip install taskiq-aio-pika
```

### Redis broker

Project link: [taskiq-redis](https://github.com/taskiq-python/taskiq-redis).

```bash
pip install taskiq-redis
```

### NATS broker

Project link: [taskiq-nats](https://github.com/taskiq-python/taskiq-nats).

```bash
pip install taskiq-nats
```

### SQS broker

Project link: [taskiq-sqs](https://github.com/taskiq-python/taskiq-sqs).

```bash
pip install taskiq-sqs
```

### Kafka broker

Project link: [taskiq-aio-kafka](https://github.com/taskiq-python/taskiq-aio-kafka).

```bash
pip install taskiq-aio-kafka
```

## Third-party brokers

These brokers are not part of the core Taskiq library. They are maintained by other open‑source contributors. You can install them as separate packages.

You can read more about parameters and abilities of these brokers in README.md of each repo.

### PostgreSQL broker

Project link: [taskiq-postgresql](https://github.com/z22092/taskiq-postgresql).

```bash
pip install taskiq-postgresql
```

### SQS broker

Project link: [taskiq-aio-sqs](https://github.com/vonsteer/taskiq-aio-sqs).

```bash
pip install taskiq-aio-sqs
```

### YDB broker

Project link: [taskiq-ydb](https://github.com/danfimov/taskiq-ydb).

```bash
pip install taskiq-ydb
```

### Azure Service Bus broker

Project link: [taskiq-service-bus](https://github.com/hamiltonkibbe/taskiq-service-bus).

```bash
pip install taskiq-service-bus
```
