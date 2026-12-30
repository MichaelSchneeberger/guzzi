# Guzzi

**A reactive stream runtime in Python where execution state is explicit, continuations are accounted for, and failures explain how the pipeline was built.**

Guzzi is a research implementation of the reactive observable pattern — Singles (one value), Flowables (backpressured multi-value streams), schedulers, and do-notation — built from first principles on Python 3.14. It keeps the declarative composition model of Rx while addressing four failure modes that make large reactive pipelines hard to operate: **silent stalls**, **hidden mutable state**, **subscription/emission races**, and **opaque tracebacks**.

Named after the Italian motorcycle.

| | |
|---|---|
| Language | Python >= 3.14 (PEP 695 generics, structural pattern matching) |
| Build | `uv` workspace, 11 packages |
| License | Apache-2.0 |
| Status | Active research prototype — see [Status & roadmap](#status--roadmap) |

---

## Why Guzzi?

Reactive pipelines are built in two phases — **composition** (chaining operators) and **execution** (subscribing and moving items). Traditional libraries such as RxPy blur the boundary between those phases, which produces subtle, production-grade bugs.

### 1. Continuation leaks become silent hangs

Guzzi propagates notifications in **continuation-passing style (CPS)**: each operator must either call the next observer or schedule a future task. One forgotten branch — in a custom operator, a re-subscription, or a fan-in/fan-out state machine — severs the chain of causality. No exception is raised; the event loop stays alive with nothing left to do and the service appears frozen but healthy.

Guzzi makes continuity a **checked resource**. A *Continuation Certificate* (ContCert) is issued by the scheduler for every scheduled task and must be returned by that task. Certificates are single-use and carry two indices (`virtual_count`, `async_index`), letting the runtime detect dropped, duplicated, or misrouted continuations and report where the broken chain was created.

### 2. Observables accumulate hidden execution state

In RxPy, an operator such as `share()` stores its upstream subscription and downstream observers on the `Observable` instance itself, so reusing the instance is not idempotent:

```python
shared = rx.just(3).share()
rx.run(shared)  # [3]
rx.run(shared)  # []  <- internal state was mutated by the first run
```

Guzzi separates the **blueprint** (an immutable tree of operators) from **execution state**, which is passed explicitly through `subscribe(state, observer, args) -> (state, SubscriptionResult)`. A blueprint can be subscribed repeatedly with fresh state and produce the same result — the foundation for safe reuse and concurrent execution.

### 3. Subscription/emission races lose the first item

If a source emits while `zip` is still subscribing its second branch, the first branch's value is already gone. With `CurrentThreadScheduler` in RxPy:

```python
source = rx.just(3, scheduler).share()
r = rx.zip(source.first(), source.first())
# SequenceContainsNoElementsError: Sequence contains no elements
```

Guzzi enforces a strict **Subscription Phase → Item Emission Phase** contract: subscription happens inside one task on a dedicated `item_scheduler`, and sources enqueue emissions onto that same scheduler, so every branch is wired before the first item moves.

### 4. Tracebacks show where code ran, not where the stream was built

A failure inside `flat_map` is often far removed from the line that composed it. Guzzi captures composition-time stacks alongside operators and joins them with the execution traceback; continuation errors additionally report where the certificate and the task were created.

---

## Core invariants

| Invariant | Mechanism | Where |
|---|---|---|
| A stream definition is reusable and side-effect-free | Runtime `State` threaded explicitly through `subscribe`; no mutable connection state on nodes | `guzzi_reactive_primitives`, `guzzi_flowable` |
| No item is emitted before subscription completes | `item_scheduler` (a `LoopLikeScheduler`) sequences subscription tasks and emission tasks; nested trampoline bounds call-stack depth | `guzzi_reactive_primitives`, `guzzi_scheduler` |
| Continuations are never silently lost | Single-use `ContCert` issued on `schedule()`, verified on return; one certificate held in **quarantine** for the lifetime of every subscription | `guzzi_contcert`, `guzzi_scheduler` |
| Fan-out/fan-in balances its certificates statically | `virtual_count` (multiplicity) and `async_index` (dynamic branching), precomputed by **discovery** and **assignment** tree traversals | `guzzi_reactive_primitives`, `guzzi_flowable` |
| Every failure names its origin | Lambda Trace (composition stacks) + ContCert Traceback (certificate creation → task creation → verification failure) | `guzzi_lambdatrace`, `guzzi_contcert`, `guzzi_common` |

---

## Architecture

```mermaid
flowchart TB
    subgraph user["User code"]
        DO["@do() AST rewriter<br/>guzzi_do"]
    end

    subgraph streams["Stream trees (stateless blueprints)"]
        SINGLE["Single<br/>exactly one item<br/>guzzi_single"]
        FLOW["Flowable<br/>pull / backpressure<br/>guzzi_flowable"]
        OBS["Observable (in progress)<br/>push<br/>guzzi_observable"]
        MC["Multicast (in progress)<br/>guzzi_multicast<br/>guzzi_flowable_multicast"]
    end

    subgraph runtime["Execution runtime"]
        PRIM["BaseState / BaseSubscribeArgs<br/>item_scheduler · discover & assign<br/>guzzi_reactive_primitives"]
        SCHED["Trampoline · ContainedTrampoline<br/>EventLoop · VirtualTime<br/>guzzi_scheduler"]
        CERT["Continuation Certificates<br/>atomic / composite · AsyncIndexTranslator<br/>guzzi_contcert"]
        TRACE["LambdaTrace · StackSummary · ErrorTrace<br/>guzzi_lambdatrace · guzzi_common"]
    end

    DO --> SINGLE & FLOW
    SINGLE & FLOW --> PRIM
    OBS & MC -.-> PRIM
    PRIM --> SCHED
    SCHED <--> CERT
    SCHED & CERT & PRIM -. diagnostics .-> TRACE
```

### Execution model

```
run(source)
  │
  ├─ build ContainedEventLoopScheduler + Trampoline + item_scheduler  (in State)
  ├─ discover(state)   ── traverse tree: count share / subject subscriptions
  ├─ assign(state, args) ── precompute virtual_count & async_index per node
  │
  └─ schedule root task on event loop:
       └─ trampoline task:
            └─ Subscription Phase: source.unsafe_subscribe(state, observer, args)
                 └─ returns (State, SubscriptionResult(certificate=quarantined ContCert))
       └─ Emission Phase: item_scheduler runs tasks that pass notifications downstream
            ├─ Flowable: on_next requests the next item (pull / backpressure)
            └─ termination (on_completed / on_error) releases the quarantined certificate
```

`run` returns a `Result[list[U], E]` (`Ok` or `Err` from `guzzi_common.abc`) for Flowables, and `Result[U, E]` for Singles.

---

## Quick start

The snippets below mirror the API examples in `src/*/examples/`.

### A Single: do-notation, errors, and composition-aware diagnostics

```python
from guzzi_common.abc import Err, Ok
from guzzi_do import do
from guzzi_lambdatrace.typing import LambdaTraceError
import guzzi_single as gs

@do()
def gen_error():
    _ = yield from gs.from_value("hello 1")
    _ = yield from gs.from_value("hello 2")
    raise Exception("velo exception")
    return gs.from_value("hello 3")

result = gs.run(gen_error())

match result:
    case Ok(value):
        print(value)
    case Err(LambdaTraceError() as error):
        print(error.format())    # composition stacks + execution traceback
    case Err(error):
        print(error)
```

### A Flowable: create, compose, and run

```python
from guzzi_common.abc import Err, Ok
from guzzi_do import do
import guzzi_single as gs
import guzzi_flowable as gf
from guzzi_flowable import create, on_completed, on_next, run

@do()
def gen_sequence():
    yield from on_next(1)
    yield from gs.sleep(0.1)
    yield from on_next(2)
    yield from gs.sleep(0.2)
    return on_completed()

source = gf.zip((create(gen_sequence()), create(gen_sequence())))

match run(source):
    case Ok(items):
        print(items)             # [(1, 1), (2, 2)]
    case Err(error):
        print(error)
```

`gf.from_value(3)`, `gf.from_iterable(range(3))`, `gf.merge((...))`, and `gf.zip((...))` provide the basic sources and combinators; `create` bridges a `Single` that emits `on_next` / `on_completed` notifications into a `Flowable`.

### Structured concurrency without an event loop in user code

`guzzi_single` implements hot tasks and a certificate-backed mutex as Singles, composed with the same `@do` syntax:

```python
from guzzi_do import do
import guzzi_single as gs

@do()
def gen_task(mutex, name):
    print(f"1 {name}")
    value = yield from gs.acquire(mutex)      # stalls until available
    print(f"2 {name}")
    yield from gs.sleep(1)
    result = yield from gs.set_value(mutex=mutex, value=value + 1)
    return gs.from_value(result)

@do()
def gen_setup():
    mutex = yield from gs.create_mutex(initial=1, async_index=3)
    t1 = yield from gs.create_task(1, gen_task(mutex, "t1"))
    t2 = yield from gs.create_task(2, gen_task(mutex, "t2"))
    v1 = yield from t1
    v2 = yield from t2
    return gs.from_value((v1, v2))

result = gs.run(gen_setup())   # Ok((1, 2))
```

A hot `Task` can be started before its result is awaited; if it has already finished, awaiting it still returns the remembered value. See `src/guzzi_single/examples/task.py` and `mutex.py`.

---

## Design deep dive

### Monadic do-notation via AST rewriting

`guzzi_do.do` is a decorator that rewrites a generator function's AST at decoration time, turning `yield from` expressions into nested `flat_map` calls. Unlike `async`/`await`, which advances a single instruction pointer per coroutine and therefore cannot represent a stream emitting multiple items, the AST rewrite works for Singles *and* Flowables alike.

```python
@do()
def example(init):
    x = yield from collect_even_numbers(init + 1)
    y = yield from collect_even_numbers(x + 1)
    return collect_even_numbers(y + 1)
```

compiles to:

```python
def example(init):
    def _donotation_flatmap_func_0(x):
        def _donotation_flatmap_func_1(y):
            return collect_even_numbers(y + 1)
        return collect_even_numbers(x + 1).flat_map(_donotation_flatmap_func_1)
    return collect_even_numbers(init + 1).flat_map(_donotation_flatmap_func_0)
```

`if`/`match` blocks are supported; loops inside a `@do` function emit a warning and should be factored into a helper or expressed recursively. Any object implementing `flat_map` can participate.

### Externalized state: blueprints are pure values

Every stream node exposes a subscription boundary of the form:

```python
def subscribe(
    self,
    state: State,
    observer: Observer,
    args: SubscribeArgs,
) -> tuple[State, SubscriptionResult]:
    ...
```

* **`State`** flows *down* the tree from root to leaf and is returned updated at every step (e.g. `item_scheduler`, `error_logger`, `contcert_logger`, `default_scheduler`).
* **`SubscribeArgs`** carries per-subscription parameters down the tree: `virtual_count`, `async_index`, `lambda_stack`, `scheduler`.
* **`Observer`** flows *up* the tree as notifications (`OnNext`, `OnCompleted`, `OnError`, `OnNextAndComplete` for Flowables; `OnSuccess` / `OnError` for Singles), returning a `ContCert` to prove continuation.
* **`SubscriptionResult`** returns the quarantined certificate to the caller.

Runtime concerns live in composable state mixins (`BaseStateMixin`, share-connections dictionaries, hot-subject observer registries) rather than on operator objects. Consequences: **idempotency** across runs, **referential transparency** of the blueprint, and **thread safety** against hidden shared state.

### Two-phase execution and the item scheduler

Execution time is split into **Subscription Phase** (root `subscribe` call returns) and **Item Emission Phase**. A `LoopLikeScheduler` called `item_scheduler` lives in `State` and is propagated with every item:

1. Root subscription runs in a task on `item_scheduler`; sources enqueue their first emission instead of emitting inline.
2. Only after the subscription task completes do emission tasks run, guaranteeing that all observers of a `share` / `zip` are attached first.
3. Each item (`"lightning"`) travels downstream through the tree; for Flowables, receiving an item triggers a `request_next` notification back upstream, providing backpressure.
4. A nested **trampoline** per `item_scheduler` task bounds call-stack depth and lets operators eagerly obtain a certificate by scheduling their continuation instead of recursing.

### Continuation Certificates (ContCert)

Guzzi uses CPS throughout. A `ContCert` is obtained **only** from `scheduler.schedule(task)` and must be returned by that task. `AtomicContCert.consume(virtual_count, async_index)` is lock-protected and verifiable **exactly once**:

```python
c = scheduler.schedule(task)      # issues a single-use certificate
# returning a consumed, mismatched, or missing certificate produces an ErrorTrace
```

To reason about branching without a global counter:

* **Quarantine**: `SubscriptionResult` holds one certificate for the whole lifetime of a subscription. The runtime is "one certificate short" until termination (`on_completed` / `on_error`), so a dropped continuation cannot masquerade as a healthy idle loop.
* **`virtual_count`**: virtual multiplicity of an execution chain. Certificates can be **merged** (fan-in) and **split** (fan-out); e.g. `share` requests `sum(downstream virtual_count)` upstream, then splits it, and merges the termination certificates back.
* **`async_index`**: supports dynamically many subscriptions from one chain (hot subjects, mutexes, hot tasks). An `AsyncIndexTranslation` consumes a certificate at index `k` and issues arbitrarily many derived certificates at **higher** indices (`> k`); once all derived certificates are returned (`decrease`), `consume` reconstitutes the original certificate at `k`.
* **Discovery & assignment**: because `share` must subscribe upstream on the *first* downstream subscription but needs the indices of *all* of them, `run` traverses the tree twice before subscribing: discovery counts references, assignment precomputes `virtual_count` (sum) and `async_index` (max) per fan-out node. Subscription is the third pass.
* **Cancellation**: scheduler-level `Cancellation.is_cancelled() -> ContCert | None` halts a task by supplying the certificate that ends the chain; stream-level `Cancellable.cancel(certificate, item_scheduler)` lets upstream nodes stop continuation explicitly.

When a task returns an invalid, missing, or already-consumed certificate, `_execute_task` verifies it against the task's expected `virtual_count`/`async_index` and builds a three-stack `ErrorTrace`. Contained schedulers log that report to the `error_logger` and (via `ContCertLogger`) supply a replacement certificate so the operation can continue rather than aborting the host process; schedulers configured with `return_immediate=True` surface the `ErrorTrace` directly to the caller.

### Composition-aware diagnostics

**Lambda Trace** attaches a captured composition frame to each operator when it is created. If execution later raises, `flat_map` wraps the exception in a `LambdaTraceError` (returned as `Err` from `run`, and loggable through the `error_logger` passed to `run`), combining the composition stacks with the Python traceback to show *where the failing operator was added* as well as *where the exception was thrown*:

```text
Lambda Traceback:
  File ".../examples/fromvalue.py", line 12
    source = gen_error()
  File ".../examples/fromvalue.py", line 8
    _ = yield from gs.from_value("hello 1")
  File ".../examples/fromvalue.py", line 9
    _ = yield from gs.from_value("hello 2")
  File ".../examples/fromvalue.py", line 10
    raise Exception("hello exception")
```

**ContCert Traceback** applies the same idea to continuity violations. Since the scheduler only detects a bad certificate *after* the chain broke, every certificate records its creation stack and every task records where it was scheduled. A single report reconstructs the lifecycle:

```text
ContCert Traceback (Scheduler):

ContCert created at:
  ...  (where the certificate was issued)

Task Traceback:
  ...  (where the task that returned the certificate was created)

Exception raised at:
  ...  (where the scheduler verified the returned certificate)

The certificate has already been verified.
```

### Hot vs. cold sharing

Classic Rx's `share()` changes a cold stream into a hot one on the first subscription, making late subscribers race with emitted items. Guzzi makes the timing contract explicit:

| Mode | Operator | Timing guarantee | Use case |
|---|---|---|---|
| **Synchronous share** | `share()` | All downstream observers subscribe in one `item_scheduler` task; late subscriptions are errors, never silent drops | Fixed observer sets such as `zip` that require 100% integrity from item #1 |
| **Asynchronous share** | `init_hot_subject()` + `init_and_connect()` / `connect()` + `init()` | Upstream starts at a defined "hot" point; observers may attach and detach later | UI event streams, chat rooms, monitoring/logging taps |

A `Subject` carries only an ID; the dynamic observer list lives in the propagated `State`/`SubscribeArgs` and is removed after `init` finishes, keeping the hot subject scoped to its subtree. `AsyncIndexTranslator` supplies certificates to arbitrarily many late subscribers and reconciles them on termination.

### Guzzi Single vs. `asyncio`

Sequential async code and Guzzi Single code are closely related, but control flow is inverted: the source produces a value and *downstream operators* provide its continuation through subscription rather than the coroutine calling a callback.

| `asyncio` | `guzzi_single` |
|---|---|
| `async def` | `@do() def` |
| `await` | `yield from` (rewritten to `flat_map`) |
| `asyncio.Future` / `Task` | `Single[S, A, U, E]` / hot `Task` Single |
| `asyncio.create_task()` schedules eagerly on the running loop | Blueprints are lazy: composing/transforming schedules zero tasks until `run` |
| Implicit `get_running_loop()` / contextvars | Explicit `State` and `SubscribeArgs` passed through `subscribe` |
| Imperative: continuation fixed at the `await` site | Declarative: continuations are composed and wired at subscription |
| Traceback = execution stack | Lambda Trace = composition stacks + execution stack |

```python
async def delay_computation():
    await sleep(1)
    result = await compute_value()
    await sleep(1)
    return result
```

```python
@do()
def delay_computation():
    yield from gs.sleep(1)
    result = yield from compute_value()
    yield from gs.sleep(1)
    return gs.from_value(result)
```

Extending an existing computation requires no callback parameter or higher-order coroutine: `source.map(lambda v: v + 1)` attaches a new continuation without modifying `source`.

---

## Packages

`uv` workspace under `src/`:

| Package | Role | State |
|---|---|---|
| `guzzi_common` | `Ok`/`Err` `Result`, `ErrorTrace`, `capture_stack_summary` | Implemented |
| `guzzi_do` | `@do()` AST-to-`flat_map` decorator | Implemented |
| `guzzi_lambdatrace` | Composition-time stack frames and `LambdaTraceError` | Implemented |
| `guzzi_contcert` | Atomic/composite ContCerts, `AsyncIndexTranslator`, structured certificate errors | Implemented |
| `guzzi_scheduler` | Trampoline, contained trampoline, event-loop (single-thread / thread), virtual-time scheduler, tasks, cancellation | Implemented |
| `guzzi_reactive_primitives` | `BaseState`, `BaseSubscribeArgs`, `item_scheduler`, discover/assign mixins, `Cancellable` | Implemented |
| `guzzi_single` | Single tree (`flat_map`, `map`, `zip`, `share`), `create_task`, `create_mutex`, `sleep`, `run`, `run_async` | Implemented |
| `guzzi_flowable` | Backpressured Flowable tree (`create`, `from_value`, `from_iterable`, `zip`, `merge`, `flat_map`, `concat_map`, `buffer`, `share`, `async_share`, `run`) | Implemented (operators being migrated to the current subscription signature) |
| `guzzi_observable` | Push-based observables (counterpart to Flowable) | Placeholder |
| `guzzi_multicast` | Synchronous multicast of shared Flowables and `SharedContext` | In progress |
| `guzzi_flowable_multicast` | Multicast ↔ Flowable conversion | In progress |

## Repository layout

```text
llm/                 Design notes and concept chapters (foundations, contcert,
                     lambda trace, subscription, item emission, hot vs. cold,
                     do notation, multicast)
context.md           Consolidated specification and design decisions
prompts/             Iterative design prompts used to develop the context
presentations/       Talks on asyncio vs. reactive streams and event-driven architecture
sources/rx_net_book/ Reference notes from "Rx.NET in Action"
prototypes/          Early standalone experiments
src/<package>/       uv workspace member, each with src/, README.md, examples/
```

Start with [llm/llm.md](llm/llm.md) for the compressed specification, [context.md](context.md) for the full design rationale, and the concept chapters for deep dives: [foundations](llm/concept/00_foundations.md), [do notation](llm/concept/01_do_notation.md), [lambda trace](llm/concept/10_lambda_trace.md), [subscription](llm/concept/11_subscription.md), [item emission](llm/concept/12_item_emission.md), [hot vs. cold](llm/concept/13_hot_vs_cold.md), [continuation certificates](llm/concept/20_contcert.md), and [multicast](llm/concept/30_multicast.md).

## Status & roadmap

Guzzi is an **active research prototype**, not a published library:

* The core runtime (`guzzi_contcert`, `guzzi_scheduler`, `guzzi_single`, `guzzi_flowable`) is implemented, with examples covering do-notation, zip/merge, backpressure, tasks, mutexes, hot subjects, and diagnostic tracebacks.
* The workspace is currently mid-migration to a unified subscription signature (`guzzi_reactive_primitives` node mixins are being renamed), so some files in `src/*/examples/` and older concept chapters still reference pre-migration names. `guzzi_observable` and `guzzi_multicast` are being rebuilt on the same primitives.
* No test suite, CI pipeline, or benchmark results yet — correctness is currently exercised through the examples and diagnostic traces. Automated regression tests, property-based tests for certificate algebra, and throughput/latency comparisons against RxPy and `asyncio` are next.

---

## License

Apache-2.0 — see [LICENSE](LICENSE).

Author: Michael Schneeberger
