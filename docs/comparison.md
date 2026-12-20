# Effect compared with other .NET libraries

Effect overlaps with several libraries you may already use. This page says honestly when each one is the better choice, and how they work together. Most of them aren't rivals: Effect wraps a `Task` or a `Task<Result<_,_>>` in one line, so you can adopt it a function at a time.

## At a glance

| | Effect | FsToolkit.ErrorHandling | LanguageExt | Polly | IcedTasks | Rx / IAsyncEnumerable / TaskSeq |
|---|---|---|---|---|---|---|
| Language | F# | F# | C# (usable from F#) | C# (usable from F#) | F# | any |
| Typed errors as a type parameter | yes, `'E` | yes, `Result<'T,'E>` | no: one `Error` type, subclassed | no | no | no |
| Lazy: describe now, run later | yes | `asyncResult` yes, `taskResult` no (a task starts at once) | yes | n/a | yes, `cancellableTask` | Rx and `IAsyncEnumerable` are lazy |
| Cancellation threaded for you | yes | no, pass the token by hand | yes, through the runtime | yes, per pipeline | yes | by hand |
| Defects kept apart from typed errors | yes | no: exceptions stay exceptions | no: exceptions become `Error` | n/a | no | no |
| Dependency injection | `'R` environment and layers | no | `RT` runtime traits | no | no | no |
| Retry and repeat with schedules | yes | no | yes | yes | no | Rx `Retry`, no backoff built in |
| Circuit breaker, rate limiter, hedging | no | no | no | yes | no | no |
| Timeout, race | yes | no | yes | timeout and hedging | no | Rx `Timeout`, `Amb` |
| Forked fibers cancelled with their parent | yes | no | yes, for `fork` with a runtime | no | no | no |
| Ref, Deferred, Queue, Semaphore, Hub | yes | no | partly (`Atom`, STM) | no | no | no |
| Streams with backpressure and typed errors | yes, push-based | no | yes (`StreamT`, pipes) | no | no | pull-based ones have backpressure, Rx doesn't; errors are exceptions |
| Virtual time for tests | yes, `TestClock` | no | through a runtime whose time trait you replace | through `TimeProvider` | no | Rx `TestScheduler` |
| Validation that accumulates errors | no | yes, `validation { }` | yes, `Validation` | no | no | no |
| Maturity | alpha | mature, widely used | mature, large | mature, the .NET standard | mature | mature |

## FsToolkit.ErrorHandling

FsToolkit gives you `result { }`, `taskResult { }` and `asyncResult { }`, and helpers for `Result` and `Option`. It's the default way to write typed errors in F#, and it's lightweight.

**Use FsToolkit when** what you need is the `Result` plumbing: early returns on errors, mapping errors, accumulating validation errors. It adds no new runtime concepts, and every F# developer can read it.

**Use Effect when** the code also needs:
- retries, timeouts, cancellation or concurrency;
- resources that are always released;
- dependencies passed without threading them by hand;
- tests that control time.

A `taskResult` starts when it's created, so the value itself can't be retried or raced: an `Effect` is a description and can be.

**Together:** `Effect.fromTaskResult (fun () -> myTaskResult)` turns a FsToolkit function into an effect. Effect has no `validation { }`; keep FsToolkit for that.

## LanguageExt

LanguageExt is a complete functional programming framework for C#: immutable collections, `Option`, `Either`, `Validation`, and the `Eff`/`IO` effect types with schedules, forking and a runtime for dependencies. It's the closest thing to Effect in .NET.

**Use LanguageExt when** your team writes C#, or you want one framework for everything (collections, optics, monad transformers).

**Use Effect when** you write F#. The main differences:
- **Typed errors:** Effect's errors are your own discriminated union, checked by the compiler. LanguageExt fails with its `Error` type, which you subclass.
- **Defects:** in Effect, an exception from a bug stays an exception, separate from expected failures. In LanguageExt it becomes an `Error`.
- **Size:** Effect is four small packages built on F# computation expressions. It doesn't bring higher-kinded type encodings or a standard library of its own.

## Polly

Polly is the .NET standard for resilience: retry, timeout, circuit breaker, rate limiter, hedging and fallback, composed into resilience pipelines. `Microsoft.Extensions.Http.Resilience` builds on it.

**Use Polly when** you need a circuit breaker, a rate limiter or hedging. Also use it when the resilience belongs to the `HttpClient` setup and not to the business code. Effect has none of those three.

**Use Effect when** retries are part of the logic: retry only some typed errors (`Schedule.whileInput isTransient`), or retry a whole workflow of several calls. Effect's retries, timeouts and cancellation are values you compose, and `TestClock` tests them without waiting.

**Together:** Polly inside an effect works, through `Effect.tryCatchTask (fun () -> pipeline.ExecuteAsync(...))`. An `HttpClient` configured with Polly works with `Http.fromHttpClient`.

## IcedTasks

IcedTasks adds computation expressions such as `cancellableTask { }`, which passes the `CancellationToken` for you, and `coldTask { }`, which doesn't start until it's run.

**Use IcedTasks when** you want plain tasks without passing tokens by hand, and nothing else.

**Use Effect when** you also need typed errors, the environment, schedules or concurrency. `Effect<'R,'E,'A>` is essentially a cold, cancellable task that also carries `'R` and `'E`.

## Rx, IAsyncEnumerable, TaskSeq and Channels

For streams, .NET has:
- **Rx**, which is push-based and has a very large operator library;
- **`IAsyncEnumerable`** and F#'s **`TaskSeq`**, which are pull-based;
- **System.Threading.Channels**, which are queues between producers and consumers.

**Use them when:**
- **Rx:** you want its operator breadth (windows, joins, schedulers), or the events already come from Rx.
- **`IAsyncEnumerable`:** ASP.NET Core or EF Core hand you one.
- **Channels:** you need a raw producer and consumer queue.

**Use `Stream` when:**
- the stream fails with typed errors;
- it needs the environment;
- it holds resources (`Stream.acquireRelease`, `Stream.ensuring`);
- you want concurrent operators that never lose an exception: `mapEffectPar`, `flatMapPar`, `merge`, `zip`, `buffer`, `broadcast`, `partition`.

Backpressure is built in, since the producer waits for the consumer. Time-based operators (`throttle`, `debounce`, `groupedWithin`) run on `TestClock` in tests.

**Together:** `Stream.fromSeq`, `Stream.fromQueue` and `Stream.toQueue` connect to the rest of .NET. `Queue` wraps a `Channel<T>`.

## What Effect doesn't do

- **Resilience:** no circuit breaker, rate limiter or hedging. Use Polly.
- **Validation:** no error accumulation. Use FsToolkit's `validation { }`.
- **C#:** no C#-friendly API. The functions are curried and the computation expressions are F#-only.
- **Maturity:** it's an alpha with few users, and the API can still change before 1.0.

## How Effect is checked

Concurrency libraries are hard to get right, so Effect's tests go beyond examples:
- **Contract suite:** it runs every combinator over every combination of success, failure, exception and hang, sync or async, and checks the results against a model of the documented semantics. It also runs thousands of random nested programs.
- **Mutation testing:** every bug found in past reviews is reintroduced on purpose to confirm the contract suite catches it.
- **Coyote:** Microsoft's systematic concurrency tester explores the thread interleavings of the concurrent operators.
