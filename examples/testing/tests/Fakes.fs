/// Test doubles, built with object expressions: no mocking library needed.
module PriceWatch.Tests.Fakes

open System
open System.Collections.Concurrent
open System.Threading
open System.Threading.Tasks
open Eff
open PriceWatch.PriceService

/// What a fake provider does on one call.
type Reply =
    | Price of decimal
    | Fail of PriceError
    | Throw of exn
    /// Doesn't answer for a day on the current clock: in a test, it hangs until cancelled.
    /// (A day and not forever: TestClock counts finite sleeps only in PendingSleepCount.)
    | Hang

/// A provider that answers each call with the next reply (the last one repeats) and records
/// the clock's time of every call.
type ScriptedProvider(replies: Reply list) =
    let calls = ConcurrentQueue<DateTimeOffset>()
    let mutable remaining = replies

    member _.Calls = List.ofSeq calls
    member _.CallCount = calls.Count

    member _.Provider =
        { new IQuoteProvider with
            member _.Fetch symbol =
                effect {
                    let! now = Clock.now
                    calls.Enqueue now

                    let reply =
                        match remaining with
                        | [ last ] -> last
                        | next :: rest ->
                            remaining <- rest
                            next
                        | [] -> failwith "no reply scripted"

                    match reply with
                    | Price price -> return price
                    | Fail error -> return! Effect.fail error
                    | Throw ex -> return raise ex
                    | Hang ->
                        do! Clock.sleep (TimeSpan.FromDays 1.0)
                        return 0m
                } }

/// A log that keeps its messages.
type MemoryLog() =
    let messages = ConcurrentQueue<string>()
    member _.Messages = List.ofSeq messages

    member _.Log =
        { new ILog with
            member _.Info message = messages.Enqueue message }

/// The environment of a test: the scripted provider, a memory log and a fresh cache.
let envWith (provider: ScriptedProvider) (log: MemoryLog) =
    let cache = QuoteCache()

    { new IPriceEnv with
        member _.Provider = provider.Provider
        member _.Log = log.Log
        member _.Cache = cache }

/// Runs eff on clock, in env.
let runOn (clock: TestClock) env (eff: Effect<IPriceEnv, PriceError, 'A>) : Task<Result<'A, PriceError>> =
    eff |> Clock.withClock clock |> Effect.run env

/// Waits until count sleeps are pending on the clock, then moves it forward: the way to step
/// through code that waits. Fails the test if they never are.
let advanceWhenSleeping (clock: TestClock) (count: int) (duration: TimeSpan) =
    task {
        let! sleeping = clock.WaitForSleepers count
        if not sleeping then failwith $"{clock.PendingSleepCount} sleeps pending, expected {count}"
        clock.Advance duration
    }

/// Waits (up to a second) until condition holds; fails the test if it never does.
let waitUntil (condition: unit -> bool) =
    task {
        let sw = Diagnostics.Stopwatch.StartNew()

        while not (condition ()) && sw.ElapsedMilliseconds < 1000L do
            do! Task.Delay 1

        if not (condition ()) then failwith "condition never held"
    }

let ms (n: float) = TimeSpan.FromMilliseconds n
