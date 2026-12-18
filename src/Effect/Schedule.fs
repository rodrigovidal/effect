namespace Eff

open System
open System.Threading
open System.Threading.Tasks

type ScheduleDecision =
    | Continue of delay: TimeSpan
    | Done

type Schedule<'A> =
    { Step: 'A -> int -> ScheduleDecision }

module Schedule =

    /// The longest delay Task.Delay accepts (about 49.7 days). Every delay is capped to it.
    let longestDelay = TimeSpan.FromMilliseconds(float UInt32.MaxValue - 1.0)

    /// Builds a delay from milliseconds that may be huge or infinite, capped at longestDelay.
    let private cappedMs (ms: float) =
        if Double.IsNaN ms || ms >= longestDelay.TotalMilliseconds then longestDelay
        else TimeSpan.FromMilliseconds(max 0.0 ms)

    /// baseDelay * 2^n, capped at longestDelay. A zero base stays zero however large n gets.
    let private doubled (baseDelay: TimeSpan) (n: int) =
        if baseDelay <= TimeSpan.Zero then TimeSpan.Zero
        else cappedMs (baseDelay.TotalMilliseconds * Math.Pow(2.0, float n))

    let once<'A> : Schedule<'A> =
        { Step = fun _ n -> if n < 1 then Continue TimeSpan.Zero else Done }

    let recurs<'A> (times: int) : Schedule<'A> =
        { Step = fun _ n -> if n < times then Continue TimeSpan.Zero else Done }

    let spaced<'A> (delay: TimeSpan) : Schedule<'A> =
        { Step = fun _ _ -> Continue delay }

    let spacedN<'A> (delay: TimeSpan) (times: int) : Schedule<'A> =
        { Step = fun _ n -> if n < times then Continue delay else Done }

    /// Doubles the delay at each step: baseDelay, 2 * baseDelay, 4 * baseDelay, ... capped at
    /// longestDelay. Use maxDelay for a smaller cap.
    let exponential<'A> (baseDelay: TimeSpan) : Schedule<'A> =
        { Step = fun _ n -> Continue(doubled baseDelay n) }

    let exponentialN<'A> (baseDelay: TimeSpan) (times: int) : Schedule<'A> =
        { Step = fun _ n ->
            if n < times then
                Continue(doubled baseDelay n)
            else
                Done }

    let maxRetries<'A> (max: int) (schedule: Schedule<'A>) : Schedule<'A> =
        { Step = fun a n ->
            if n >= max then Done
            else schedule.Step a n }

    let map (f: TimeSpan -> TimeSpan) (schedule: Schedule<'A>) : Schedule<'A> =
        { Step = fun a n ->
            match schedule.Step a n with
            | Continue delay -> Continue(f delay)
            | Done -> Done }

    /// Caps every delay of the schedule at cap, for example exponential backoff that never waits
    /// more than 30 seconds.
    let maxDelay (cap: TimeSpan) (schedule: Schedule<'A>) : Schedule<'A> =
        map (fun delay -> if delay > cap then cap else delay) schedule

    /// Continues only while predicate holds for the input (the error for retry, the value for
    /// repeat), for example to retry only errors that are transient.
    let whileInput (predicate: 'A -> bool) (schedule: Schedule<'A>) : Schedule<'A> =
        { Step = fun a n -> if predicate a then schedule.Step a n else Done }

    /// Continues until predicate holds for the input.
    let untilInput (predicate: 'A -> bool) (schedule: Schedule<'A>) : Schedule<'A> =
        whileInput (predicate >> not) schedule

    /// Adds up to maxMs of random delay to each step.
    let jitter (maxMs: float) (schedule: Schedule<'A>) : Schedule<'A> =
        schedule |> map (fun delay ->
            let jitterMs = Random.Shared.NextDouble() * maxMs
            cappedMs (delay.TotalMilliseconds + jitterMs))

module EffectSchedule =

    /// Runs f, asks the schedule about each outcome that decide maps to Some, and waits for the
    /// delay before running again. Cancellation is checked between runs even when the schedule has
    /// no delay, and a schedule that never waits yields every 1024 runs, so it can't keep the
    /// caller's thread forever.
    let private loop
        (schedule: Schedule<'X>)
        (decide: Result<'A, 'E> -> 'X voption)
        (Effect f: Effect<'R, 'E, 'A>)
        : Effect<'R, 'E, 'A> =
        Effect(fun r ct ->
            task {
                let mutable attempt = 0
                let mutable result = Unchecked.defaultof<Result<'A, 'E>>
                let mutable keepGoing = true

                while keepGoing do
                    let! res = Runtime.invoke f r ct
                    result <- res

                    match decide res with
                    | ValueNone -> keepGoing <- false
                    | ValueSome x ->
                        match schedule.Step x attempt with
                        | Done -> keepGoing <- false
                        | Continue delay ->
                            ct.ThrowIfCancellationRequested()

                            // Task.Delay rounds a delay under 1 ms down to no delay at all.
                            if delay >= TimeSpan.FromMilliseconds 1.0 then
                                do! Clock.current().Sleep(min delay Schedule.longestDelay, ct)
                            elif attempt % Runtime.YieldEvery = Runtime.YieldEvery - 1 then
                                do! Task.Yield()

                            attempt <- attempt + 1

                return result
            })

    /// Runs eff again after each typed error, as long as the schedule continues.
    let retry (schedule: Schedule<'E>) (eff: Effect<'R, 'E, 'A>) : Effect<'R, 'E, 'A> =
        loop schedule (function Error e -> ValueSome e | Ok _ -> ValueNone) eff

    /// Runs eff again after each success, as long as the schedule continues. Stops at the first error.
    let repeat (schedule: Schedule<'A>) (eff: Effect<'R, 'E, 'A>) : Effect<'R, 'E, 'A> =
        loop schedule (function Ok a -> ValueSome a | Error _ -> ValueNone) eff
