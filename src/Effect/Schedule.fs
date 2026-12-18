namespace Eff

open System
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
        { Step = fun _ n -> Continue(cappedMs (baseDelay.TotalMilliseconds * Math.Pow(2.0, float n))) }

    let exponentialN<'A> (baseDelay: TimeSpan) (times: int) : Schedule<'A> =
        { Step = fun _ n ->
            if n < times then
                Continue(cappedMs (baseDelay.TotalMilliseconds * Math.Pow(2.0, float n)))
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

    let jitter (maxMs: float) (schedule: Schedule<'A>) : Schedule<'A> =
        schedule |> map (fun delay ->
            let jitterMs = Random.Shared.NextDouble() * maxMs
            delay + TimeSpan.FromMilliseconds jitterMs)

module EffectSchedule =

    let retry (schedule: Schedule<'E>) (eff: Effect<'R, 'E, 'A>) : Effect<'R, 'E, 'A> =
        let (Effect f) = eff
        Effect(fun r ct ->
            task {
                let mutable attempt = 0
                let mutable result = Unchecked.defaultof<Result<'A, 'E>>
                let mutable keepGoing = true

                while keepGoing do
                    let! res = f r ct
                    result <- res

                    match res with
                    | Ok _ -> keepGoing <- false
                    | Error e ->
                        match schedule.Step e attempt with
                        | Continue delay ->
                            if delay > TimeSpan.Zero then
                                do! Task.Delay(min delay Schedule.longestDelay, ct)
                            attempt <- attempt + 1
                        | Done -> keepGoing <- false

                return result
            })

    let repeat (schedule: Schedule<'A>) (eff: Effect<'R, 'E, 'A>) : Effect<'R, 'E, 'A> =
        let (Effect f) = eff
        Effect(fun r ct ->
            task {
                let mutable attempt = 0
                let mutable result = Unchecked.defaultof<Result<'A, 'E>>
                let mutable keepGoing = true

                let! initial = f r ct
                result <- initial

                match initial with
                | Error _ -> keepGoing <- false
                | Ok a ->
                    match schedule.Step a attempt with
                    | Continue delay ->
                        if delay > TimeSpan.Zero then
                            do! Task.Delay(min delay Schedule.longestDelay, ct)
                        attempt <- attempt + 1
                    | Done -> keepGoing <- false

                while keepGoing do
                    let! res = f r ct
                    result <- res

                    match res with
                    | Error _ -> keepGoing <- false
                    | Ok a ->
                        match schedule.Step a attempt with
                        | Continue delay ->
                            if delay > TimeSpan.Zero then
                                do! Task.Delay(min delay Schedule.longestDelay, ct)
                            attempt <- attempt + 1
                        | Done -> keepGoing <- false

                return result
            })
