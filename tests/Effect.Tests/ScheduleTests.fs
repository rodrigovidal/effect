module Eff.Tests.ScheduleTests

open System
open Xunit
open Eff

type RetryError = Transient | Fatal

[<Fact>]
let ``retry succeeds on first attempt`` () =
    task {
        let! result =
            Effect.succeed 42
            |> EffectSchedule.retry (Schedule.recurs 3)
            |> Effect.run ()

        Assert.Equal(Ok 42, result)
    }

[<Fact>]
let ``retry retries until success`` () =
    task {
        let mutable attempts = 0

        let eff: Effect<unit, RetryError, int> =
            Effect(fun () _ ->
                task {
                    attempts <- attempts + 1
                    if attempts < 3 then
                        return Error Transient
                    else
                        return Ok 99
                })

        let! result =
            eff
            |> EffectSchedule.retry (Schedule.recurs 5)
            |> Effect.run ()

        Assert.Equal(Ok 99, result)
        Assert.Equal(3, attempts)
    }

[<Fact>]
let ``retry gives up after max retries`` () =
    task {
        let mutable attempts = 0

        let eff: Effect<unit, RetryError, int> =
            Effect(fun () _ ->
                task {
                    attempts <- attempts + 1
                    return Error Transient
                })

        let! result =
            eff
            |> EffectSchedule.retry (Schedule.recurs 3)
            |> Effect.run ()

        Assert.Equal(Error Transient, result)
        Assert.Equal(4, attempts) // 1 initial + 3 retries
    }

[<Fact>]
let ``once retries exactly once`` () =
    task {
        let mutable attempts = 0

        let eff: Effect<unit, RetryError, int> =
            Effect(fun () _ ->
                task {
                    attempts <- attempts + 1
                    return Error Transient
                })

        let! result =
            eff
            |> EffectSchedule.retry Schedule.once
            |> Effect.run ()

        Assert.Equal(Error Transient, result)
        Assert.Equal(2, attempts) // 1 initial + 1 retry
    }

[<Fact>]
let ``repeat runs effect multiple times`` () =
    task {
        let mutable count = 0

        let eff: Effect<unit, RetryError, int> =
            Effect(fun () _ ->
                task {
                    count <- count + 1
                    return Ok count
                })

        let! result =
            eff
            |> EffectSchedule.repeat (Schedule.recurs 3)
            |> Effect.run ()

        Assert.Equal(Ok 4, result) // 1 initial + 3 repeats
        Assert.Equal(4, count)
    }

[<Fact>]
let ``repeat stops on error`` () =
    task {
        let mutable count = 0

        let eff: Effect<unit, RetryError, int> =
            Effect(fun () _ ->
                task {
                    count <- count + 1
                    if count = 3 then
                        return Error Fatal
                    else
                        return Ok count
                })

        let! result =
            eff
            |> EffectSchedule.repeat (Schedule.recurs 10)
            |> Effect.run ()

        Assert.Equal(Error Fatal, result)
        Assert.Equal(3, count)
    }

[<Fact>]
let ``maxRetries limits schedule`` () =
    task {
        let mutable attempts = 0

        let eff: Effect<unit, RetryError, int> =
            Effect(fun () _ ->
                task {
                    attempts <- attempts + 1
                    return Error Transient
                })

        let schedule =
            Schedule.spaced (TimeSpan.Zero)
            |> Schedule.maxRetries 2

        let! result =
            eff
            |> EffectSchedule.retry schedule
            |> Effect.run ()

        Assert.Equal(Error Transient, result)
        Assert.Equal(3, attempts) // 1 initial + 2 retries
    }

[<Fact>]
let ``exponential schedule increases delays`` () =
    let schedule = Schedule.exponential<string> (TimeSpan.FromMilliseconds 100.0)

    match schedule.Step "x" 0 with
    | Continue delay -> Assert.Equal(100.0, delay.TotalMilliseconds)
    | Done -> failwith "Expected Continue"

    match schedule.Step "x" 1 with
    | Continue delay -> Assert.Equal(200.0, delay.TotalMilliseconds)
    | Done -> failwith "Expected Continue"

    match schedule.Step "x" 2 with
    | Continue delay -> Assert.Equal(400.0, delay.TotalMilliseconds)
    | Done -> failwith "Expected Continue"

    match schedule.Step "x" 3 with
    | Continue delay -> Assert.Equal(800.0, delay.TotalMilliseconds)
    | Done -> failwith "Expected Continue"

[<Fact>]
let ``exponentialN stops after N retries`` () =
    let schedule = Schedule.exponentialN<string> (TimeSpan.FromMilliseconds 100.0) 2

    match schedule.Step "x" 0 with
    | Continue _ -> ()
    | Done -> failwith "Expected Continue"

    match schedule.Step "x" 1 with
    | Continue _ -> ()
    | Done -> failwith "Expected Continue"

    match schedule.Step "x" 2 with
    | Continue _ -> failwith "Expected Done"
    | Done -> ()

[<Fact>]
let ``spacedN retries with fixed delay N times`` () =
    task {
        let mutable attempts = 0

        let eff: Effect<unit, RetryError, int> =
            Effect(fun () _ ->
                task {
                    attempts <- attempts + 1
                    return Error Transient
                })

        let! result =
            eff
            |> EffectSchedule.retry (Schedule.spacedN (TimeSpan.Zero) 2)
            |> Effect.run ()

        Assert.Equal(Error Transient, result)
        Assert.Equal(3, attempts) // 1 initial + 2 retries
    }

[<Fact>]
let ``spaced schedule always continues`` () =
    let schedule = Schedule.spaced<string> (TimeSpan.FromMilliseconds 50.0)

    match schedule.Step "x" 0 with
    | Continue delay -> Assert.Equal(50.0, delay.TotalMilliseconds)
    | Done -> failwith "Expected Continue"

    match schedule.Step "x" 100 with
    | Continue delay -> Assert.Equal(50.0, delay.TotalMilliseconds)
    | Done -> failwith "Expected Continue"

[<Fact>]
let ``jitter adds randomness to delays`` () =
    let schedule =
        Schedule.spaced<string> (TimeSpan.FromMilliseconds 100.0)
        |> Schedule.jitter 50.0

    let delays =
        [ for i in 0..9 ->
            match schedule.Step "x" i with
            | Continue delay -> delay.TotalMilliseconds
            | Done -> failwith "Expected Continue" ]

    // All delays should be between 100 and 150
    for d in delays do
        Assert.True(d >= 100.0 && d <= 150.0, $"Delay {d} out of range")

    // At least some variation (not all identical)
    let distinct = delays |> List.distinct |> List.length
    Assert.True(distinct > 1, "Expected some variation in jittered delays")

[<Fact>]
let ``retry with spaced delay actually waits`` () =
    task {
        let mutable attempts = 0
        let sw = System.Diagnostics.Stopwatch.StartNew()

        let eff: Effect<unit, RetryError, int> =
            Effect(fun () _ ->
                task {
                    attempts <- attempts + 1
                    if attempts < 3 then return Error Transient
                    else return Ok 42
                })

        let! result =
            eff
            |> EffectSchedule.retry (Schedule.spaced (TimeSpan.FromMilliseconds 30.0) |> Schedule.maxRetries 5)
            |> Effect.run ()

        Assert.Equal(Ok 42, result)
        Assert.True(sw.ElapsedMilliseconds >= 50L, $"Expected >= 50ms, got {sw.ElapsedMilliseconds}")
    }

[<Fact>]
let ``repeat stops on initial error`` () =
    task {
        let eff: Effect<unit, RetryError, int> = Effect.fail Transient

        let! result =
            eff
            |> EffectSchedule.repeat (Schedule.recurs 5)
            |> Effect.run ()

        Assert.Equal(Error Transient, result)
    }

[<Fact>]
let ``repeat stops when schedule says Done`` () =
    task {
        let mutable count = 0

        let eff: Effect<unit, RetryError, int> =
            Effect(fun () _ ->
                task {
                    count <- count + 1
                    return (Ok count: Result<int, RetryError>)
                })

        let! result =
            eff
            |> EffectSchedule.repeat Schedule.once
            |> Effect.run ()

        Assert.Equal(Ok 2, result)
        Assert.Equal(2, count)
    }

[<Fact>]
let ``repeat with spaced delay actually waits`` () =
    task {
        let mutable count = 0
        let sw = System.Diagnostics.Stopwatch.StartNew()

        let eff: Effect<unit, RetryError, int> =
            Effect(fun () _ ->
                task {
                    count <- count + 1
                    return (Ok count: Result<int, RetryError>)
                })

        let! result =
            eff
            |> EffectSchedule.repeat (Schedule.spacedN (TimeSpan.FromMilliseconds 30.0) 2)
            |> Effect.run ()

        Assert.Equal(Ok 3, result)
        Assert.True(sw.ElapsedMilliseconds >= 50L)
    }

/// S1: an exponential schedule must not crash after many attempts
[<Fact>]
let ``exponential schedule keeps working after many attempts`` () =
    let schedule: Schedule<string> = Schedule.exponential (TimeSpan.FromSeconds 1.0)

    match schedule.Step "err" 60 with
    | Continue delay -> Assert.True(delay > TimeSpan.Zero)
    | Done -> failwith "an unbounded exponential schedule should continue"

[<Fact>]
let ``exponential schedule is capped at the longest delay Task.Delay accepts`` () =
    let schedule: Schedule<string> = Schedule.exponential (TimeSpan.FromSeconds 1.0)

    match schedule.Step "err" 60 with
    | Continue delay -> Assert.Equal(Schedule.longestDelay, delay)
    | Done -> failwith "expected Continue"

[<Fact>]
let ``maxDelay caps every delay of a schedule`` () =
    let schedule: Schedule<string> =
        Schedule.exponential (TimeSpan.FromMilliseconds 100.0) |> Schedule.maxDelay (TimeSpan.FromMilliseconds 300.0)

    let delays =
        [ for n in 0..4 ->
              match schedule.Step "err" n with
              | Continue d -> d.TotalMilliseconds
              | Done -> -1.0 ]

    Assert.Equal<float list>([ 100.0; 200.0; 300.0; 300.0; 300.0 ], delays)
