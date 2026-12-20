module SensorPipeline.App

open System
open System.Collections.Concurrent
open Eff

// A console tour of the time-based and concurrent stream operators:
//   1. debounce + flatMapPar — search as you type
//   2. retry + flatMapPar + groupedWithin — flaky sensors, readings written in batches
//   3. repeat — polling a health check on a schedule

let private stopwatch = Diagnostics.Stopwatch.StartNew()

/// Fibers log from several threads at once: build the whole line first, then write it in one go.
let log (msg: string) =
    let line = sprintf "  [%4d ms] %s" stopwatch.ElapsedMilliseconds msg
    lock stopwatch (fun () -> Console.WriteLine line)

// ── 1. Search as you type ───────────────────────────────────────

type SearchError = SearchFailed of query: string

/// What the user types: a burst of keystrokes, a pause, another burst.
let keystrokes: Stream<unit, SearchError, string> =
    [ 0, "e"; 30, "ef"; 30, "eff"; 30, "effe"; 30, "effec"; 30, "effect"
      400, "s"; 30, "st"; 30, "str"; 30, "stre"; 30, "strea"; 30, "stream" ]
    |> Stream.fromList
    |> Stream.mapEffect (fun (waitMs, text) ->
        effect {
            do! Effect.sleep waitMs
            log $"typed  \"{text}\""
            return text
        })

/// A fake search backend: the hits for a query arrive one by one.
let search (query: string) : Stream<unit, SearchError, string> =
    [ 1..3 ]
    |> Stream.fromList
    |> Stream.mapEffect (fun i ->
        effect {
            do! Effect.sleep 40
            return $"{query} result #{i}"
        })

let searchAsYouType: Effect<unit, SearchError, unit> =
    keystrokes
    // Only search once the user has stopped typing for 150 ms (or the input ends)...
    |> Stream.debounce (TimeSpan.FromMilliseconds 150.0)
    |> Stream.tap (fun q -> log $"search \"{q}\"")
    // ...and run up to 2 searches at once, their hits flowing out as they arrive.
    |> Stream.flatMapPar 2 search
    |> Stream.runForEach (fun hit -> log $"hit    {hit}")

// ── 2. Flaky sensors, batched writes ────────────────────────────

type SensorError = ConnectionLost of sensor: string

type Reading = { Sensor: string; Value: float }

/// How many times each sensor has been connected to.
let private connections = ConcurrentDictionary<string, int>()

/// A sensor stream: connect, then 4 readings 50 ms apart. The "humidity" sensor drops its
/// first two connections before it sends anything.
let sensor (name: string, offset: float) : Stream<unit, SensorError, Reading> =
    let connect =
        effect {
            let attempt = connections.AddOrUpdate(name, 1, fun _ n -> n + 1)
            do! Effect.sleep 20

            if name = "humidity" && attempt <= 2 then
                log $"{name}: connection {attempt} lost"
                return! Effect.fail (ConnectionLost name)
            else
                log $"{name}: connected (attempt {attempt})"
        }

    Stream.fromEffect connect
    |> Stream.flatMap (fun () ->
        Stream.range 1 4
        |> Stream.mapEffect (fun i ->
            effect {
                do! Effect.sleep 50
                return { Sensor = name; Value = offset + float i }
            }))
    // Reconnect after a typed error: 3 more tries, 100 ms then 200 ms then 400 ms apart.
    |> Stream.retry (Schedule.exponentialN (TimeSpan.FromMilliseconds 100.0) 3)

/// Pretend database write: one round trip per batch, not per reading.
let writeBatch (batch: Reading list) : Effect<unit, SensorError, unit> =
    effect {
        do! Effect.sleep 10
        let summary = batch |> List.map (fun r -> $"{r.Sensor}={r.Value}") |> String.concat ", "
        log $"wrote batch of {batch.Length}: {summary}"
    }

let collectReadings: Effect<unit, SensorError, unit> =
    Stream.fromList [ "temperature", 20.0; "pressure", 1010.0; "humidity", 40.0 ]
    // All three sensors at once; each one retries on its own.
    |> Stream.flatMapPar 3 sensor
    // A batch of 5, or whatever arrived within 120 ms of the batch's first reading.
    |> Stream.groupedWithin 5 (TimeSpan.FromMilliseconds 120.0)
    |> Stream.runForEachEffect writeBatch

// ── 3. Polling on a schedule ────────────────────────────────────

let healthCheck: Effect<unit, string, string> =
    effect {
        do! Effect.sleep 5
        return "healthy"
    }

let pollHealth: Effect<unit, string, int> =
    Stream.fromEffect healthCheck
    |> Stream.tap (fun status -> log $"health: {status}")
    // Run the check again 3 more times, 150 ms after each one ends.
    |> Stream.repeat (Schedule.spacedN (TimeSpan.FromMilliseconds 150.0) 3)
    |> Stream.runCount

// ── Run all three ───────────────────────────────────────────────

let runAll () =
    task {
        printfn "1. Search as you type (debounce + flatMapPar)"
        let! r1 = searchAsYouType |> Effect.run ()
        printfn "  -> %A\n" r1

        printfn "2. Flaky sensors, batched writes (retry + flatMapPar + groupedWithin)"
        let! r2 = collectReadings |> Effect.run ()
        printfn "  -> %A\n" r2

        printfn "3. Polling (repeat)"
        let! r3 = pollHealth |> Effect.run ()
        printfn "  -> %A checks" r3
    }
