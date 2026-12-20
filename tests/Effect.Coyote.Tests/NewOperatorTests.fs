/// The stream operators added after the review rounds (flatMapPar, groupedWithin, debounce,
/// retry), under every interleaving Coyote explores. Coyote also fires their timers (Task.Delay
/// on the live clock) at any point, so time-based groups and quiet periods end anywhere.
module Eff.Tests.Coyote.NewOperatorTests

open System
open System.Threading
open System.Threading.Tasks
open Microsoft.Coyote.Specifications
open Xunit
open Eff
open Eff.Tests.Coyote.Harness

/// A stream that yields to the scheduler before each item, counting itself in running from its
/// start until it ends, however it ends.
let private yielding (running: int ref) (items: int list) : Stream<unit, string, int> =
    Stream(fun () ct emit ->
        task {
            Interlocked.Increment(&running.contents) |> ignore

            try
                let mutable go = true
                let mutable rest = items

                while go && not rest.IsEmpty do
                    do! Task.Yield()
                    ct.ThrowIfCancellationRequested()
                    let! more = emit rest.Head
                    rest <- rest.Tail
                    go <- more

                return Ok()
            finally
                Interlocked.Decrement(&running.contents) |> ignore
        })

/// A stream that emits nothing and only ends when cancelled, counted in running meanwhile.
let private hanging (running: int ref) : Stream<unit, string, int> =
    Stream(fun () ct _ ->
        task {
            Interlocked.Increment(&running.contents) |> ignore

            try
                let tcs = TaskCompletionSource()
                use _ = ct.Register(fun () -> tcs.TrySetResult() |> ignore)
                do! tcs.Task
                ct.ThrowIfCancellationRequested()
                return Ok()
            finally
                Interlocked.Decrement(&running.contents) |> ignore
        })

/// Runs the stream with emit as its consumer: its result, or the exception it ended with.
let private run (stream: Stream<unit, string, 'A>) (emit: 'A -> Task<bool>) : Task<Choice<Result<unit, string>, exn>> =
    let (Stream f) = stream

    task {
        try
            let! r = f () CancellationToken.None emit
            return Choice1Of2 r
        with ex ->
            return Choice2Of2 ex
    }

let private collector () =
    let got = ResizeArray<'A>()
    got, (fun (a: 'A) -> lock got (fun () -> got.Add a); Task.FromResult true)

[<Fact>]
let ``flatMapPar delivers every item, each inner stream in order, at most n at once`` () =
    check "flatMapPar/items" (fun () ->
        task {
            let running = ref 0
            let active = ref 0
            let peak = ref 0

            let inner (i: int) =
                let (Stream f) = yielding running [ i * 10; i * 10 + 1 ]

                Stream(fun () ct emit ->
                    task {
                        let now = Interlocked.Increment(&active.contents)
                        let mutable seen = Volatile.Read(&peak.contents)

                        while now > seen && Interlocked.CompareExchange(&peak.contents, now, seen) <> seen do
                            seen <- Volatile.Read(&peak.contents)

                        try
                            return! f () ct emit
                        finally
                            Interlocked.Decrement(&active.contents) |> ignore
                    })

            let got, emit = collector ()
            let! r = run (Stream.fromList [ 1; 2; 3 ] |> Stream.flatMapPar 2 inner) emit
            let items = List.ofSeq got
            Specification.Assert((r = Choice1Of2(Ok())), sprintf "flatMapPar ended with %A" r)
            Specification.Assert((List.sort items = [ 10; 11; 20; 21; 30; 31 ]), sprintf "the consumer got %A" items)

            for i in 1..3 do
                let mine = items |> List.filter (fun x -> x / 10 = i)
                Specification.Assert((mine = [ i * 10; i * 10 + 1 ]), sprintf "stream %d came out as %A" i mine)

            Specification.Assert((peak.Value <= 2), sprintf "%d inner streams ran at once" peak.Value)
            Specification.Assert((running.Value = 0), "an inner stream still runs")
        })

[<Fact>]
let ``flatMapPar: a failing inner stream stops the ones that hang`` () =
    check "flatMapPar/failure-stops-hanging" (fun () ->
        task {
            let running = ref 0

            let inner i =
                if i = 2 then
                    Stream(fun () _ _ ->
                        task {
                            do! Task.Yield()
                            return Error "e"
                        })
                else
                    hanging running

            let! r = run (Stream.fromList [ 1; 2; 3 ] |> Stream.flatMapPar 3 inner) (fun _ -> Task.FromResult true)
            Specification.Assert((r = Choice1Of2(Error "e")), sprintf "flatMapPar ended with %A" r)
            Specification.Assert((running.Value = 0), "an inner stream still runs")
        })

[<Fact>]
let ``flatMapPar: once the consumer stops, nothing runs and the consumer is not called again`` () =
    check "flatMapPar/consumer-stops" (fun () ->
        task {
            let running = ref 0
            let calls = ref 0

            let emit (_: int) =
                let n = Interlocked.Increment(&calls.contents)
                Task.FromResult(n < 2)

            let inner i = if i = 1 then hanging running else yielding running [ i; i; i ]
            let! r = run (Stream.fromList [ 1; 2; 3 ] |> Stream.flatMapPar 3 inner) emit
            Specification.Assert((r = Choice1Of2(Ok())), sprintf "flatMapPar ended with %A" r)
            Specification.Assert((calls.Value = 2), sprintf "the consumer was called %d times after asking to stop at 2" calls.Value)
            Specification.Assert((running.Value = 0), "an inner stream still runs")
        })

[<Fact>]
let ``groupedWithin keeps every item, in order, in groups of at most size`` () =
    check "groupedWithin/items" (fun () ->
        task {
            let running = ref 0
            let got, emit = collector ()

            let! r =
                run (yielding running [ 1..5 ] |> Stream.groupedWithin 2 (TimeSpan.FromMilliseconds 10.0)) emit

            let groups = List.ofSeq got
            Specification.Assert((r = Choice1Of2(Ok())), sprintf "groupedWithin ended with %A" r)
            Specification.Assert((List.concat groups = [ 1..5 ]), sprintf "the groups were %A" groups)
            Specification.Assert((groups |> List.forall (fun g -> not g.IsEmpty && g.Length <= 2)), sprintf "the groups were %A" groups)
            Specification.Assert((running.Value = 0), "the upstream still runs")
        })

[<Fact>]
let ``groupedWithin: once the consumer stops, the upstream is stopped`` () =
    check "groupedWithin/consumer-stops" (fun () ->
        task {
            let running = ref 0
            let calls = ref 0

            let emit (_: int list) =
                let n = Interlocked.Increment(&calls.contents)
                Task.FromResult(n < 1)

            let! r =
                run (Stream.concat (yielding running [ 1; 2; 3 ]) (hanging running) |> Stream.groupedWithin 2 (TimeSpan.FromMilliseconds 10.0)) emit

            Specification.Assert((r = Choice1Of2(Ok())), sprintf "groupedWithin ended with %A" r)
            Specification.Assert((calls.Value = 1), sprintf "the consumer was called %d times after asking to stop" calls.Value)
            Specification.Assert((running.Value = 0), "the upstream still runs")
        })

[<Fact>]
let ``debounce always delivers the last item, and only items in their order`` () =
    check "debounce/last-item" (fun () ->
        task {
            let running = ref 0
            let got, emit = collector ()
            let! r = run (yielding running [ 1..4 ] |> Stream.debounce (TimeSpan.FromMilliseconds 10.0)) emit
            let items = List.ofSeq got
            Specification.Assert((r = Choice1Of2(Ok())), sprintf "debounce ended with %A" r)
            Specification.Assert((List.tryLast items = Some 4), sprintf "the consumer got %A" items)
            Specification.Assert((items = List.sort (List.distinct items)), sprintf "the consumer got %A" items)
            Specification.Assert((running.Value = 0), "the upstream still runs")
        })

[<Fact>]
let ``retry runs the stream again from the start, and a stop is final`` () =
    check "retry/rerun" (fun () ->
        task {
            let runs = ref 0

            let flaky: Stream<unit, string, int> =
                Stream(fun () _ emit ->
                    task {
                        let n = Interlocked.Increment(&runs.contents)
                        do! Task.Yield()
                        let! _ = emit 1
                        if n = 1 then return Error "first" else return Ok()
                    })

            let got, emit = collector ()
            let! r = run (flaky |> Stream.retry (Schedule.spaced (TimeSpan.FromMilliseconds 5.0))) emit
            Specification.Assert((r = Choice1Of2(Ok())), sprintf "retry ended with %A" r)
            Specification.Assert((List.ofSeq got = [ 1; 1 ]), sprintf "the consumer got %A" (List.ofSeq got))
            Specification.Assert((runs.Value = 2), sprintf "the stream ran %d times" runs.Value)
        })
