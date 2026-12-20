module Eff.Tests.Coyote.ReproTests

open System
open System.Threading
open System.Threading.Tasks
open Xunit
open Eff
open Eff.Tests.Coyote.Harness

let private gate = obj ()

[<Fact>]
let ``repro: Monitor.IsEntered`` () =
    exploreSingle (fun () ->
        task {
            do! Task.Yield()
            Monitor.IsEntered gate |> ignore
        } :> Task) |> ignore

[<Fact>]
let ``repro: F# lock`` () =
    exploreSingle (fun () ->
        task {
            do! Task.Yield()
            lock gate (fun () -> ())
        } :> Task) |> ignore

[<Fact>]
let ``repro: plain task, no assert`` () =
    explore false (fun () ->
        task {
            let a = Task.Run(Func<Task>(fun () -> task { do! Task.Yield() } :> Task))
            let b = Task.Run(Func<Task>(fun () -> task { do! Task.Yield() } :> Task))
            do! Task.WhenAll(a, b)
        } :> Task) |> ignore

[<Fact>]
let ``repro: Ref get alone`` () =
    exploreSingle (fun () ->
        task {
            do! Task.Yield()
            let! r = (Ref.make 0: Effect<unit, unit, Ref<int>>) |> Effect.run ()
            match r with
            | Ok r ->
                let! v = (Ref.get r: Effect<unit, unit, int>) |> Effect.run ()
                if v <> Ok 0 then failwith $"{v}"
            | Error() -> ()
        } :> Task) |> ignore

type private Holder() =
    let gate = obj ()
    member _.Gate = gate

[<Fact>]
let ``repro: lock on an object field`` () =
    exploreSingle (fun () ->
        task {
            do! Task.Yield()
            let h = Holder()
            if isNull h.Gate then failwith "gate is null"
            lock h.Gate (fun () -> ())
        } :> Task) |> ignore

let private yieldThenLock () : Task<unit> =
    task {
        do! Task.Yield()
        lock gate (fun () -> ())
    }

[<Fact>]
let ``repro: StartNew on the default scheduler, then lock`` () =
    explore false (fun () ->
        task {
            let run () =
                Task.Factory
                    .StartNew(
                        (fun () -> yieldThenLock ()),
                        CancellationToken.None,
                        TaskCreationOptions.DenyChildAttach,
                        TaskScheduler.Default)
                    .Unwrap()
            let a = run ()
            let b = run ()
            let! _ = Task.WhenAll(a, b)
            ()
        } :> Task) |> ignore

[<Fact>]
let ``repro: Task.Run, then lock`` () =
    explore false (fun () ->
        task {
            let run () = Task.Run(Func<Task>(fun () -> yieldThenLock () :> Task))
            do! Task.WhenAll(run (), run ())
        } :> Task) |> ignore

[<Fact>]
let ``repro: fire-and-forget continuation that locks`` () =
    explore false (fun () ->
        task {
            let work = Task.Run(Func<Task>(fun () -> yieldThenLock () :> Task))
            work.ConfigureAwait(false).GetAwaiter().UnsafeOnCompleted(fun () -> lock gate (fun () -> ()))
            do! work
        } :> Task) |> ignore

[<Fact>]
let ``repro: fire-and-forget continuation that locks, awaited by the test`` () =
    explore false (fun () ->
        task {
            let work = Task.Run(Func<Task>(fun () -> yieldThenLock () :> Task))
            let tcs = TaskCompletionSource()
            work.ConfigureAwait(false).GetAwaiter().UnsafeOnCompleted(fun () ->
                lock gate (fun () -> ())
                tcs.SetResult())
            do! tcs.Task
        } :> Task) |> ignore

/// A bounded Channel with a concurrent writer and reader, no library code: shows whether Coyote
/// can follow System.Threading.Channels (a framework assembly it does not rewrite).
[<Fact>]
let ``repro: bounded Channel with a concurrent writer`` () =
    Harness.check "repro/raw-channel" (fun () ->
        task {
            let channel = System.Threading.Channels.Channel.CreateBounded<int>(1)

            let writer =
                Task.Run(fun () ->
                    task {
                        do! channel.Writer.WriteAsync 1
                        do! channel.Writer.WriteAsync 2
                        do! channel.Writer.WriteAsync 3
                    }
                    :> Task)

            let! a = channel.Reader.ReadAsync()
            let! b = channel.Reader.ReadAsync()
            let! c = channel.Reader.ReadAsync()
            do! writer
            Microsoft.Coyote.Specifications.Specification.Assert(([ a; b; c ] = [ 1; 2; 3 ]), "out of order")
        })
