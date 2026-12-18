module Eff.Tests.ScopeTests

open System
open System.Threading
open System.Threading.Tasks
open Xunit
open Eff

let private resource (log: ResizeArray<string>) (name: string) (scope: Scope<unit, string>) =
    Scope.acquireRelease
        (effect {
            log.Add $"acquire {name}"
            return name
        })
        (fun n -> effect { log.Add $"release {n}" })
        scope

[<Fact>]
let ``resources are released newest first when the effect succeeds`` () =
    task {
        let log = ResizeArray()

        let! result =
            Effect.scoped (fun scope -> effect {
                let! a = resource log "a" scope
                let! b = resource log "b" scope
                log.Add "use"
                return a + b
            })
            |> Effect.run ()

        Assert.Equal(Ok "ab", result)
        Assert.Equal<string list>([ "acquire a"; "acquire b"; "use"; "release b"; "release a" ], List.ofSeq log)
    }

[<Fact>]
let ``resources are released after a typed error, a defect and cancellation`` () =
    task {
        let log = ResizeArray()

        let! failed =
            Effect.scoped (fun scope -> effect {
                let! _ = resource log "a" scope
                return! Effect.fail "boom"
            })
            |> Effect.run ()

        Assert.Equal((Error "boom": Result<unit, string>), failed)
        Assert.Equal("release a", log.[log.Count - 1])

        log.Clear()

        let dies =
            Effect.scoped (fun scope -> effect {
                let! _ = resource log "b" scope
                failwith "defect"
            })

        let! ex = Assert.ThrowsAsync<Exception>(fun () -> Effect.run () dies :> Task)
        Assert.Equal("defect", ex.Message)
        Assert.Equal("release b", log.[log.Count - 1])

        log.Clear()
        use cts = new CancellationTokenSource()

        let waits =
            Effect.scoped (fun scope -> effect {
                let! _ = resource log "c" scope
                cts.Cancel()
                do! Effect.sleep -1
            })

        let! _ = Assert.ThrowsAnyAsync<OperationCanceledException>(fun () -> Effect.runWithCancellation () cts.Token waits :> Task)
        Assert.Equal("release c", log.[log.Count - 1])
    }

[<Fact>]
let ``a failed acquire adds nothing, and the earlier resources are released`` () =
    task {
        let log = ResizeArray()

        let! result =
            Effect.scoped (fun scope -> effect {
                let! _ = resource log "a" scope
                let! _ = Scope.acquireRelease (Effect.fail "no") (fun _ -> effect { log.Add "wrong" }) scope
                return ()
            })
            |> Effect.run ()

        Assert.Equal((Error "no": Result<unit, string>), result)
        Assert.Equal<string list>([ "acquire a"; "release a" ], List.ofSeq log)
    }

[<Fact>]
let ``every finalizer runs even when some fail`` () =
    task {
        let log = ResizeArray()

        let throwing name =
            Effect.fromTask (fun () -> task {
                log.Add name
                failwith name
            })

        let scoped =
            Effect.scoped (fun scope -> effect {
                do! Scope.addFinalizer (effect { log.Add "first" }) scope
                do! Scope.addFinalizer (throwing "second") scope
                do! Scope.addFinalizer (throwing "third") scope
                return 1
            })

        let! ex = Assert.ThrowsAsync<AggregateException>(fun () -> Effect.run () scoped :> Task)
        Assert.Equal<string list>([ "third"; "second"; "first" ], List.ofSeq log)
        Assert.Equal<string list>([ "third"; "second" ], ex.InnerExceptions |> Seq.map (fun e -> e.Message) |> List.ofSeq)
    }

[<Fact>]
let ``a finalizer's typed error fails a successful effect, but not a failed one`` () =
    task {
        let! a =
            Effect.scoped (fun scope -> effect {
                do! Scope.addFinalizer (Effect.fail "cleanup") scope
                return 1
            })
            |> Effect.run ()

        Assert.Equal(Error "cleanup", a)

        let! b =
            Effect.scoped (fun scope -> effect {
                do! Scope.addFinalizer (Effect.fail "cleanup") scope
                return! Effect.fail "body"
            })
            |> Effect.run ()

        Assert.Equal((Error "body": Result<int, string>), b)
    }

[<Fact>]
let ``a scope used after it closed releases right away and throws`` () =
    task {
        let log = ResizeArray()
        let! leaked = Effect.scoped (fun scope -> Effect.succeed scope) |> Effect.run ()

        match leaked with
        | Ok scope ->
            Assert.True(scope.IsClosed)
            let late = resource log "late" scope
            let! _ = Assert.ThrowsAsync<ObjectDisposedException>(fun () -> Effect.run () late :> Task)
            Assert.Equal<string list>([ "acquire late"; "release late" ], List.ofSeq log)
        | Error e -> failwith e
    }

type private AsyncResource(log: ResizeArray<string>) =
    interface IDisposable with
        member _.Dispose() = log.Add "Dispose"

    interface IAsyncDisposable with
        member _.DisposeAsync() =
            log.Add "DisposeAsync"
            ValueTask.CompletedTask

[<Fact>]
let ``acquireDisposable disposes, asynchronously when it can`` () =
    task {
        let log = ResizeArray()

        let! _ =
            Effect.scoped (fun scope -> effect {
                let! _ = Scope.acquireDisposable (Effect.succeed (new AsyncResource(log))) scope
                let! _ = Scope.acquireDisposable (Effect.succeed (new IO.MemoryStream())) scope
                return ()
            })
            |> Effect.run ()
            : Task<Result<unit, string>>

        Assert.Equal<string list>([ "DisposeAsync" ], List.ofSeq log)
    }
