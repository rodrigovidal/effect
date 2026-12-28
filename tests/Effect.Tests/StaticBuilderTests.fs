module Eff.Tests.StaticBuilderTests

open System
open System.Runtime.CompilerServices
open System.Threading
open System.Threading.Tasks
open Xunit
open Eff

type StaticError =
    | DbError of string
    | ValidationError of string

[<Fact>]
let ``effectStatic returns a value`` () =
    task {
        let eff = effectStatic { return 42 }
        let! result = Effect.run () eff
        Assert.Equal((Ok 42 : Result<int, StaticError>), result)
    }

[<Fact>]
let ``effectStatic binds successful effects and is cold / re-runnable`` () =
    task {
        let mutable runs = 0

        let eff =
            effectStatic {
                let! a = Effect.fromTask (fun () -> runs <- runs + 1; Task.FromResult(10 + runs))
                let! b = Effect.succeed 20
                return a + b
            }

        let! r1 = Effect.run () eff
        let! r2 = Effect.run () eff
        Assert.Equal((Ok 31 : Result<int, StaticError>), r1)
        Assert.Equal((Ok 32 : Result<int, StaticError>), r2)
    }

[<Fact>]
let ``effectStatic short-circuits on error in Bind and Combine`` () =
    task {
        let mutable reachedBind = false
        let mutable reachedCombine = false

        let effBind =
            effectStatic {
                let! _ = Effect.fail (DbError "lost")
                reachedBind <- true
                return 42
            }

        let effCombine =
            effectStatic {
                do! Effect.fail (ValidationError "bad")
                reachedCombine <- true
                return 42
            }

        let! r1 = Effect.run () effBind
        let! r2 = Effect.run () effCombine
        Assert.Equal(Error(DbError "lost"), r1)
        Assert.Equal(Error(ValidationError "bad"), r2)
        Assert.False(reachedBind)
        Assert.False(reachedCombine)
    }

[<Fact>]
let ``effectStatic handles async suspensions and multiple awaits`` () =
    task {
        let eff: Effect<int, StaticError, int> =
            effectStatic {
                let! env = Effect.env<int, StaticError>
                let! a =
                    Effect.fromTask (fun () ->
                        task {
                            do! Task.Yield()
                            return env + 10
                        })
                let! b =
                    Effect.fromTask (fun () ->
                        task {
                            do! Task.Delay 5
                            return a * 2
                        })
                return b + 1
            }

        let! result = Effect.run 5 eff
        Assert.Equal(Ok 31, result)
    }

[<Fact>]
let ``effectStatic supports ReturnFrom sync and async`` () =
    task {
        let syncEff: Effect<unit, StaticError, int> = effectStatic { return! Effect.succeed 7 }
        let asyncEff: Effect<unit, StaticError, int> =
            effectStatic {
                return!
                    Effect.fromTask (fun () ->
                        task {
                            do! Task.Yield()
                            return 9
                        })
            }

        let! r1 = Effect.run () syncEff
        let! r2 = Effect.run () asyncEff
        Assert.Equal(Ok 7, r1)
        Assert.Equal(Ok 9, r2)
    }

[<Fact>]
let ``effectStatic supports try/with and does not swallow cancellation`` () =
    task {
        let eff: Effect<unit, StaticError, int> =
            effectStatic {
                try
                    failwith "boom"
                    return 0
                with _ ->
                    return 42
            }

        let! r = Effect.run () eff
        Assert.Equal(Ok 42, r)

        use cts = new CancellationTokenSource()
        cts.Cancel()

        let cancelledEff: Effect<unit, StaticError, int> =
            effectStatic {
                try
                    do! Effect.fromTask (fun () -> task { do! Task.Delay(1000, cts.Token) })
                    return 0
                with _ ->
                    return 99
            }

        let! ex =
            Assert.ThrowsAnyAsync<OperationCanceledException>(fun () ->
                Effect.runWithCancellation () cts.Token cancelledEff :> Task)

        Assert.NotNull(ex)
    }

[<Fact>]
let ``effectStatic supports try/finally and use including sync throw`` () =
    task {
        let mutable finalized = false
        let mutable disposed = false

        let d =
            { new IDisposable with
                member _.Dispose() = disposed <- true }

        let eff: Effect<unit, StaticError, int> =
            effectStatic {
                try
                    use _r = d
                    let x: int = failwith "kaboom"
                    return x
                finally
                    finalized <- true
            }

        let! _ = Assert.ThrowsAsync<Exception>(fun () -> Effect.run () eff :> Task)
        Assert.True(finalized)
        Assert.True(disposed)
    }

[<Fact>]
let ``effectStatic while supports short-circuit, cooperative yielding, and cancellation`` () =
    task {
        let mutable i = 0

        let eff: Effect<unit, StaticError, int> =
            effectStatic {
                while i < 3000 do
                    i <- i + 1

                return i
            }

        let! r = Effect.run () eff
        Assert.Equal(Ok 3000, r)

        let mutable stoppedAt = 0

        let errEff: Effect<unit, StaticError, unit> =
            effectStatic {
                while stoppedAt < 10 do
                    stoppedAt <- stoppedAt + 1
                    if stoppedAt = 4 then
                        do! Effect.fail (DbError "stop")
            }

        let! rErr = Effect.run () errEff
        Assert.Equal(Error(DbError "stop"), rErr)
        Assert.Equal(4, stoppedAt)

        use cts = new CancellationTokenSource()
        cts.Cancel()
        let mutable ran = 0

        let cancelEff: Effect<unit, StaticError, unit> =
            effectStatic {
                for _ in 1..1000 do
                    ran <- ran + 1
            }

        let! _ =
            Assert.ThrowsAnyAsync<OperationCanceledException>(fun () ->
                Effect.runWithCancellation () cts.Token cancelEff :> Task)

        Assert.Equal(0, ran)

        let mutable asyncSteps = 0

        let asyncWhileEff: Effect<unit, StaticError, int> =
            effectStatic {
                while asyncSteps < 5 do
                    do! Effect.fromTask (fun () -> task { do! Task.Yield() })
                    asyncSteps <- asyncSteps + 1

                return asyncSteps
            }

        let! rAsync = Effect.run () asyncWhileEff
        Assert.Equal(Ok 5, rAsync)
    }

let rec private countDownStatic (n: int) : Effect<unit, StaticError, int> =
    effectStatic {
        if n = 0 then
            return 0
        else
            let! x = Effect.succeed 1
            let! rest = countDownStatic (n - 1)
            return x + rest
    }

let rec private countDownStaticTail (n: int) : Effect<unit, StaticError, int> =
    effectStatic {
        if n = 0 then
            return 42
        else
            do! Effect.succeed ()
            return! countDownStaticTail (n - 1)
    }

[<Fact>]
let ``effectStatic deep recursion does not overflow the stack`` () =
    task {
        let! r1 = countDownStatic 50_000 |> Effect.run ()
        let! r2 = countDownStaticTail 50_000 |> Effect.run ()
        Assert.Equal(Ok 50_000, r1)
        Assert.Equal(Ok 42, r2)
    }

[<Fact>]
let ``effectStatic fused EffectOp env and Ref operations work`` () =
    task {
        let eff: Effect<int ref, StaticError, int> =
            effectStatic {
                let! atomic = Ref.make 0
                let mutable i = 0

                while i < 100 do
                    let! (envCell: int ref) = EffectOp.env
                    envCell.Value <- envCell.Value + 1
                    let! cur = EffectOp.refGet atomic
                    do! EffectOp.refSet (cur + 2) atomic
                    i <- i + 1

                let! envVal = EffectOp.readEnv (fun (cell: int ref) -> cell.Value)
                let! refVal = EffectOp.refGet atomic
                return envVal + refVal
            }

        let! r = Effect.run (ref 0) eff
        Assert.Equal(Ok 300, r)
    }

[<Fact>]
let ``effectStatic concurrent re-runs of the same Effect value have isolated state`` () =
    task {
        let eff: Effect<int, StaticError, int> =
            effectStatic {
                let! start = EffectOp.env
                let mutable acc = start

                for i in 1..10 do
                    do! Effect.fromTask (fun () -> task { do! Task.Yield() })
                    acc <- acc + i

                return acc
            }

        let! results =
            [| 0..31 |]
            |> Array.map (fun seed -> Effect.run seed eff)
            |> Task.WhenAll

        for seed in 0..31 do
            Assert.Equal(Ok(seed + 55), results[seed])
    }

[<Fact>]
let ``effectStatic generates static IAsyncStateMachine structs`` () =
    let stateMachines =
        typeof<StaticError>.Assembly.GetTypes()
        |> Array.filter (fun t ->
            typeof<IAsyncStateMachine>.IsAssignableFrom t
            && not (isNull t.FullName)
            && t.FullName.Contains("StaticBuilderTests"))

    Assert.True(stateMachines.Length >= 8, $"Expected static state machines in StaticBuilderTests, found {stateMachines.Length}")
