/// Documented guarantees of the parallel combinators and of Semaphore and Deferred, checked
/// under every interleaving Coyote explores.
module Eff.Tests.Coyote.CombinatorTests

open System.Threading
open System.Threading.Tasks
open Microsoft.Coyote.Specifications
open Xunit
open Eff
open Eff.Tests.Coyote.Harness

/// Counts itself as running, yields, and ends with result. Ignores cancellation.
let private stubborn (running: int ref) (yields: int) (result: Result<int, string>) : Effect<unit, string, int> =
    Effect(fun () _ ->
        task {
            Interlocked.Increment(&running.contents) |> ignore

            for _ in 1..yields do
                do! Task.Yield()

            Interlocked.Decrement(&running.contents) |> ignore
            return result
        })

[<Fact>]
let ``zipPar awaits the other effect before returning the first failure`` () =
    check "zipPar/awaits-other" (fun () ->
        task {
            let running = ref 0
            let! r = EffectConcurrency.zipPar (stubborn running 1 (Error "e")) (stubborn running 3 (Ok 1)) |> runEffect
            Specification.Assert((running.Value = 0), sprintf "%d effect(s) still running after zipPar returned" running.Value)
            Specification.Assert((r = Error "e"), sprintf "expected Error e, got %A" r)
        })

[<Fact>]
let ``raceFirst awaits the losers before returning`` () =
    check "raceFirst/awaits-losers" (fun () ->
        task {
            let running = ref 0
            let! r = EffectConcurrency.raceFirst [ stubborn running 1 (Ok 1); stubborn running 3 (Ok 2) ] |> runEffect
            Specification.Assert((running.Value = 0), sprintf "%d effect(s) still running after raceFirst returned" running.Value)
            Specification.Assert((r = Ok 1 || r = Ok 2), sprintf "unexpected result %A" r)
        })

[<Fact>]
let ``raceAll skips a typed failure and returns the success`` () =
    check "raceAll/first-success" (fun () ->
        task {
            let running = ref 0
            let! r = EffectConcurrency.raceAll [ stubborn running 1 (Error "e"); stubborn running 3 (Ok 2) ] |> runEffect
            Specification.Assert((running.Value = 0), sprintf "%d effect(s) still running after raceAll returned" running.Value)
            Specification.Assert((r = Ok 2), sprintf "expected Ok 2, got %A" r)
        })

[<Fact>]
let ``forEachPar never runs more than maxParallel and keeps input order`` () =
    check "forEachPar/limit-and-order" (fun () ->
        task {
            let inside = ref 0
            let worst = ref 0

            let item (i: int) : Effect<unit, string, int> =
                Effect(fun () _ ->
                    task {
                        let n = Interlocked.Increment(&inside.contents)
                        if n > worst.Value then worst.Value <- n
                        do! Task.Yield()
                        Interlocked.Decrement(&inside.contents) |> ignore
                        return Ok i
                    })

            let! r = EffectConcurrency.forEachPar 2 [ 1; 2; 3; 4 ] item |> runEffect
            Specification.Assert((worst.Value <= 2), sprintf "%d items ran at once" worst.Value)
            Specification.Assert((r = Ok [ 1; 2; 3; 4 ]), sprintf "unexpected result %A" r)
        })

[<Fact>]
let ``Semaphore lets one fiber in at a time and gets its permit back`` () =
    check "semaphore/mutual-exclusion" (fun () ->
        task {
            let inside = ref 0
            let worst = ref 0

            let body: Effect<unit, string, unit> =
                Effect(fun () _ ->
                    task {
                        let n = Interlocked.Increment(&inside.contents)
                        if n > worst.Value then worst.Value <- n
                        do! Task.Yield()
                        Interlocked.Decrement(&inside.contents) |> ignore
                        return Ok()
                    })

            let program: Effect<unit, string, int> =
                effect {
                    let! sem = Semaphore.make 1
                    let! f1 = Semaphore.withPermit sem body |> EffectConcurrency.forkEffect
                    let! f2 = Semaphore.withPermit sem body |> EffectConcurrency.forkEffect
                    let! f3 = Semaphore.withPermit sem body |> EffectConcurrency.forkEffect
                    do! Fiber.join f1
                    do! Fiber.join f2
                    do! Fiber.join f3
                    return! Semaphore.available sem
                }

            let! r = runEffect program
            Specification.Assert((worst.Value = 1), sprintf "%d fibers held the permit at once" worst.Value)
            Specification.Assert((r = Ok 1), sprintf "expected 1 permit back, got %A" r)
        })

[<Fact>]
let ``Deferred is completed by exactly one of two racing fibers`` () =
    check "deferred/one-winner" (fun () ->
        task {
            let program: Effect<unit, string, bool * bool * int> =
                effect {
                    let! d = Deferred.make<unit, string, int> ()
                    let! f1 = Deferred.succeed 1 d |> EffectConcurrency.forkEffect
                    let! f2 = Deferred.succeed 2 d |> EffectConcurrency.forkEffect
                    let! a = Fiber.join f1
                    let! b = Fiber.join f2
                    let! v = Deferred.await d
                    return (a, b, v)
                }

            let! r = runEffect program

            match r with
            | Ok(a, b, v) when a <> b && v = (if a then 1 else 2) -> ()
            | other -> Specification.Assert(false, sprintf "unexpected outcome %A" other)
        })
