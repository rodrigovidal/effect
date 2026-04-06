namespace EffectFs

open System
open System.Threading
open System.Threading.Tasks

type Layer<'RIn, 'E, 'ROut> =
    { Build: 'RIn -> CancellationToken -> Task<Result<'ROut * (unit -> Task<unit>), 'E>> }

module Layer =

    let fromEffect (eff: Effect<'RIn, 'E, 'ROut>) : Layer<'RIn, 'E, 'ROut> =
        { Build = fun rIn ct ->
            task {
                let (Effect f) = eff
                match! f rIn ct with
                | Ok rOut -> return Ok(rOut, fun () -> task { () })
                | Error e -> return Error e
            } }

    let scoped (acquire: Effect<'RIn, 'E, 'ROut>) (release: 'ROut -> Task<unit>) : Layer<'RIn, 'E, 'ROut> =
        { Build = fun rIn ct ->
            task {
                let (Effect f) = acquire
                match! f rIn ct with
                | Ok rOut -> return Ok(rOut, fun () -> release rOut)
                | Error e -> return Error e
            } }

    let scopedDisposable (acquire: Effect<'RIn, 'E, #IDisposable>) : Layer<'RIn, 'E, #IDisposable> =
        { Build = fun rIn ct ->
            task {
                let (Effect f) = acquire
                match! f rIn ct with
                | Ok rOut ->
                    return Ok(rOut, fun () ->
                        rOut.Dispose()
                        task { () })
                | Error e -> return Error e
            } }

    let map (f: 'ROut1 -> 'ROut2) (layer: Layer<'RIn, 'E, 'ROut1>) : Layer<'RIn, 'E, 'ROut2> =
        { Build = fun rIn ct ->
            task {
                match! layer.Build rIn ct with
                | Ok(rOut, release) -> return Ok(f rOut, release)
                | Error e -> return Error e
            } }

    let mapError (f: 'E1 -> 'E2) (layer: Layer<'RIn, 'E1, 'ROut>) : Layer<'RIn, 'E2, 'ROut> =
        { Build = fun rIn ct ->
            task {
                match! layer.Build rIn ct with
                | Ok(rOut, release) -> return Ok(rOut, release)
                | Error e -> return Error(f e)
            } }

    let compose (second: Layer<'RMid, 'E, 'ROut>) (first: Layer<'RIn, 'E, 'RMid>) : Layer<'RIn, 'E, 'ROut> =
        { Build = fun rIn ct ->
            task {
                match! first.Build rIn ct with
                | Ok(rMid, release1) ->
                    match! second.Build rMid ct with
                    | Ok(rOut, release2) ->
                        let combinedRelease () =
                            task {
                                do! release2 ()
                                do! release1 ()
                            }
                        return Ok(rOut, combinedRelease)
                    | Error e ->
                        do! release1 ()
                        return Error e
                | Error e -> return Error e
            } }

    let merge
        (layer1: Layer<'RIn, 'E, 'R1>)
        (layer2: Layer<'RIn, 'E, 'R2>)
        : Layer<'RIn, 'E, 'R1 * 'R2> =
        { Build = fun rIn ct ->
            task {
                match! layer1.Build rIn ct with
                | Ok(r1, release1) ->
                    match! layer2.Build rIn ct with
                    | Ok(r2, release2) ->
                        let combinedRelease () =
                            task {
                                do! release2 ()
                                do! release1 ()
                            }
                        return Ok((r1, r2), combinedRelease)
                    | Error e ->
                        do! release1 ()
                        return Error e
                | Error e -> return Error e
            } }

    let build (layer: Layer<unit, 'E, 'ROut>) : Task<Result<'ROut * (unit -> Task<unit>), 'E>> =
        layer.Build () CancellationToken.None

    let buildAndRun (layer: Layer<unit, 'E, 'R>) (eff: Effect<'R, 'E, 'A>) : Task<Result<'A, 'E>> =
        task {
            match! layer.Build () CancellationToken.None with
            | Ok(env, release) ->
                let (Effect f) = eff
                let mutable exn: exn option = None
                let mutable result = Unchecked.defaultof<Result<'A, 'E>>

                try
                    let! r = f env CancellationToken.None
                    result <- r
                with ex ->
                    exn <- Some ex

                do! release ()

                match exn with
                | Some ex -> return raise (System.AggregateException(ex))
                | None -> return result
            | Error e -> return Error e
        }
