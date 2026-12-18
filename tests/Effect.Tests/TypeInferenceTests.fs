/// Common shapes of effect { } code, written without type annotations. The point of this file is
/// that it compiles: a builder change that breaks type inference (as an overloaded Return once
/// did) breaks the build here. The tests only check that the shapes also run.
module Eff.Tests.TypeInferenceTests

open System
open Xunit
open Eff

type InferError =
    | NotFound
    | Invalid of string

// Generic helpers whose types are inferred entirely from their bodies.
let returnIt x = effect { return x }
let returnUnit () = effect { return () }
let bindAndReturn eff = effect {
    let! x = eff
    return x
}
let returnFrom eff = effect { return! eff }
let pair a b = effect {
    let! x = a
    let! y = b
    return x, y
}

let ifWithoutElse flag = effect {
    if flag then
        do! Effect.succeed ()
}

let branches n = effect {
    match n with
    | 0 -> return! Effect.fail NotFound
    | n when n < 0 -> return! Effect.fail (Invalid "negative")
    | n -> return n * 2
}

let trailingDo eff = effect {
    let! _ = eff
    do! Effect.succeed ()
}

let loops (items: int list) = effect {
    let mutable total = 0

    for i in items do
        total <- total + i

    while total > 100 do
        total <- total - 100

    return total
}

let rec countdown n = effect {
    if n = 0 then
        return 0
    else
        let! rest = countdown (n - 1)
        return rest + 1
}

let tryWithFinally eff = effect {
    try
        try
            return! eff
        with _ ->
            return -1
    finally
        ()
}

let usingResource () = effect {
    use r = { new IDisposable with member _.Dispose() = () }
    ignore r
    return 1
}

let lambdas () = [ (fun x -> effect { return x + 1 }); (fun x -> effect { return x * 2 }) ]

[<Fact>]
let ``inferred shapes compile and run`` () =
    task {
        let! a = returnIt 1 |> Effect.run ()
        Assert.Equal((Ok 1: Result<int, InferError>), a)

        let! b = returnUnit () |> Effect.run ()
        Assert.Equal((Ok(): Result<unit, InferError>), b)

        let! c = bindAndReturn (Effect.succeed "x") |> Effect.run ()
        Assert.Equal((Ok "x": Result<string, InferError>), c)

        let! d = returnFrom (Effect.succeed 2.5) |> Effect.run ()
        Assert.Equal((Ok 2.5: Result<float, InferError>), d)

        let! e = pair (Effect.succeed 1) (Effect.succeed "y") |> Effect.run ()
        Assert.Equal((Ok(1, "y"): Result<int * string, InferError>), e)

        let! f = ifWithoutElse true |> Effect.run ()
        Assert.Equal((Ok(): Result<unit, InferError>), f)

        let! g = branches 0 |> Effect.run ()
        Assert.Equal(Error NotFound, g)

        let! h = trailingDo (Effect.succeed 3) |> Effect.run ()
        Assert.Equal((Ok(): Result<unit, InferError>), h)

        let! i = loops [ 60; 70 ] |> Effect.run ()
        Assert.Equal((Ok 30: Result<int, InferError>), i)

        let! j = countdown 10 |> Effect.run ()
        Assert.Equal((Ok 10: Result<int, InferError>), j)

        let! k = tryWithFinally (Effect.succeed 4) |> Effect.run ()
        Assert.Equal((Ok 4: Result<int, InferError>), k)

        let! l = usingResource () |> Effect.run ()
        Assert.Equal((Ok 1: Result<int, InferError>), l)

        let! m = lambdas () |> List.map (fun f -> f 5) |> Effect.collectAll |> Effect.run ()
        Assert.Equal((Ok [ 6; 10 ]: Result<int list, InferError>), m)
    }
