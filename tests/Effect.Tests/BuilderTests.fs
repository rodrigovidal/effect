module Eff.Tests.BuilderTests

open System.Threading.Tasks
open Xunit
open Eff

type AppError =
    | DbError of string
    | ValidationError of string

type IUserRepo =
    abstract FindById: int -> Task<Result<string, AppError>>

type IAppEnv =
    abstract UserRepo: IUserRepo

[<Fact>]
let ``effect CE returns a value`` () =
    task {
        let eff = effect { return 42 }
        let! result = Effect.run () eff
        Assert.Equal(Ok 42, result)
    }

[<Fact>]
let ``effect CE binds successful effects`` () =
    task {
        let eff =
            effect {
                let! a = Effect.succeed 10
                let! b = Effect.succeed 20
                return a + b
            }

        let! result = Effect.run () eff
        Assert.Equal(Ok 30, result)
    }

[<Fact>]
let ``effect CE short-circuits on error`` () =
    task {
        let mutable reached = false

        let eff =
            effect {
                let! _ = Effect.fail (DbError "connection lost")
                reached <- true
                return 42
            }

        let! result = Effect.run () eff
        Assert.Equal(Error(DbError "connection lost"), result)
        Assert.False(reached)
    }

[<Fact>]
let ``effect CE accesses environment`` () =
    task {
        let eff =
            effect {
                let! env = Effect.env<IAppEnv, AppError>
                let! user = Effect.fromTaskResult (fun () -> env.UserRepo.FindById 1)
                return user
            }

        let mockRepo =
            { new IUserRepo with
                member _.FindById id =
                    Task.FromResult(Ok $"User-{id}") }

        let env =
            { new IAppEnv with
                member _.UserRepo = mockRepo }

        let! result = Effect.run env eff
        Assert.Equal(Ok "User-1", result)
    }

[<Fact>]
let ``effect CE handles errors from services`` () =
    task {
        let eff =
            effect {
                let! env = Effect.env<IAppEnv, AppError>
                let! user = Effect.fromTaskResult (fun () -> env.UserRepo.FindById 999)
                return user
            }

        let mockRepo =
            { new IUserRepo with
                member _.FindById _ =
                    Task.FromResult(Error(DbError "not found")) }

        let env =
            { new IAppEnv with
                member _.UserRepo = mockRepo }

        let! result = Effect.run env eff
        Assert.Equal(Error(DbError "not found"), result)
    }

[<Fact>]
let ``effect CE with returnFrom`` () =
    task {
        let inner = Effect.succeed "hello"
        let eff = effect { return! inner }
        let! result = Effect.run () eff
        Assert.Equal(Ok "hello", result)
    }

[<Fact>]
let ``effect CE composes with map`` () =
    task {
        let eff =
            effect {
                let! x = Effect.succeed 5
                return x
            }
            |> Effect.map (fun x -> x * 3)

        let! result = Effect.run () eff
        Assert.Equal(Ok 15, result)
    }

[<Fact>]
let ``effect CE composes with catchAll`` () =
    task {
        let eff =
            effect {
                let! _ = Effect.fail (ValidationError "bad input")
                return "unreachable"
            }
            |> Effect.catchAll (fun err ->
                match err with
                | ValidationError msg -> Effect.succeed $"recovered: {msg}"
                | other -> Effect.fail other)

        let! result = Effect.run () eff
        Assert.Equal(Ok "recovered: bad input", result)
    }

[<Fact>]
let ``effect CE supports try/with`` () =
    task {
        let eff =
            effect {
                try
                    failwith "boom"
                    return 0
                with ex ->
                    return 42
            }

        let! result = Effect.run () eff
        Assert.Equal(Ok 42, result)
    }

[<Fact>]
let ``effect CE supports try/finally`` () =
    task {
        let mutable finalized = false

        let eff =
            effect {
                try
                    return 10
                finally
                    finalized <- true
            }

        let! result = Effect.run () eff
        Assert.Equal(Ok 10, result)
        Assert.True(finalized)
    }

[<Fact>]
let ``effect CE supports use`` () =
    task {
        let mutable disposed = false

        let resource =
            { new System.IDisposable with
                member _.Dispose() = disposed <- true }

        let eff =
            effect {
                use _ = resource
                return 42
            }

        let! result = Effect.run () eff
        Assert.Equal(Ok 42, result)
        Assert.True(disposed)
    }

[<Fact>]
let ``effect CE supports while`` () =
    task {
        let mutable i = 0

        let eff =
            effect {
                while i < 5 do
                    i <- i + 1
            }

        let! result = Effect.run () eff
        Assert.Equal(Ok(), result)
        Assert.Equal(5, i)
    }

[<Fact>]
let ``effect CE while short-circuits on error`` () =
    task {
        let mutable i = 0

        let eff: Effect<unit, AppError, unit> =
            effect {
                while i < 10 do
                    i <- i + 1
                    if i = 3 then
                        do! Effect.fail (DbError "stop")
            }

        let! result = Effect.run () eff
        Assert.Equal(Error(DbError "stop"), result)
        Assert.Equal(3, i)
    }

[<Fact>]
let ``effect CE supports for`` () =
    task {
        let mutable sum = 0

        let eff =
            effect {
                for x in [ 1; 2; 3; 4; 5 ] do
                    sum <- sum + x
            }

        let! result = Effect.run () eff
        Assert.Equal(Ok(), result)
        Assert.Equal(15, sum)
    }

[<Fact>]
let ``effect CE for short-circuits on error`` () =
    task {
        let mutable count = 0

        let eff: Effect<unit, AppError, unit> =
            effect {
                for x in [ 1; 2; 3; 4; 5 ] do
                    count <- count + 1
                    if x = 3 then
                        do! Effect.fail (ValidationError "bad")
            }

        let! result = Effect.run () eff
        Assert.Equal(Error(ValidationError "bad"), result)
        Assert.Equal(3, count)
    }

[<Fact>]
let ``effect CE combine short-circuits on first error`` () =
    task {
        let mutable reached = false

        let eff: Effect<unit, AppError, int> =
            effect {
                do! Effect.fail (DbError "fail")
                reached <- true
                return 42
            }

        let! result = Effect.run () eff
        Assert.Equal(Error(DbError "fail"), result)
        Assert.False(reached)
    }
