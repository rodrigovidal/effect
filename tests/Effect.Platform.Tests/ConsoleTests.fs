module Eff.Tests.ConsoleTests

open Xunit
open Eff
open Eff.Platform

[<Fact>]
let ``testConsole writeLine captures output`` () =
    task {
        let tc = Console.testConsole ()

        let program =
            effect {
                do! Console.writeLine "hello" tc.Console
                do! Console.writeLine "world" tc.Console
            }

        let! result = Effect.run () program
        Assert.Equal(Ok(), result)
        Assert.Equal<string list>([ "hello"; "world" ], tc.Output |> Seq.toList)
    }

[<Fact>]
let ``testConsole write captures output`` () =
    task {
        let tc = Console.testConsole ()

        let program =
            effect {
                do! Console.write "hi" tc.Console
            }

        let! result = Effect.run () program
        Assert.Equal(Ok(), result)
        Assert.Equal<string list>([ "hi" ], tc.Output |> Seq.toList)
    }

[<Fact>]
let ``testConsole readLine returns queued input`` () =
    task {
        let tc = Console.testConsole ()
        tc.Input.Enqueue("input1")
        tc.Input.Enqueue("input2")

        let program =
            effect {
                let! line1 = Console.readLine tc.Console
                let! line2 = Console.readLine tc.Console
                return (line1, line2)
            }

        let! result = Effect.run () program
        Assert.Equal(Ok(Some "input1", Some "input2"), result)
    }

[<Fact>]
let ``testConsole readLine returns None when empty`` () =
    task {
        let tc = Console.testConsole ()

        let! result = Console.readLine tc.Console |> Effect.run ()
        Assert.Equal(Ok None, result)
    }

[<Fact>]
let ``testConsole writeError captures errors`` () =
    task {
        let tc = Console.testConsole ()

        let program =
            effect {
                do! Console.writeError "oops" tc.Console
                do! Console.writeError "bad" tc.Console
            }

        let! result = Effect.run () program
        Assert.Equal(Ok(), result)
        Assert.Equal<string list>([ "oops"; "bad" ], tc.Errors |> Seq.toList)
    }

[<Fact>]
let ``testConsole interactive program`` () =
    task {
        let tc = Console.testConsole ()
        tc.Input.Enqueue("Alice")

        let program =
            effect {
                do! Console.writeLine "What is your name?" tc.Console
                let! name = Console.readLine tc.Console

                match name with
                | Some n -> do! Console.writeLine $"Hello, {n}!" tc.Console
                | None -> do! Console.writeLine "No input" tc.Console
            }

        let! result = Effect.run () program
        Assert.Equal(Ok(), result)
        Assert.Equal<string list>([ "What is your name?"; "Hello, Alice!" ], tc.Output |> Seq.toList)
    }
