module Eff.Tests.PlatformSafetyTests

open System
open System.IO
open System.Net
open System.Net.Http
open System.Threading
open System.Threading.Tasks
open Xunit
open Eff
open Eff.Platform

/// A handler that answers after delayMs, honouring the request's cancellation.
type SlowHandler(delayMs: int) =
    inherit HttpMessageHandler()

    override _.SendAsync(_request, ct) =
        task {
            do! Task.Delay(delayMs, ct)
            return new HttpResponseMessage(HttpStatusCode.OK, Content = new StringContent("late"))
        }

/// Content whose body takes delayMs to read, honouring cancellation.
type SlowContent(delayMs: int) =
    inherit HttpContent()

    override _.SerializeToStreamAsync(stream: Stream, _context: TransportContext) : Task =
        task {
            do! Task.Delay(delayMs)
            do! stream.WriteAsync(Text.Encoding.UTF8.GetBytes "body", 0, 4)
        }

    override _.SerializeToStreamAsync(stream: Stream, _context: TransportContext, ct: CancellationToken) : Task =
        task {
            do! Task.Delay(delayMs, ct)
            do! stream.WriteAsync(Text.Encoding.UTF8.GetBytes "body", 0, 4)
        }

    override _.TryComputeLength(length: byref<int64>) =
        length <- -1L
        false

/// P1: cancelling the caller must propagate, not turn into a typed Timeout error
[<Fact>]
let ``Http get propagates the caller's cancellation instead of returning Timeout`` () =
    task {
        let client = Http.fromHttpClient (new HttpClient(new SlowHandler(5000)))
        use cts = new CancellationTokenSource()

        let running = client.Get "http://test/slow" |> Effect.runWithCancellation () cts.Token
        do! Task.Delay 50
        cts.Cancel()

        let! _ = Assert.ThrowsAnyAsync<OperationCanceledException>(fun () -> running :> Task)
        ()
    }

/// The fix for P1 must keep a real HttpClient timeout as a typed Timeout error.
[<Fact>]
let ``Http get still returns Timeout when the HttpClient times out`` () =
    task {
        let httpClient = new HttpClient(new SlowHandler(5000), Timeout = TimeSpan.FromMilliseconds 50.0)
        let client = Http.fromHttpClient httpClient

        let! result = client.Get "http://test/slow" |> Effect.run ()

        match result with
        | Error(Timeout url) -> Assert.Equal("http://test/slow", url)
        | other -> failwithf "expected Timeout, got %A" other
    }

/// P2: reading the body must not turn the caller's cancellation into RequestFailed
[<Fact>]
let ``Http getText propagates the caller's cancellation instead of returning RequestFailed`` () =
    task {
        use response = new HttpResponseMessage(HttpStatusCode.OK, Content = new SlowContent(5000))
        use cts = new CancellationTokenSource()

        let running = Http.getText response |> Effect.runWithCancellation () cts.Token
        do! Task.Delay 50
        cts.Cancel()

        let! _ = Assert.ThrowsAnyAsync<OperationCanceledException>(fun () -> running :> Task)
        ()
    }

/// P3: path-based errors must carry the path, not the exception message
[<Fact>]
let ``DirectoryNotFound carries the path that was asked for`` () =
    task {
        let path = Path.Combine(Path.GetTempPath(), $"missing-{Guid.NewGuid()}", "file.txt")
        let! result = FileSystem.live.ReadAllText path |> Effect.run ()

        match result with
        | Error(DirectoryNotFound p) -> Assert.Equal(path, p)
        | other -> failwithf "expected DirectoryNotFound, got %A" other
    }

[<Fact>]
let ``FileNotFound carries the path that was asked for`` () =
    task {
        let path = Path.Combine(Path.GetTempPath(), $"missing-{Guid.NewGuid()}.txt")
        let! result = FileSystem.live.ReadAllText path |> Effect.run ()

        match result with
        | Error(FileNotFound p) -> Assert.Equal(path, p)
        | other -> failwithf "expected FileNotFound, got %A" other
    }

/// P4: platform services can be used inside an effect { } that has its own environment
type IAppEnv =
    abstract Http: IHttpClient
    abstract Files: IFileSystem
    abstract Console: IConsole

type OkHandler() =
    inherit HttpMessageHandler()
    override _.SendAsync(_request, _ct) =
        Task.FromResult(new HttpResponseMessage(HttpStatusCode.OK, Content = new StringContent("pong")))

type AppError =
    | Http of HttpError
    | Files of FileSystemError
    | Console of ConsoleError

[<Fact>]
let ``platform services work inside an effect with its own environment`` () =
    task {
        let test = Console.testConsole ()
        let path = Path.Combine(Path.GetTempPath(), $"env-{Guid.NewGuid()}.txt")

        let env =
            { new IAppEnv with
                member _.Http = Http.fromHttpClient (new HttpClient(new OkHandler()))
                member _.Files = FileSystem.live
                member _.Console = test.Console }

        let program: Effect<IAppEnv, AppError, string> =
            effect {
                let! env = Effect.env<IAppEnv, AppError>
                use! response = env.Http.Get "http://test/ping" |> Effect.mapError Http
                let! body = Http.getText response |> Effect.mapError Http
                do! env.Files.WriteAllText(path, body) |> Effect.mapError Files
                let! back = env.Files.ReadAllText path |> Effect.mapError Files
                do! env.Console.WriteLine back |> Effect.mapError Console
                return back
            }

        let! result = Effect.run env program
        File.Delete path

        Assert.Equal(Ok "pong", result)
        Assert.Equal<string list>([ "pong" ], List.ofSeq test.Output)
    }

/// P3 for two-path operations: blame the missing source, else the destination
[<Fact>]
let ``Copy blames the source when it is missing and the destination otherwise`` () =
    task {
        let dir = Path.Combine(Path.GetTempPath(), $"copy-{Guid.NewGuid()}")
        Directory.CreateDirectory dir |> ignore
        let source = Path.Combine(dir, "source.txt")
        let missingDest = Path.Combine(dir, "no-such-dir", "dest.txt")

        let! missingSource = FileSystem.live.Copy(source, Path.Combine(dir, "x.txt")) |> Effect.run ()
        File.WriteAllText(source, "data")
        let! missingDir = FileSystem.live.Copy(source, missingDest) |> Effect.run ()
        Directory.Delete(dir, true)

        match missingSource, missingDir with
        | Error(FileNotFound s), Error(DirectoryNotFound d) ->
            Assert.Equal(source, s)
            Assert.Equal(missingDest, d)
        | other -> failwithf "unexpected %A" other
    }
