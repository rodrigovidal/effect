module Eff.Tests.ReviewRegressionTests

open System
open System.IO
open System.Net
open System.Net.Http
open System.Threading
open System.Threading.Tasks
open Xunit
open Eff
open Eff.Platform

type SeqHandler(responses: HttpStatusCode list) =
    inherit HttpMessageHandler()
    let mutable remaining = responses
    override _.SendAsync(_req, _ct) =
        let code = List.head remaining
        remaining <- List.tail remaining
        Task.FromResult(new HttpResponseMessage(code, Content = new StringContent("x")))

let tempDir () =
    let d = Path.Combine(Path.GetTempPath(), "review-" + Guid.NewGuid().ToString("N"))
    Directory.CreateDirectory d |> ignore
    d

[<Fact>]
let ``R1 Send can be retried like Get`` () =
    task {
        let client = Http.fromHttpClient (new HttpClient(new SeqHandler([ HttpStatusCode.ServiceUnavailable; HttpStatusCode.OK ])))
        let! result =
            client.Send(fun () -> new HttpRequestMessage(HttpMethod.Get, "http://test/x"))
            |> EffectSchedule.retry (Schedule.recurs 2)
            |> Effect.map (fun r -> int r.StatusCode)
            |> Effect.run ()
        Assert.Equal(Ok 200, result)
    }

[<Fact>]
let ``R2 Copy blames the path as of run time, not construction time`` () =
    task {
        let dir = tempDir ()
        try
            let src = Path.Combine(dir, "src.txt")
            let dest = Path.Combine(dir, "missing", "dest.txt")
            let copy = FileSystem.live.Copy(src, dest)   // built before src exists
            File.WriteAllText(src, "hi")
            let! result = copy |> Effect.run ()
            Assert.Equal(sprintf "%A" (Error(DirectoryNotFound dest): Result<unit,_>), sprintf "%A" result)
        finally
            Directory.Delete(dir, true)
    }

[<Fact>]
let ``R3 Copy of an unreadable source blames the source`` () =
    task {
        let dir = tempDir ()
        let src = Path.Combine(dir, "src.txt")
        try
            let dest = Path.Combine(dir, "dest.txt")
            File.WriteAllText(src, "hi")
            File.SetUnixFileMode(src, UnixFileMode.None)
            let! result = FileSystem.live.Copy(src, dest) |> Effect.run ()
            Assert.Equal(sprintf "%A" (Error(AccessDenied src): Result<unit,_>), sprintf "%A" result)
        finally
            File.SetUnixFileMode(src, UnixFileMode.UserRead ||| UnixFileMode.UserWrite)
            Directory.Delete(dir, true)
    }

[<Fact>]
let ``R4 testConsole survives concurrent writes`` () =
    task {
        let t = Console.testConsole ()
        let n = 20000
        let workers =
            [ for _ in 1..8 ->
                Task.Run(fun () ->
                    task {
                        for i in 1..n do
                            let! _ = t.Console.WriteLine(string i) |> Effect.run ()
                            ()
                    } :> Task) ]
        do! Task.WhenAll workers
        Assert.Equal(8 * n, t.Output.Count)
    }

type BlockingReader(release: ManualResetEventSlim) =
    inherit TextReader()
    override _.ReadLine() =
        release.Wait()
        "late"

[<Fact>]
let ``R5 live Console ReadLine honours cancellation`` () =
    task {
        let original = Console.In
        use release = new ManualResetEventSlim(false)
        Console.SetIn(new BlockingReader(release))
        try
            use cts = new CancellationTokenSource()
            let running =
                Task.Run<Result<string option, ConsoleError>>(fun () ->
                    Console.live.ReadLine() |> Effect.runWithCancellation () cts.Token)
            do! Task.Delay 100
            cts.Cancel()
            let! winner = Task.WhenAny(running, Task.Delay 2000)
            let cancelledPromptly = obj.ReferenceEquals(winner, running) && running.IsCanceled
            release.Set()
            Assert.True(cancelledPromptly, "ReadLine kept blocking after cancellation")
        finally
            Console.SetIn original
    }

[<Fact>]
let ``R6 reading a disposed response is a defect, not RequestFailed`` () =
    task {
        let resp = new HttpResponseMessage(HttpStatusCode.OK, Content = new StringContent("x"))
        resp.Dispose()
        let! ex = Assert.ThrowsAnyAsync<ObjectDisposedException>(fun () -> Http.getText resp |> Effect.run () :> Task)
        Assert.NotNull ex
    }

[<Fact>]
let ``Timeout from Send reports the URL resolved against BaseAddress`` () =
    task {
        let httpClient =
            new HttpClient(new PlatformSafetyTests.SlowHandler(5000), BaseAddress = Uri "http://test/api/", Timeout = TimeSpan.FromMilliseconds 50.0)
        let client = Http.fromHttpClient httpClient

        let! result = client.Send(fun () -> new HttpRequestMessage(HttpMethod.Get, "items")) |> Effect.run ()

        match result with
        | Error(HttpError.Timeout url) -> Assert.Equal("http://test/api/items", url)
        | other -> failwithf "expected Timeout, got %A" other
    }
