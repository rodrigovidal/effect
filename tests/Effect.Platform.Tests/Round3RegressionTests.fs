module Eff.Tests.Round3RegressionTests

open System
open System.IO
open System.Net
open System.Net.Http
open System.Threading
open System.Threading.Tasks
open Xunit
open Eff
open Eff.Platform

let private tempDir () =
    let d = Path.Combine(Path.GetTempPath(), "r3-" + Guid.NewGuid().ToString("N"))
    Directory.CreateDirectory d |> ignore
    d

[<Fact>]
let ``A FileNotFound for a relative path carries the requested path`` () =
    task {
        let rel = $"missing-{Guid.NewGuid():N}.txt"
        let! result = FileSystem.live.ReadAllText rel |> Effect.run ()
        Assert.Equal(sprintf "%A" (Error(FileNotFound rel): Result<string, _>), sprintf "%A" result)
    }

[<Fact>]
let ``B Copy with a relative missing source carries the requested source`` () =
    task {
        let rel = $"missing-{Guid.NewGuid():N}.txt"
        let dir = tempDir ()
        try
            let! result = FileSystem.live.Copy(rel, Path.Combine(dir, "d.txt")) |> Effect.run ()
            Assert.Equal(sprintf "%A" (Error(FileNotFound rel): Result<unit, _>), sprintf "%A" result)
        finally
            Directory.Delete(dir, true)
    }

[<Fact>]
let ``C Move out of a read-only directory does not blame the destination`` () =
    task {
        let dir = tempDir ()
        let srcDir = Path.Combine(dir, "src")
        Directory.CreateDirectory srcDir |> ignore
        let src = Path.Combine(srcDir, "a.txt")
        File.WriteAllText(src, "x")
        let dest = Path.Combine(dir, "b.txt")
        File.SetUnixFileMode(srcDir, UnixFileMode.UserRead ||| UnixFileMode.UserExecute)
        try
            let! result = FileSystem.live.Move(src, dest) |> Effect.run ()
            match result with
            | Error(AccessDenied p) -> Assert.NotEqual<string>(dest, p)
            | other -> failwithf "expected AccessDenied, got %A" other
        finally
            File.SetUnixFileMode(srcDir, UnixFileMode.UserRead ||| UnixFileMode.UserWrite ||| UnixFileMode.UserExecute)
            Directory.Delete(dir, true)
    }

[<Fact>]
let ``D Timeout from Get reports the URL resolved against BaseAddress like Send`` () =
    task {
        let httpClient =
            new HttpClient(new PlatformSafetyTests.SlowHandler(5000), BaseAddress = Uri "http://test/api/", Timeout = TimeSpan.FromMilliseconds 50.0)
        let! result = (Http.fromHttpClient httpClient).Get "items" |> Effect.run ()
        match result with
        | Error(HttpError.Timeout url) -> Assert.Equal("http://test/api/items", url)
        | other -> failwithf "expected Timeout, got %A" other
    }

[<Fact>]
let ``E Timeout from Send keeps the URL escaped as sent`` () =
    task {
        let httpClient = new HttpClient(new PlatformSafetyTests.SlowHandler(5000), Timeout = TimeSpan.FromMilliseconds 50.0)
        let! result =
            (Http.fromHttpClient httpClient).Send(fun () -> new HttpRequestMessage(HttpMethod.Get, "http://test/a%20b"))
            |> Effect.run ()
        match result with
        | Error(HttpError.Timeout url) -> Assert.Equal("http://test/a%20b", url)
        | other -> failwithf "expected Timeout, got %A" other
    }

[<Fact>]
let ``F Send with a throwing createRequest is a defect`` () =
    task {
        let client = Http.fromHttpClient (new HttpClient(new PlatformSafetyTests.OkHandler()))
        let! _ =
            Assert.ThrowsAsync<InvalidOperationException>(fun () ->
                client.Send(fun () -> raise (InvalidOperationException "boom")) |> Effect.run () :> Task)
        ()
    }

type StatusThrowingHandler() =
    inherit HttpMessageHandler()
    override _.SendAsync(_r, _ct) =
        Task.FromException<HttpResponseMessage>(HttpRequestException("proxy said no", null, HttpStatusCode.BadGateway))

[<Fact>]
let ``G HttpRequestException carrying a status code keeps it`` () =
    task {
        let! result = (Http.fromHttpClient (new HttpClient(new StatusThrowingHandler()))).Get "http://test/x" |> Effect.run ()
        match result with
        | Error(RequestFailed(_, Some 502)) -> ()
        | other -> failwithf "expected RequestFailed with 502, got %A" other
    }

[<Fact>]
let ``H Delete of a directory path is not AccessDenied`` () =
    task {
        let dir = tempDir ()
        try
            let! result = FileSystem.live.Delete dir |> Effect.run ()
            match result with
            | Error(AccessDenied _) -> failwith "a directory is reported as AccessDenied"
            | _ -> ()
        finally
            Directory.Delete(dir, true)
    }

[<Fact>]
let ``I Exists is true for a directory`` () =
    task {
        let dir = tempDir ()
        try
            let! result = FileSystem.live.Exists dir |> Effect.run ()
            Assert.Equal(Ok true, result)
        finally
            Directory.Delete(dir, true)
    }

[<Fact>]
let ``J testConsole Input filled while the program reads`` () =
    task {
        let t = Console.testConsole ()
        let n = 20000
        let producer = Task.Run(fun () -> for i in 1..n do t.Input.Enqueue(string i))
        let got = Collections.Concurrent.ConcurrentBag<string>()
        // No wall-clock deadline inside the loop: on a busy 2-core machine the consumers could
        // starve the producer. An empty queue yields instead, and the whole test has a generous
        // timeout only to fail instead of hanging.
        let consumers =
            [ for _ in 1..4 ->
                Task.Run(fun () ->
                    task {
                        while got.Count < n do
                            match! t.Console.ReadLine() |> Effect.run () with
                            | Ok(Some l) -> got.Add l
                            | _ -> do! Task.Yield()
                    } :> Task) ]
        do! producer
        do! (Task.WhenAll consumers).WaitAsync(TimeSpan.FromSeconds 60.0)
        Assert.Equal(n, got.Count)
        Assert.Equal(n, Seq.distinct got |> Seq.length)
    }

type OkHandler3() =
    inherit HttpMessageHandler()
    override _.SendAsync(_req, _ct) =
        Task.FromResult(new HttpResponseMessage(HttpStatusCode.OK, Content = new StringContent("ok")))

[<Fact>]
let ``Post leaves the caller's content usable`` () =
    task {
        let client = Http.fromHttpClient (new HttpClient(new OkHandler3()))
        use content = new StringContent("payload")
        let! result = client.Post("http://test/x", content) |> Effect.run ()
        Assert.True(Result.isOk result)
        // The request was disposed, but not the content the caller owns.
        let! text = content.ReadAsStringAsync()
        Assert.Equal("payload", text)
    }

