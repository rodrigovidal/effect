module Eff.Tests.Round6PlatformReviewTests

open System
open System.IO
open System.Reflection
open System.Threading
open System.Threading.Tasks
open Xunit
open Eff
open Eff.Platform

// ── FileSystem.Delete: a missing file ─────────────────────────────────────────────

[<Fact>]
let ``R6 deleting a missing file in a missing directory does nothing`` () =
    task {
        let path = Path.Combine(Path.GetTempPath(), $"effect-missing-{Guid.NewGuid():N}", "file.txt")
        let! r = FileSystem.delete path FileSystem.live |> Effect.run ()
        Assert.Equal("Ok ()", sprintf "%A" r)
    }

// ── Http: TaskCanceledException that is not the client's timeout ──────────────────

open System.Net.Http

type WaitingHandler(entered: TaskCompletionSource) =
    inherit HttpMessageHandler()

    override _.SendAsync(_request, ct) =
        task {
            entered.TrySetResult()
            do! Task.Delay(Threading.Timeout.Infinite, ct)
            return new HttpResponseMessage(Net.HttpStatusCode.OK)
        }

[<Fact>]
let ``R6 control: the client's own timeout is HttpError.Timeout`` () =
    task {
        let entered = TaskCompletionSource()
        use client = new HttpClient(new WaitingHandler(entered), Timeout = TimeSpan.FromMilliseconds 50.0)
        let! r = (Http.fromHttpClient client).Get "http://test.invalid/x" |> Effect.run () |> fun t -> t.WaitAsync(TimeSpan.FromSeconds 10.0)
        match r with
        | Error(Timeout _) -> ()
        | other -> failwithf "expected Timeout, got %A" other
    }

[<Fact>]
let ``R6 CancelPendingRequests is not reported as the client's Timeout`` () =
    task {
        let entered = TaskCompletionSource()
        // Infinite timeout: the client's Timeout can't elapse.
        use client = new HttpClient(new WaitingHandler(entered), Timeout = Threading.Timeout.InfiniteTimeSpan)
        let running = (Http.fromHttpClient client).Get "http://test.invalid/x" |> Effect.run ()
        do! entered.Task.WaitAsync(TimeSpan.FromSeconds 10.0)
        client.CancelPendingRequests()

        let! outcome =
            task {
                try
                    let! r = running.WaitAsync(TimeSpan.FromSeconds 10.0)
                    return Choice1Of2 r
                with ex -> return Choice2Of2 ex
            }

        match outcome with
        | Choice1Of2(Error(Timeout url)) ->
            failwithf "a request cancelled by CancelPendingRequests (infinite Timeout) was reported as Timeout %s" url
        | _ -> ()
    }
