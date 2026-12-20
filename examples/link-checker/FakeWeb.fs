/// A simulated web, so the example runs offline and gives the same report every time. Each host
/// behaves in one way a real site can: fast, missing pages, flaky, refusing connections, too slow.
module LinkChecker.FakeWeb

open System
open System.Collections.Concurrent
open System.Net
open System.Net.Http
open System.Threading
open System.Threading.Tasks

type private Handler(seed: int) =
    inherit HttpMessageHandler()

    let random = Random(seed)
    let requests = ConcurrentDictionary<string, int>()

    /// Network latency between 20 and 120 ms, from a seeded generator.
    let latency () =
        lock random (fun () -> random.Next(20, 120))

    let respond (status: HttpStatusCode) =
        new HttpResponseMessage(status, Content = new StringContent(string status))

    override _.SendAsync(request: HttpRequestMessage, ct: CancellationToken) : Task<HttpResponseMessage> =
        task {
            let uri = request.RequestUri
            // How many times this URL was requested, this one included.
            let attempt = requests.AddOrUpdate(uri.AbsoluteUri, 1, fun _ n -> n + 1)
            do! Task.Delay(latency (), ct)

            match uri.Host with
            // Fails twice with 503, then works: a retry fixes it.
            | "flaky.example.com" when attempt <= 2 -> return respond HttpStatusCode.ServiceUnavailable
            // Refuses the first connection, then works.
            | "busy.example.com" when attempt = 1 -> return raise (HttpRequestException "Connection refused (busy.example.com:443)")
            // Never answers in time: every attempt times out.
            | "slow.example.com" ->
                do! Task.Delay(TimeSpan.FromSeconds 5.0, ct)
                return respond HttpStatusCode.OK
            // The host doesn't exist.
            | "down.example.com" -> return raise (HttpRequestException "Name or service not known (down.example.com:443)")
            // Always fails with 500.
            | "broken.example.com" -> return respond HttpStatusCode.InternalServerError
            | _ when uri.AbsolutePath = "/old-page" -> return respond HttpStatusCode.NotFound
            | _ -> return respond HttpStatusCode.OK
        }

/// An HttpClient whose requests go to the simulated web.
let client (seed: int) : HttpClient = new HttpClient(new Handler(seed))
