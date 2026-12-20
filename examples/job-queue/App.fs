module JobQueue.App

open System
open System.Collections.Concurrent
open System.Threading
open Eff

// A background worker pool:
//   - jobs wait in a bounded Queue (submitters slow down when it's full)
//   - 4 worker fibers run under supervised, so they're cancelled and awaited when the app ends
//   - a Semaphore lets only 2 of them call the rate-limited downstream at once
//   - a Ref keeps live stats, a Deferred per job hands its result back to whoever submitted it
//   - transient errors are retried with backoff, rejections are not
//   - shutdown (the demo ending, or Ctrl+C) interrupts the job in flight, and nothing leaks

let private stopwatch = Diagnostics.Stopwatch.StartNew()

/// Fibers log from several threads at once: build the whole line first, then write it in one go.
let log (msg: string) =
    let line = sprintf "  [%4d ms] %s" stopwatch.ElapsedMilliseconds msg
    lock stopwatch (fun () -> Console.WriteLine line)

type JobError =
    | Transient of jobId: int
    | Rejected of jobId: int * reason: string

let isTransient = function Transient _ -> true | Rejected _ -> false

type Job = { Id: int; DurationMs: int; Result: Deferred<JobError, string> }

type Stats = { Running: int; Done: int; Failed: int; Retries: int }

// ── The downstream service ──────────────────────────────────────

/// How many times each job has been tried, so the fake service can be flaky on purpose.
let private attempts = ConcurrentDictionary<int, int>()

/// A fake service: multiples of 4 fail twice before they work, multiples of 7 are always rejected.
let callService (job: Job) : Effect<unit, JobError, string> =
    effect {
        let attempt = attempts.AddOrUpdate(job.Id, 1, fun _ n -> n + 1)
        do! Effect.sleep job.DurationMs
        if job.Id % 7 = 0 then
            return! Effect.fail (Rejected(job.Id, "invalid payload"))
        elif job.Id % 4 = 0 && attempt <= 2 then
            return! Effect.fail (Transient job.Id)
        else
            return $"job {job.Id} -> {job.Id * job.Id}"
    }

// ── Workers ─────────────────────────────────────────────────────

/// Runs one job against the downstream, retrying transient errors, and hands the outcome to
/// whoever submitted it through the job's Deferred.
let runJob (workerId: int) (downstream: Semaphore) (stats: Ref<Stats>) (job: Job) : Effect<unit, JobError, unit> =
    let bump f = Ref.update f stats
    effect {
        log $"worker {workerId}: job {job.Id} started"
        let! outcome =
            callService job
            |> Semaphore.withPermit downstream            // at most 2 calls at once
            |> Effect.catchAll (fun e -> effect {
                if isTransient e then
                    log $"worker {workerId}: job {job.Id} failed, retrying"
                    do! bump (fun s -> { s with Retries = s.Retries + 1 })
                return! Effect.fail e })
            |> EffectSchedule.retry (
                Schedule.exponentialN (TimeSpan.FromMilliseconds 50.0) 3 |> Schedule.whileInput isTransient)
            |> Effect.either
        match outcome with
        | Ok value ->
            do! bump (fun s -> { s with Done = s.Done + 1 })
            let! _ = Deferred.succeed value job.Result
            ()
        | Error e ->
            do! bump (fun s -> { s with Failed = s.Failed + 1 })
            let! _ = Deferred.fail e job.Result
            ()
    }
    // Counted as running until it ends, however it ends: done, failed or interrupted.
    |> fun run -> effect {
        do! bump (fun s -> { s with Running = s.Running + 1 })
        return!
            run
            |> Effect.ensuring (effect {
                do! bump (fun s -> { s with Running = s.Running - 1 })
                match! Deferred.state job.Result with
                | Pending -> log $"worker {workerId}: job {job.Id} interrupted"
                | Resolved _ -> ()
            })
    }

/// Takes jobs from the queue forever; only its cancellation stops it.
let worker (id: int) (jobs: Queue<Job>) (downstream: Semaphore) (stats: Ref<Stats>) : Effect<unit, JobError, unit> =
    effect {
        try
            while true do
                let! job = Queue.take jobs
                do! runJob id downstream stats job
        finally
            log $"worker {id}: stopped"
    }

// ── Submitting ──────────────────────────────────────────────────

/// Puts a job on the queue (waiting while it's full) and returns its Deferred.
let submit (jobs: Queue<Job>) (id: int) (durationMs: int) : Effect<unit, JobError, Deferred<JobError, string>> =
    effect {
        let! result = Deferred.make ()
        do! Queue.put { Id = id; DurationMs = durationMs; Result = result } jobs
        return result
    }

let demo: Effect<unit, JobError, unit> =
    effect {
        let! jobs = Queue.bounded 4
        let! downstream = Semaphore.make 2
        let! stats = Ref.make { Running = 0; Done = 0; Failed = 0; Retries = 0 }
        let workers = [ for id in 1..4 -> worker id jobs downstream stats ]

        // The workers run in the background for as long as this effect runs; when it ends,
        // supervised interrupts them and waits until every one of them has stopped.
        do! EffectConcurrency.supervised workers (effect {
            // 1. Submit 10 jobs and wait for each of their results.
            let! results = Effect.forEach [ 1..10 ] (fun id -> submit jobs id 80)
            let! outcomes = Effect.forEach results (fun d -> Deferred.await d |> Effect.either)
            for o in outcomes do
                match o with
                | Ok value -> log $"result: {value}"
                | Error (Rejected(id, reason)) -> log $"result: job {id} rejected ({reason})"
                | Error (Transient id) -> log $"result: job {id} gave up after retries"
            let! s = Ref.get stats
            log $"stats: {s.Done} done, {s.Failed} failed, {s.Retries} retries"

            // 2. Submit two slow jobs and shut down while they're running.
            let! slow = Effect.forEach [ 11; 12 ] (fun id -> submit jobs id 5_000)
            do! Effect.sleep 100
            let! s = Ref.get stats
            log $"shutting down with {s.Running} job(s) running"
            let! pending = Effect.forEach slow Deferred.state
            let unfinished = pending |> List.filter (function Pending -> true | Resolved _ -> false) |> List.length
            log $"{unfinished} slow job(s) will never complete: their submitters can see that"
        })

        let! s = Ref.get stats
        log $"all workers stopped; {s.Running} job(s) still running"
    }

/// Runs the demo; Ctrl+C cancels it, which stops the workers the same way.
let runAll () =
    task {
        use cts = new CancellationTokenSource()
        Console.CancelKeyPress.Add(fun e ->
            e.Cancel <- true
            log "Ctrl+C: cancelling"
            cts.Cancel())
        Console.WriteLine "Job queue: 4 workers, 2 downstream calls at a time (Ctrl+C to stop early)"
        try
            let! result = demo |> Effect.runWithCancellation () cts.Token
            printfn "  -> %A" result
        with :? OperationCanceledException ->
            Console.WriteLine "  -> cancelled; every worker stopped before the program ended"
    }
