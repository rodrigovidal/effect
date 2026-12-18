namespace Eff.Platform

open System
open System.IO
open System.Threading
open System.Threading.Tasks
open Eff

/// File system operations as effects. Each method works in any environment 'R, so it can be
/// used directly inside an effect { } that has its own environment.
type IFileSystem =
    abstract ReadAllText<'R> : path: string -> Effect<'R, FileSystemError, string>
    abstract ReadAllBytes<'R> : path: string -> Effect<'R, FileSystemError, byte array>
    abstract ReadLines<'R> : path: string -> Effect<'R, FileSystemError, string list>
    abstract WriteAllText<'R> : path: string * content: string -> Effect<'R, FileSystemError, unit>
    abstract WriteAllBytes<'R> : path: string * bytes: byte array -> Effect<'R, FileSystemError, unit>
    abstract AppendText<'R> : path: string * content: string -> Effect<'R, FileSystemError, unit>
    abstract Exists<'R> : path: string -> Effect<'R, FileSystemError, bool>
    abstract Delete<'R> : path: string -> Effect<'R, FileSystemError, unit>
    abstract Copy<'R> : source: string * dest: string -> Effect<'R, FileSystemError, unit>
    abstract Move<'R> : source: string * dest: string -> Effect<'R, FileSystemError, unit>
    abstract CreateDirectory<'R> : path: string -> Effect<'R, FileSystemError, unit>
    abstract ListFiles<'R> : path: string -> Effect<'R, FileSystemError, string list>
    abstract ListDirectories<'R> : path: string -> Effect<'R, FileSystemError, string list>

module FileSystem =

    /// Maps an I/O exception to a typed error carrying path, the path the operation was about.
    /// Other exceptions (invalid arguments, cancellation) propagate.
    let private toError (path: string) (ex: exn) : FileSystemError option =
        match ex with
        | :? FileNotFoundException as e -> Some(FileNotFound(e.FileName |> Option.ofObj |> Option.defaultValue path))
        | :? DirectoryNotFoundException -> Some(DirectoryNotFound path)
        | :? UnauthorizedAccessException -> Some(AccessDenied path)
        | :? PathTooLongException -> Some(PathTooLong path)
        | :? IOException as e -> Some(IOError e.Message)
        | _ -> None

    let private io (path: string) (run: CancellationToken -> Task<'A>) : Effect<'R, FileSystemError, 'A> =
        Effect(fun _ ct ->
            task {
                try
                    let! result = run ct
                    return Ok result
                with ex when (toError path ex).IsSome ->
                    return Error (toError path ex).Value
            })

    let private ioSync (path: string) (run: unit -> 'A) : Effect<'R, FileSystemError, 'A> =
        io path (fun _ -> Task.FromResult(run ()))

    /// For two-path operations: blame the source when it is missing, the destination otherwise.
    let private blame (source: string) (dest: string) =
        if File.Exists source then dest else source

    let live : IFileSystem =
        { new IFileSystem with
            member _.ReadAllText(path) = io path (fun ct -> File.ReadAllTextAsync(path, ct))
            member _.ReadAllBytes(path) = io path (fun ct -> File.ReadAllBytesAsync(path, ct))

            member _.ReadLines(path) =
                io path (fun ct ->
                    task {
                        let! lines = File.ReadAllLinesAsync(path, ct)
                        return List.ofArray lines
                    })

            member _.WriteAllText(path, content) = io path (fun ct -> task { do! File.WriteAllTextAsync(path, content, ct) })
            member _.WriteAllBytes(path, bytes) = io path (fun ct -> task { do! File.WriteAllBytesAsync(path, bytes, ct) })
            member _.AppendText(path, content) = io path (fun ct -> task { do! File.AppendAllTextAsync(path, content, ct) })
            member _.Exists(path) = ioSync path (fun () -> File.Exists(path))
            member _.Delete(path) = ioSync path (fun () -> File.Delete(path))
            member _.Copy(source, dest) = ioSync (blame source dest) (fun () -> File.Copy(source, dest, true))
            member _.Move(source, dest) = ioSync (blame source dest) (fun () -> File.Move(source, dest, true))
            member _.CreateDirectory(path) = ioSync path (fun () -> Directory.CreateDirectory(path) |> ignore)
            member _.ListFiles(path) = ioSync path (fun () -> Directory.GetFiles(path) |> List.ofArray)
            member _.ListDirectories(path) = ioSync path (fun () -> Directory.GetDirectories(path) |> List.ofArray) }

    let readAllText (path: string) (fs: IFileSystem) = fs.ReadAllText path
    let readAllBytes (path: string) (fs: IFileSystem) = fs.ReadAllBytes path
    let readLines (path: string) (fs: IFileSystem) = fs.ReadLines path
    let writeAllText (path: string) (content: string) (fs: IFileSystem) = fs.WriteAllText(path, content)
    let writeAllBytes (path: string) (bytes: byte array) (fs: IFileSystem) = fs.WriteAllBytes(path, bytes)
    let appendText (path: string) (content: string) (fs: IFileSystem) = fs.AppendText(path, content)
    let exists (path: string) (fs: IFileSystem) = fs.Exists path
    let delete (path: string) (fs: IFileSystem) = fs.Delete path
    let copy (source: string) (dest: string) (fs: IFileSystem) = fs.Copy(source, dest)
    let move (source: string) (dest: string) (fs: IFileSystem) = fs.Move(source, dest)
    let createDirectory (path: string) (fs: IFileSystem) = fs.CreateDirectory path
    let listFiles (path: string) (fs: IFileSystem) = fs.ListFiles path
    let listDirectories (path: string) (fs: IFileSystem) = fs.ListDirectories path
