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
    /// Whether a file or a directory exists at path.
    abstract Exists<'R> : path: string -> Effect<'R, FileSystemError, bool>
    /// Deletes a file. Deleting a missing file does nothing; a directory is an IOError.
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
        | :? FileNotFoundException -> Some(FileNotFound path)
        | :? DirectoryNotFoundException -> Some(DirectoryNotFound path)
        | :? UnauthorizedAccessException -> Some(AccessDenied path)
        | :? PathTooLongException -> Some(PathTooLong path)
        | :? IOException as e -> Some(IOError e.Message)
        | _ -> None

    /// Runs an operation, mapping I/O exceptions to typed errors about pathOf (), which is only
    /// worked out when an error occurs, at run time.
    let private ioAbout (pathOf: unit -> string) (run: CancellationToken -> Task<'A>) : Effect<'R, FileSystemError, 'A> =
        Effect(fun _ ct ->
            task {
                try
                    let! result = run ct
                    return Ok result
                with ex when (toError "" ex).IsSome ->
                    return Error (toError (pathOf ()) ex).Value
            })

    let private io (path: string) run = ioAbout (fun () -> path) run

    let private ioSync (path: string) (run: unit -> 'A) : Effect<'R, FileSystemError, 'A> =
        io path (fun _ -> Task.FromResult(run ()))

    let private canRead (path: string) =
        try
            use _ = File.OpenRead(path)
            true
        with _ ->
            false

    /// Whether a file can be created in dir, which moving a file out of it also needs.
    let private canWriteIn (dir: string) =
        try
            let probe = Path.Combine(dir, $".effect-probe-{Guid.NewGuid():N}")
            use _ = new FileStream(probe, FileMode.CreateNew, FileAccess.Write, FileShare.None, 1, FileOptions.DeleteOnClose)
            true
        with _ ->
            false

    /// For Copy and Move, worked out only when an error occurs: the source when it can't be read
    /// (missing, no permission) or, for a move, when its directory can't be written; the
    /// destination otherwise.
    let private blame (isMove: bool) (source: string) (dest: string) () =
        let sourceDir = Path.GetDirectoryName(Path.GetFullPath source)

        if not (canRead source) then source
        elif isMove && not (canWriteIn sourceDir) then source
        else dest

    let private ioTwoPaths isMove (source: string) (dest: string) (run: unit -> unit) : Effect<'R, FileSystemError, unit> =
        ioAbout (blame isMove source dest) (fun _ -> Task.FromResult(run ()))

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
            member _.Exists(path) = ioSync path (fun () -> File.Exists(path) || Directory.Exists(path))

            member _.Delete(path) =
                ioSync path (fun () ->
                    // File.Delete on a directory throws UnauthorizedAccessException, which would
                    // read as AccessDenied.
                    if Directory.Exists(path) then
                        raise (IOException($"'{path}' is a directory, not a file"))

                    // File.Delete ignores a missing file, but throws when its directory is
                    // missing too; either way there is nothing to delete.
                    try
                        File.Delete(path)
                    with :? DirectoryNotFoundException ->
                        ())

            member _.Copy(source, dest) = ioTwoPaths false source dest (fun () -> File.Copy(source, dest, true))
            member _.Move(source, dest) = ioTwoPaths true source dest (fun () -> File.Move(source, dest, true))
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
