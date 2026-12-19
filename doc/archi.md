# Architecture

## Components

```mermaid
classDiagram
namespace proto {
    class MyDirEntry {
        Directory entry metadata and recursive tree node
        --
        string file_name
        uint32 permissions
        uint32 uid
        uint32 gid
        Timestamp mtime
        oneof specific
    }
    class RegularData {
        uint64 size
        bytes hash
    }
    class DirectoryData {
        MyDirEntry[] content
    }
    class MetadataSnap {
        Timestamp ts
        string path
        map~string, Timestamp~ last_syncs
        MyDirEntry root
    }
    class ActionReq {
        oneof req
        --
        EndMarker
        DeleteFile
        DeleteDir
        CreateUpdateMetadata
        CreateUpdateFile
        ReadFile
    }
    class ActionRsp {
        oneof rsp
        --
        EndMarker
        Error
        FileData
    }
    class RemoteReq {
        Config
        ActionReq
        SaveSnap
        Terminate
    }
    class RemoteRsp {
        Version
        WalkOutput
        ActionRsp
        SnapSaved
    }
}

namespace dir_sync {
    class RunContext {
        Owns ConfigRef, timestamp, and list of Tree instances
        --
        spawn_tree()
        get_root_entries()
        get_prev_sync_snaps()
        save_snaps_and_terminate()
    }
    class Tree {
        <<trait>>
        wait_for_tree()
        get_root_entry()
        get_fs_action_requester()
        get_fs_action_responder()
        save_snap()
        terminate()
        take_prev_sync_snap()
    }
    class TreeLocal {
        Local directory via FsTree
        Blocking Rayon walk + parallel Blake3 hashing
        Spawns async ActionCtx for FS actions
    }
    class ActionCtx {
        Executes ActionReq against FsTree
        Updates in-memory MyDirEntry snapshot
        Emits ActionRsp (FileData, Error, EndMarker)
    }
    class TreeRemote {
        Spawns dir-sync --remote over SSH
        stdin_task / stdout_task / stderr_task
        Length-delimited Protobuf via ProstRead / ProstWrite
    }
    class remote_main {
        Remote child process entry point
        Wraps a TreeLocal and relays over stdin / stdout
    }
    class SnapAccess {
        Loads / saves zstd-compressed MetadataSnap
        Hard links per-remote sync snapshots
    }
    class diff_trees {
        Rayon-parallel recursive diff of MyDirEntry trees
        Outputs Vec~DiffEntry~ or early-exits in Status mode
    }
    class sync_plan {
        Rayon-parallel sync resolution
        Standard (common ancestor) or Latest (mtime)
    }
    class sync_exec {
        Pass 1: Delete entries (reverse order)
        Pass 2: Read / forward / update per source with EndMarker
        One handle_incoming_stream_task per tree relays FileData
    }
    class App {
        Ratatui TUI event loop (terminal, task events, process_io)
        Spawns init_task and sync_task
    }
    class DiffContext {
        Holds DiffEntry list, rendering state, DiffEngine
        Queues ReadFile requests and drains act_rsp in process_io()
    }
    class TaskTrackerMain {
        Tracks async and blocking tasks
        Signal handling and coordinated shutdown
    }
    class Output {
        Formats MetadataSnap for dump-metadata-snap
    }
}

MyDirEntry --> RegularData
MyDirEntry --> DirectoryData
DirectoryData --> MyDirEntry
MetadataSnap --> MyDirEntry
RemoteReq --> ActionReq
RemoteRsp --> ActionRsp

RunContext --> Tree
Tree <|.. TreeLocal
Tree <|.. TreeRemote
TreeLocal --> ActionCtx
TreeLocal --> SnapAccess
TreeRemote ..> remote_main : SSH stdin/stdout
remote_main --> TreeLocal
App --> DiffContext
DiffContext --> RunContext
```

## Execution Modes & Pipelines

`src/main.rs` dispatches on `RunMode`:

- **Status** (`-S`, `--status`): `RunContext` (walk local/remote trees) -> `diff_trees` (`DiffMode::Status`, early exit via `TaskTracker::terminate`) -> `save_snaps_and_terminate(false)` -> exit `0` if identical, `1` if differences found.
- **Output** (`-o`, `--output`): `RunContext` -> `diff_trees` (`DiffMode::Output`) -> `save_snaps_and_terminate(false)` -> print `DiffEntry` lines to stdout.
- **SyncBatch** (`-b`, `--sync-batch`, optional `--latest`, `--dry-run`): `RunContext` (loads `prev_sync_snap`) -> `diff_trees` -> `sync_plan` -> (if not dry-run) `sync_exec` -> `save_snaps_and_terminate(!dry_run)`. Exit `2` if unresolved conflicts remain.
- **TerminalUI** (default / `--tui`, read-only with `-r` or when invoked as `dir-diff`): `App::task` spawns `App::init_task` (`RunContext` -> `diff_trees` -> optional `sync_plan`), renders diffs interactively via `DiffContext` (lazy `ReadFile` preview requests), and optionally spawns `App::sync_task` (`sync_exec` -> `save_snaps_and_terminate(true)`).
- **RefreshMetadataSnap** (`-R`, `--refresh-metadata-snap`): walks a single tree and saves its snapshot.
- **ListMetadataSnap** (`-l`, `--list-metadata-snap`): lists stored snapshots and `last_syncs` timestamps.
- **DumpMetadataSnap** (`-P`, `--dump-metadata-snap`): prints a snapshot file via `output::output`.
- **Remote** (`--remote`, internal): launched by `TreeRemote` over SSH (`ssh -e none <host> <exe> --remote`).

## Key Design Notes

- **MetadataSnap (`src/snap.rs`, `src/proto/persist.proto`)**: Stored under `<local_metadata_snap_path>/$USER/<blake3_32(path)>/` as zstd-compressed protobuf (`latest.snap.pb.bin.zst`). On sync, hard links named `<blake3_32(remote_fqn)>.snap.pb.bin.zst` are updated atomically via temp file + rename.
- **Tree walking & hashing (`src/tree_local.rs`, `src/generic/file.rs`)**: `TreeLocal::walk_task` runs on a blocking thread and uses Rayon (`into_par_iter`) to recurse into subdirectories and hash new/modified regular files via `FsTree` (POSIX `*at` syscalls). Existing hashes are reused from the previous snapshot when `mtime` and `size` match. `FsFile::compute_hash` uses `memmap2` + `blake3::Hasher::update_rayon` for files >= 128 KiB and `update_reader` for smaller files.
- **Remote transport (`src/tree_remote.rs`, `src/remote.rs`, `src/generic/prost_stream.rs`)**: Length-delimited Protobuf messages over SSH stdin/stdout. Protocol compatibility is checked via `REMOTE_PROTOCOL_VERSION` (`1`) on startup.
- **Filtering & configuration (`src/config.rs`)**: YAML config with inheritable profiles supporting `ignore_name`, `ignore_path`, and `white_list`. Performance settings `data_buffer_size` (default `64 KiB`) and `fs_queue_size` (default `8`) are sent to remote instances in `remote::Config`.
- **Direct comparison**: Not implemented; all diffs compare `MyDirEntry` trees with Blake3 hashes computed during the walk.
- **Task management (`src/generic/task_tracker.rs`)**: All async and blocking tasks are spawned through `TaskTracker` so errors, signals (`SIGINT`, `SIGTERM`, `SIGPIPE`), or early exits abort remaining tasks cleanly.

## Sequence Diagrams

### Tree Walk, Diff & Sync Planning

```mermaid
sequenceDiagram
    participant Caller as "Caller (diff_main / sync_main / init_task)"
    participant RC as "RunContext"
    participant TL as "TreeLocal"
    participant Walk as "walk_task (blocking + Rayon)"
    participant TR as "TreeRemote"
    participant SSH as "remote_main (SSH child)"
    participant Diff as "diff_trees (Rayon)"
    participant Plan as "sync_plan (Rayon)"

    Caller->>RC: new(task_tracker, arg, sync_mode)
    RC->>TL: spawn(path, ts, sync_fqns)
    TL->>Walk: spawn_blocking(walk_task)
    RC->>TR: spawn(tp, ts, sync_fqns)
    TR->>SSH: spawn ssh --remote
    SSH-->>TR: RemoteRsp::Version
    TR->>SSH: RemoteReq::Config
    SSH->>SSH: TreeLocal::spawn()

    par Local walk
        Walk->>Walk: walk_recursive + reuse/compute Blake3 hashes
        Walk->>TL: sender_snap.send(TreeWalkOutput)
    and Remote walk
        SSH-->>TR: RemoteRsp::WalkOutput
        TR->>TR: stdout_task -> sender_snap.send_async()
    end

    Caller->>TL: wait_for_tree()
    TL->>TL: spawn ActionCtx::task()
    Caller->>TR: wait_for_tree()

    Caller->>Diff: diff_trees(root_entries, DiffSettings)
    Diff-->>Caller: Vec<DiffEntry>
    opt sync mode
        Caller->>Plan: sync_plan(prev_sync_snaps, SyncMode, diffs)
        Plan-->>Caller: updated sync_source_index
    end
```

### Sync Execution

```mermaid
sequenceDiagram
    participant SE as "sync_exec"
    participant IS as "handle_incoming_stream_task (per tree)"
    participant Src as "Source Tree (ActionCtx / TreeRemote)"
    participant Dst as "Dest Tree (ActionCtx / TreeRemote)"

    SE->>SE: prepare() -> act_delete, act_update, file_data_ctx
    SE->>IS: spawn one task per tree (end_marker_notif bounded to N)

    loop Pass 1: reverse act_delete
        SE->>Dst: act_req.send_async(DeleteFile / DeleteDir)
        Dst-->>IS: act_rsp(Error) on failure
    end

    loop Pass 2: for each src_idx in act_update
        loop entries from src_idx
            opt need_data_read
                SE->>Src: act_req.send_async(ReadFile)
            end
            opt metadata_destination_bitmap != 0
                SE->>Dst: act_req.send_async(CreateUpdateMetadata)
            end
        end

        loop FileData segments from src_idx
            Src-->>IS: act_rsp(FileData)
            IS->>Dst: act_req.send_async(CreateUpdateFile)
            Dst-->>IS: act_rsp(Error) on failure
        end

        SE->>Src: act_req.send_async(EndMarker)
        Src-->>IS: act_rsp(EndMarker)
        IS->>SE: end_marker_notif.send_async(src_idx)
    end

    SE->>Src: act_req.send_async(EndMarker)
    SE->>Dst: act_req.send_async(EndMarker)
    Src-->>IS: act_rsp(EndMarker)
    Dst-->>IS: act_rsp(EndMarker)
    IS->>SE: end_marker_notif (until all trees complete)
```

### TUI Lifecycle & On-Demand Content Fetch

```mermaid
sequenceDiagram
    participant Main as "async_main_tui"
    participant App as "App::task (event loop)"
    participant Init as "App::init_task"
    participant DC as "DiffContext"
    participant Tree as "TreeLocal / TreeRemote"
    participant Sync as "App::sync_task"

    Main->>App: spawn App::task
    App->>Init: spawn init_task
    Init->>Tree: RunContext::new + wait_for_tree
    Init->>Init: diff_trees + optional sync_plan
    Init->>App: task_event.send(InitContext)

    App->>DC: DiffContext::new + set_view()
    DC->>DC: queue ReadFile [selected + next prefetch]
    loop tokio::select! while running
        DC->>Tree: process_io() sends queued ReadFile via send_async
        Tree-->>DC: process_io() drains act_rsp(FileData)
        DC-->>App: redraw |= true
        Note over App,DC: Navigation keys call on_selection_update() and queue ReadFile requests
    end

    opt user starts sync (s / S)
        App->>Sync: spawn sync_task(run_ctx, diffs)
        Sync->>Tree: sync_exec() + save_snaps_and_terminate(true)
        Sync->>App: task_event.send(SyncCompleted)
    end

    App->>Main: exit_message.send(msg)
    Main->>Main: wait(), ratatui::restore(), print exit_message
```

## Concurrency & flume Channels

All inter-task and inter-thread channels use `flume`:

```mermaid
flowchart LR
    subgraph TT["TaskTracker (src/generic/task_tracker.rs)"]
        TT_Producers["TaskTracker::spawn / spawn_blocking / terminate"]
        TT_Main["TaskTrackerMain::wait"]
        TT_Producers -->|"task_handles: TaskJoinHandle\n[unbounded]"| TT_Main
        TT_Producers -->|"termination: ExitCode\n[unbounded]"| TT_Main
    end

    subgraph TUI["TUI (src/tui.rs, src/tui/diff_context.rs)"]
        TUI_Main["async_main_tui"]
        TUI_App["App::task"]
        TUI_Init["App::init_task"]
        TUI_Sync["App::sync_task"]
        TUI_App -->|"exit_message: String\n[bounded(1)]"| TUI_Main
        TUI_Init -->|"task_event: AppTaskEvent\n[bounded(1)]"| TUI_App
        TUI_Sync -->|"task_event: AppTaskEvent\n[bounded(1)]"| TUI_App
    end

    subgraph SE["sync_exec (src/sync_exec.rs)"]
        SE_Main["sync_exec"]
        SE_In["handle_incoming_stream_task (1 per tree)"]
        SE_In -->|"end_marker_notif: usize\n[bounded(trees.len())]"| SE_Main
    end

    subgraph TL["TreeLocal (src/tree_local.rs)"]
        TL_Walk["walk_task (blocking)"]
        TL_Wait["wait_for_tree"]
        TL_Act["ActionCtx::task"]
        TL_Walk -->|"snap: TreeWalkOutput\n[bounded(1)]"| TL_Wait
    end

    subgraph TR["TreeRemote (src/tree_remote.rs)"]
        TR_API["TreeRemote methods"]
        TR_In["stdin_task"]
        TR_Out["stdout_task"]
        TR_Wait["wait_for_tree"]
        TR_Out -->|"snap: TreeWalkOutput\n[bounded(1)]"| TR_Wait
        TR_API -->|"request: RemoteRequest\n[bounded(2)]"| TR_In
        TR_Out -->|"response: RemoteEvent\n[bounded(2)]"| TR_API
    end

    subgraph RM["remote_main (src/remote.rs)"]
        RM_Loop["remote_main loop"]
        RM_Out["stdout forwarder task"]
        RM_TL["remote TreeLocal"]
        RM_Loop -->|"event: RemoteEvent\n[bounded(2)]"| RM_Out
        RM_Loop -->|"act_req: Arc<ActionReq>\n[bounded(perf_fs_queue_size)]"| RM_TL
        RM_TL -->|"act_rsp: ActionRsp\n[bounded(perf_fs_queue_size)]"| RM_Out
    end

    SE_Main -->|"act_req: Arc<ActionReq>\n[bounded(perf_fs_queue_size)]"| TL_Act
    SE_In -->|"act_req: Arc<ActionReq>\n[bounded(perf_fs_queue_size)]"| TL_Act
    TUI_App -->|"act_req: Arc<ActionReq> (send_async via process_io)\n[bounded(perf_fs_queue_size)]"| TL_Act
    TL_Act -->|"act_rsp: ActionRsp\n[bounded(perf_fs_queue_size)]"| SE_In
    TL_Act -->|"act_rsp: ActionRsp\n[bounded(perf_fs_queue_size)]"| TUI_App

    SE_Main -->|"act_req: Arc<ActionReq>\n[bounded(perf_fs_queue_size)]"| TR_In
    SE_In -->|"act_req: Arc<ActionReq>\n[bounded(perf_fs_queue_size)]"| TR_In
    TUI_App -->|"act_req: Arc<ActionReq> (send_async via process_io)\n[bounded(perf_fs_queue_size)]"| TR_In
    TR_Out -->|"act_rsp: ActionRsp\n[bounded(1)]"| SE_In
    TR_Out -->|"act_rsp: ActionRsp\n[bounded(1)]"| TUI_App

    TR_In -.->|"SSH stdin (ProstWrite)"| RM_Loop
    RM_Out -.->|"SSH stdout (ProstRead)"| TR_Out
```

### Channel Inventory

| Channel | Location | Payload | Current Bound | Send / Recv Mode |
|---|---|---|---|---|
| `task_handles` | `src/generic/task_tracker.rs:141` | `TaskJoinHandle` | `unbounded` | sync `send` / async `recv_async` |
| `termination` | `src/generic/task_tracker.rs:142` | `ExitCode` | `unbounded` | sync `send` / async `recv_async` |
| `snap` (local) | `src/tree_local.rs:525` | `TreeWalkOutput` | `bounded(1)` | sync `send` (blocking thread) / `recv_async` |
| `act_req` (local) | `src/tree_local.rs:550` | `Arc<ActionReq>` | `bounded(perf_fs_queue_size)` (default `8`) | `send_async` (`sync_exec`, `remote`, TUI `process_io`) / `recv_async` |
| `act_rsp` (local) | `src/tree_local.rs:551` | `ActionRsp` | `bounded(perf_fs_queue_size)` (default `8`) | `send_async` / `recv_async` or stream |
| `snap` (remote) | `src/tree_remote.rs:119` | `TreeWalkOutput` | `bounded(1)` | `send_async` / `recv_async` |
| `act_req` (remote) | `src/tree_remote.rs:121` | `Arc<ActionReq>` | `bounded(perf_fs_queue_size)` (default `8`) | `send_async` (`sync_exec`, TUI `process_io`) / `recv_async` |
| `act_rsp` (remote) | `src/tree_remote.rs:124` | `ActionRsp` | `bounded(1)` | `send_async` / `recv_async`, stream, or drained in `save_snap` |
| `request` (remote) | `src/tree_remote.rs:125` | `RemoteRequest` | `bounded(2)` | sync `send` (`save_snap`), `send_async` (`terminate`) / `recv_async` |
| `response` (remote) | `src/tree_remote.rs:126` | `RemoteEvent` | `bounded(2)` | `send_async` / sync `Selector::wait` (`save_snap`) |
| `event` (remote child) | `src/remote.rs:73` | `RemoteEvent` | `bounded(2)` | sync `send` / `recv_async` |
| `end_marker_notif` | `src/sync_exec.rs:102` | `usize` | `bounded(trees.len())` | `send_async` / `recv_async` |
| `exit_message` | `src/tui.rs:41` | `String` | `bounded(1)` | sync `send` / `try_recv` |
| `task_event` | `src/tui.rs:171` | `AppTaskEvent` | `bounded(1)` | sync `send` / `recv_async` |

## Deadlock Analysis (`debug.txt`)

`debug.txt` captures a deadlock in TUI mode:

- Thread 21 (`tokio-rt-worker`) is parked inside synchronous `flume::Sender<Arc<ActionReq>>::send()`:
  - `App::task` (`src/tui.rs:311`)
  - `App::handle_task_event` (`src/tui.rs:339`) -> `set_view` -> `on_selection_update`
  - `DiffContext::gen_entry_context` (`src/tui/diff_context.rs:662` / `707`)
  - `DiffContext::gen_entry_context_content` (`src/tui/diff_context.rs:799-803`)
  - `flume::Sender<Arc<ActionReq>>::send()` -> `std::thread::park()`
- All other `tokio-rt-worker` threads are idle in `Condvar::wait` (and Thread 33 is in `epoll_wait`); the `rayon` pool (Threads 2-17) and `crossterm` event thread (Thread 18) are parked.

### Deadlock Cycle (Bounded `act_req` + Bounded `act_rsp`)

```mermaid
flowchart TD
    App["App::task (Thread 21)\nSingle tokio::select! loop\nSole consumer of act_rsp"]
    Gen["handle_task_event / handle_terminal_event\n-> on_selection_update()\n-> gen_entry_context_content()"]
    ReqCh["act_req channel (bounded)\nFULL"]
    Consumer["TreeLocal::ActionCtx::task\nOR TreeRemote::stdin_task -> SSH -> remote_main -> remote ActionCtx"]
    RspCh["act_rsp channel (bounded)\nFULL (TreeRemote hardcoded to 1!)"]

    App -->|"calls synchronously\n(not polling select!)"| Gen
    Gen -->|"blocks in sync\nsender_act_req.send()"| ReqCh
    ReqCh -->|"waits for consumer\nto drain act_req"| Consumer
    Consumer -->|"blocks in send_async()\non FileData / Error"| RspCh
    RspCh -->|"waits for App::task to poll\nhandle_received_content()"| App
```

### Implemented Resolution

All data-path channels remain bounded for flow control (`act_req` to `config.perf_fs_queue_size`, local `act_rsp` to `config.perf_fs_queue_size`, remote `act_rsp` to `1` since the remote process wraps a `TreeLocal` buffer), and deadlocks are eliminated by ensuring responses keep draining even when requests block:

1. **TUI (`src/tui.rs`, `src/tui/diff_context.rs`)**: `DiffContext::gen_entry_context_content` pushes `ReadFile` requests onto `pending_requests` instead of calling blocking `send()`. `DiffContext::process_io()` drives `send_async` (cancel-safe: clone front, pop on completion) and `content_receiver.next()` concurrently inside `App::task`'s `tokio::select!`.
2. **`sync_exec` (`src/sync_exec.rs`)**: Spawn one `handle_incoming_stream_task` per tree instead of a single shared `SelectAll` loop, and size `end_marker_notif` to `bounded(self.trees.len())`. Because Pass 2 reads `FileData` from only one active `src_idx` at a time and waits for its `EndMarker`, destination tasks only see `Error`/`EndMarker` and keep draining `act_rsp[dst]` even if the active source task blocks forwarding `FileData` to `act_req[dst]`.
3. **`TreeRemote::save_snap` (`src/tree_remote.rs`)**: Use `flume::Selector` in a loop to discard stale `receiver_act_rsp` messages while waiting for `RemoteEvent::SnapSaved`, preventing `stdout_task` from stalling on a full `act_rsp(1)` channel during TUI exit.
