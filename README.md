# Live PCM confidence monitor

A broadcast engineer monitors a stereo program with mono talkback mixed into both channels. Each block carries a speech flag. When it is set, the monitor applies the active background gain before adding talkback and clipping to signed 16-bit PCM. Gain multiplication rounds down before addition. The service binds loopback, permits 16 simultaneous connections and closes idle connections after 3 seconds.

Start `python3 monitor.py profile.json` with `{"revision":1,"background_percent":25}`. The process prints its TCP port. Replace the profile atomically and send `SIGHUP` to refresh. Gain is an integer percentage from 0 to 100. Revisions strictly increase. A failed refresh preserves the active revision. The service captures one revision per PCM block.

All messages use a big-endian 32-bit body length. `S` returns `S` followed by UTF-8 JSON status. `M` sends a one-byte speech flag and 1–256 frames with three little-endian signed 16-bit samples each (left, right, voice). The response starts with `M`, a big-endian 32-bit profile revision, then little-endian stereo frames. An invalid complete request gets a `!` reply. A truncated or oversized frame ends that connection.

Use Python 3.11 on POSIX. The demo and tests launch an actual service and use synthetic PCM from `session.py`. No packages need to be installed.

## Online external processor switching

Start the service with `--processor-dir DIR` to let the operator choose an external mixer. Every ready processor serves a Unix stream socket at `DIR/<name>.sock`; `name` is 1–16 lowercase letters or digits. The directory is a local controlled directory and the processor interface is not exposed to the network. Without the option the original `S`/`M` service is unchanged and every `U<name>` replies `!state`; `S` still includes `"processor": "builtin"`.

The TCP control message is `U<name>` (same length prefix and 2048-byte cap):

- Illegal name (including `U` alone, uppercase, separators or an overlong name) replies `!name`.
- A second selection while one is still probing replies `!busy`; selections are serialized service-wide.
- The candidate must answer the readiness probe `J` with `J` within 500 ms. On connect/probe/reply failure the service replies `!processor` and keeps the current selection.
- Success replies `U<name>` and only blocks accepted afterwards are routed to the new selection. `Ubuiltin` is the reserved way to return to the builtin mixer; the initial selection is `builtin`. Re-selecting the current name succeeds immediately.
- After a successful switch `S`'s JSON has `processor` equal to the name (or `builtin` after a fault downgrade). All other TCP message formats are unchanged.

The processor uses the same framing. The probe is `J` → `J`. A mix request body is `M`, a big-endian u32 configuration generation (the frozen profile revision of the block), one byte of effective gain (the block's frozen background percentage when its speech flag is set, otherwise 100), and the original `M` input PCM (the three little-endian int16 samples per frame, without the flag). The processor replies with the legacy TCP `M` body: `M`, the same u32 generation, then little-endian stereo frames whose count matches the request. The service validates the magic, generation and exact frame count; anything else is a malformed reply.

Each complete `M` fixes its processor selection and `(revision, gain)` at acceptance; `SIGHUP` only affects blocks accepted afterwards, and a block accepted under the old processor stays bound to that processor even after a switch. The service keeps at most two Unix connections to each processor and pipelines requests on them; within one connection requests and replies are matched in submission (FIFO) order. Monitor TCP connections may pipeline `M` too: later blocks are accepted and sent while an earlier block waits, and TCP replies are emitted in submission order, each request exactly once.

A block is answered by the processor only if its complete reply arrives within 500 ms of the service receiving the complete TCP `M`; processor hangup, a framing/protocol error or the deadline makes the service fill that block with the builtin mixer using the block's fixed configuration. When the *current* processor faults this way, subsequent blocks use `builtin` until a later `U` succeeds. Every selection publishes an immutable epoch token captured by each block; a fault or late reply from an older epoch/processor can never downgrade or overwrite a newer successful selection, and late processor answers for an already-filled block are discarded by the FIFO matcher. After a switch or a failure the old processor's idle connections are released within one second; connections still carrying accepted blocks count toward the two-connection cap and drain or fail with their blocks. Processors may reconnect (the service lazily opens new sockets to the same path).

`test_processor.py` drives the real service with an independent scripted Unix processor and raw pipelining TCP clients, including the mandated alpha-in-flight → beta switch → `SIGHUP` between two audio blocks → beta half-response hang → fallback sequence (three exact, ordered, once-only replies on one connection with concurrent `S`/`U`/builtin-`M` latency checks), the old-processor-late-failure case, the two-connection cap, reconnect and the four-connection/eight-block hung-processor load. `processor_demo.py DIR NAME [--mode mix|hold-first|half-first] [--transform offset] [--j-delay-ms N]` is a self-contained reference processor for manual acceptance.

## Revisioned archive import and clipped-frame query

In addition to the live `S`/`M` protocol, the service accepts a compressed, speech-marked program archive on any connection. All new integers are big-endian unsigned 32-bit; the same four-byte length prefix and 2048-byte packet cap apply.

Import is driven by one connection and the whole service allows at most one unfinished import:

- `B<frames>` starts an import. `frames` is 1..3,000,000; the reply is `B`. The revision and background gain effective when `B` is accepted are frozen as the fixed mixing basis for that archive. A second concurrent/unfinished start replies `!busy`; an illegal frame count replies `!archive`.
- `D<non-empty bytes>` appends a compressed chunk and replies `D`. Chunks may split the stream at arbitrary byte boundaries. The concatenation is 1..1024 consecutive gzip members, at most 24 MiB compressed total, with each member at most 80 KiB compressed. Each member decompresses to 256..65536 bytes (the final member may be as short as 1 byte). The decompressed bytes are frames of 7 bytes: one speech marker (`0`/`1`) followed by the three little-endian int16 samples of an `M` frame (left, right, voice); a member may cut through a frame.
- `F` ends the import. Only after gzip headers, CRC/ISIZE integrity, member and total sizes, the declared total frame count and every marker are valid does the candidate become the current archive; the reply is `F` followed by the frozen revision. Any bad stream (including trailing garbage or an incomplete final member) gets `!archive` on `D` or `F` and ends the import. Disconnecting the import connection abandons it. A failed import leaves the previously published archive available, and a later `B` may start again. `D`/`F` on a connection that owns no import reply `!state`.

Any connection may query the current published archive with `Q<start>` (zero-based frame index):

- The service mixes each archive frame with the archive's frozen basis exactly as `M` does (the per-frame marker selects the frozen gain percentage; marker `0` uses 100%). It returns the first frame at or after `start` whose pre-clipping left or right sum is outside int16; a sample exactly at `32767`/`-32768` is not a clip.
- Hit reply body: `Q`, archive revision (`>I`), hit frame (`>I`), monitor segment start (`>I`), then little-endian stereo `<hh>` samples in `M` format. The segment holds the hit plus up to 8 frames before and 8 after, truncated at the program ends (at most 17 frames).
- No hit replies `Q`, revision, `0xffffffff`. `start == total_frames` is allowed and yields no hit; `start > total_frames` replies `!range`; with no published archive `Q` replies `!empty`. A query always observes one complete published archive; an import in progress never replaces it until `F` validates.

The import is streamed into a private spool directory (the 21 MiB maximum PCM and the clip index are never held as one resident buffer), and clip positions are stored as a sorted big-endian u32 index queried with bounded `pread` binary search. A `Q` touches only O(log frames) index bytes plus at most 119 PCM bytes, keeping the added `VmHWM` peak and per-query `/proc/<pid>/io` `rchar` far below the 10 MiB and 512 KiB budgets. `test_archive.py` covers the new protocol with the real service.

## Durable live capture and sealed replay

Start the service with `--replay-dir DIR` to record every captured live block in that directory and allow replay over the same loopback connections. Without the option the original `S`/`M` service is unchanged and `W`/`K`/`H`/`R` reply `!state`. Restarting with the same directory resumes the committed watermark and the acknowledged recordings; replay cursors themselves die with the process and are not persisted. All new integers are big-endian u32 and every block is exactly 256 frames with the same input PCM as `M`.

- `W<block><speech><input PCM>` records one block using the revision and gain that were active when the request was accepted, and replies `W` plus that revision. The initial watermark is 0 and only blocks in `[watermark, watermark+2048)` are writable (the upper end is clipped at 2^32). A retry inside the window with byte-identical input returns the revision of the first accepted write; different input replies `!conflict`; a block outside the window replies `!range`. The reply is only sent after the record has been fsynced.
- `K<watermark>` commits everything below the new watermark and replies `K` plus it. A step may move forward at most 128 blocks; repeating the current watermark also succeeds; moving backwards or beyond the limit replies `!range`. The new header is fsynced before replying. `W` and `K` decisions are serialized by outcome: a late `W` below a committed watermark is rejected, and a sealed block always replays the PCM of the write that won.
- `H<start><count>` (count 1..512) opens the one service-wide replay cursor on the current connection. The start may lie in the last 2048 sealed blocks (`max(0, watermark-2048) .. watermark`) or exactly at the current watermark; the exclusive end must fit in u32. An illegal range replies `!range`, and a legal `H` while another replay is active replies `!busy`. Success is `H` plus the exclusive end.
- `R` reads the next block of that range. An unsealed block replies `!pending` without moving the cursor, even if it already has a recording. A sealed block replies `R`, its block number, the recording revision and one marker byte: `1` with the recorded PCM (256 little-endian `<hh>` frames) when it was captured, or `0`, revision 0 and 256 frames of digital silence when the block was never recorded. At the exclusive end the reply is `!end` and the cursor is released; disconnecting also releases it; without a cursor on this connection the reply is `!state`.

Acknowledged `W`/`K` state must survive a kill of the service process. A write interrupted before its reply is either wholly present or wholly absent after restart, and a recorded block never replays a half block or a revision other than the one it was accepted with. The capture directory holds one fixed 4317184-byte ring file (`capture.dat`) of 4096 block slots, each slot carrying the stored block number and a CRC; a slot is only reused by the block 4096 later, well outside the 2048-block replay retention window, and stale slots read as missing rather than as another block's audio. An active replay pins the sealed blocks of its range in memory as sealing advances, so the range stays readable after it leaves the retention window. With replay enabled, a single `W` or `K` adds at most a few hundred bytes to `/proc/<pid>/io` `wchar`, and no temporary or unlinked files are used. `test_replay.py` drives independent capture, sealing and replay connections against the real service, including kill/restart and all-or-nothing checks.

## Handover aircheck publishing (`monitor.publish_aircheck`)

At program handover the main and backup recorders each deliver a monitoring PCM capture of the same program. `publish_aircheck(main, backup, destination, scratch, first, count, alignment)` reconciles the two forward-only binary streams (read exactly once, no seek, short reads allowed) into one directly broadcastable WAVE, or reports the earliest block that must be re-acquired while leaving any previously published WAVE untouched.

Each recorder stream is `AC01`, followed by zero or more records and then `E` plus EOF. A record is `P`, a big-endian u16 payload length (must be 1028), a big-endian u32 local block number, 1024 bytes of PCM and a big-endian u32 CRC32 covering the block number followed by the PCM. The main recorder's local numbers are strictly increasing and are already program block numbers; the backup recorder runs strictly decreasing. Either side may hold at most 8192 records and may skip numbers. A complete record whose CRC alone is wrong yields no evidence but does not invalidate the stream (later records still testify). A bad magic, tag or payload length, an ordering violation, truncation, more than 8192 records or any byte after `E` invalidates that whole stream; the result is `('stream', 'main')` / `('stream', 'backup')`, with the main stream reported first when both fail and ahead of any re-acquisition finding.

`alignment` is a list of at most 64 mixer-approved `(backup_first, backup_last, program_first)` segments ordered by backup local block number; both endpoints are inclusive, the two mappings are non-overlapping and order-preserving on both sides, and all numbers are u32. Inside a segment the first backup block maps to `program_first` and blocks stay in lock step; legal backup records outside the segments cannot testify. Bad parameters raise `ValueError`.

For every required program block: a block with evidence on only one side uses that side; identical PCM on two valid sides is a jointly verified block; differing PCM is `conflict` and no evidence on either side is `missing`. Two adjacent program blocks that are each single-source from different recorders lack a jointly verifiable join, so the later block is `splice` (a jointly verified block between the two single-source regions breaks the chain). When several problems exist the result is the `(reason, block)` of the earliest program block. On any failure `destination` is byte-for-byte unchanged (and stays absent if it never existed); staging files are removed. On success the destination is atomically replaced by a complete WAVE (256 frames per block, 48 kHz, stereo, signed 16-bit little-endian) and the result is `('ok', backup_only_block_count)`.

The evidence is spooled into a single WAVE-sized staging file preallocated with `ftruncate` in the destination directory, never into the destination itself, so the program never resides in resident memory: a full 8192-block handover adds under 0.1 MiB of traced Python heap (budget 3 MiB) and at most the ~8 MiB staging file of scratch (budget 11 MiB), all cleaned up afterwards. `test_aircheck.py` covers complete delivery and every rejection path with synthetic captures delivered through a non-seekable short-reading wrapper, including the decreasing backup order, a main-side bad CRC followed by valid records, alignment-scoped backup fill-ins, splice rejection with every block still holding PCM, early conflict vs. later missing vs. truncated backup end marker, old-WAVE preservation, and a full-length ordering/resource/heap check alongside the original TCP `Q` query.

```sh
python3 -B -m unittest -v
python3 -B demo.py
```

The demo keeps the original socket and PID, retains revision 1 after rejecting a bad profile, then changes the first stereo pair from `(2250, 1750)` to `(2500, 1500)` at revision 2.

The replay tests launch the service with `--replay-dir` and kill/restart it against the same directory; run them with `python3 -B -m unittest -v` alongside the original live and archive tests.

To inspect profile-file system calls in the existing local trace image, run this from the repository root.

```sh
docker run --pull never --rm --network none --cap-drop ALL --security-opt no-new-privileges \
  -v "$PWD:/project:ro" -w /project --entrypoint strace solo-lite-systems-trace:bookworm-strace-6.1 \
  -f -e trace=openat python3 -B demo.py
```
