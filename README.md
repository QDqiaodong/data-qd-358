# Live PCM confidence monitor

A broadcast engineer monitors a stereo program with mono talkback mixed into both channels. Each block carries a speech flag. When it is set, the monitor applies the active background gain before adding talkback and clipping to signed 16-bit PCM. Gain multiplication rounds down before addition. The service binds loopback, permits 16 simultaneous connections and closes idle connections after 3 seconds.

Start `python3 monitor.py profile.json` with `{"revision":1,"background_percent":25}`. The process prints its TCP port. Replace the profile atomically and send `SIGHUP` to refresh. Gain is an integer percentage from 0 to 100. Revisions strictly increase. A failed refresh preserves the active revision. The service captures one revision per PCM block.

All messages use a big-endian 32-bit body length. `S` returns `S` followed by UTF-8 JSON status. `M` sends a one-byte speech flag and 1–256 frames with three little-endian signed 16-bit samples each (left, right, voice). The response starts with `M`, a big-endian 32-bit profile revision, then little-endian stereo frames. An invalid complete request gets a `!` reply. A truncated or oversized frame ends that connection.

Use Python 3.11 on POSIX. The demo and tests launch an actual service and use synthetic PCM from `session.py`. No packages need to be installed.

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

```sh
python3 -B -m unittest -v
python3 -B demo.py
```

The demo keeps the original socket and PID, retains revision 1 after rejecting a bad profile, then changes the first stereo pair from `(2250, 1750)` to `(2500, 1500)` at revision 2.

To inspect profile-file system calls in the existing local trace image, run this from the repository root.

```sh
docker run --pull never --rm --network none --cap-drop ALL --security-opt no-new-privileges \
  -v "$PWD:/project:ro" -w /project --entrypoint strace solo-lite-systems-trace:bookworm-strace-6.1 \
  -f -e trace=openat python3 -B demo.py
```
