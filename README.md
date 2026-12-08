# Live PCM confidence monitor

A broadcast engineer monitors a stereo program with mono talkback mixed into both channels. Each block carries a speech flag. When it is set, the monitor applies the active background gain before adding talkback and clipping to signed 16-bit PCM. Gain multiplication rounds down before addition. The service binds loopback, permits 16 simultaneous connections and closes idle connections after 3 seconds.

Start `python3 monitor.py profile.json` with `{"revision":1,"background_percent":25}`. The process prints its TCP port. Replace the profile atomically and send `SIGHUP` to refresh. Gain is an integer percentage from 0 to 100. Revisions strictly increase. A failed refresh preserves the active revision. The service captures one revision per PCM block.

All messages use a big-endian 32-bit body length. `S` returns `S` followed by UTF-8 JSON status. `M` sends a one-byte speech flag and 1–256 frames with three little-endian signed 16-bit samples each (left, right, voice). The response starts with `M`, a big-endian 32-bit profile revision, then little-endian stereo frames. An invalid complete request gets a `!` reply. A truncated or oversized frame ends that connection.

Use Python 3.11 on POSIX. The demo and tests launch an actual service and use synthetic PCM from `session.py`. No packages need to be installed.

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
