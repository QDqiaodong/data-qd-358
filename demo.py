from session import install, monitoring, reload_until

with monitoring() as (proc, profile, client, _):
    before = client.samples(1)
    install(profile, 2, 101)
    rejected = reload_until(proc, client, lambda status: status['reload'].startswith('rejected'))
    assert client.samples(1) == before
    print(f"Invalid profile: {rejected['reload']}; revision={rejected['revision']}")
    install(profile, 2, 50)
    status = reload_until(proc, client, lambda status: status['revision'] == 2)
    after = client.samples(1)
    assert status['pid'] == proc.pid and before[1][0] == (2250, 1750) and after[1][0] == (2500, 1500)
    print(f"PID {status['pid']}, original TCP session: {before[1][0]} -> {after[1][0]}")
