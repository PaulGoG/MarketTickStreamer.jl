# Unattended capture under systemd

A capture host runs the live session as a systemd user service started by
a timer before the open. The package's own market-hours guards do the rest: the
session waits for the bell, stops at the close, and writes its provenance
whether it ends by the clock, by a signal, or by a crash.

## Configuration

Four keys of `config/config.toml` govern an unattended session:

```toml
[stream]
require_market_open = true   # check the venue clock before connecting
wait_for_open = true         # closed: sleep until the next open, then stream
stop_at_market_close = true  # schedule the stop at the session's close

[limits]
max_session_hours = 8.0      # from the moment streaming starts, not from launch
```

The wait precedes the session deadline: a process launched at 09:00 ET
waits for the 09:30 bell and then has `max_session_hours` to the hard stop,
so eight hours covers a regular session, its delayed-feed tail and a late
close. The wait holds no lock on the data tree, so a backfill may use the
tree meanwhile; one still running at the bell makes the capture refuse to
start. On a holiday the clock reports the next trading day's open and the
process sleeps to it; the timer's next firing finds the unit still active
and does nothing, as intended. Keep `[logging] log_to_file = true`: the
journal holds the console stream and `logs/` the session file, both named by
the session id.

## Units

Two files under `~/.config/systemd/user/`. Paths assume a clone at
`~/MarketTickStreamer` and Julia installed by `juliaup`; adjust both.

`markettickstreamer-capture.service`:

```ini
[Unit]
Description=MarketTickStreamer live capture
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
WorkingDirectory=%h/MarketTickStreamer
ExecStart=%h/.juliaup/bin/julia --threads=auto scripts/stream.jl config/config.toml
# On SIGINT the session flushes the raw files and finalizes its sidecar as
# "interrupted". SIGTERM is not handled this way.
KillSignal=SIGINT
TimeoutStopSec=120
Restart=on-failure
RestartSec=120
Nice=5

[Install]
WantedBy=default.target
```

`markettickstreamer-capture.timer`:

```ini
[Unit]
Description=Start the MarketTickStreamer capture before the open

[Timer]
OnCalendar=Mon..Fri 09:00 America/New_York
AccuracySec=1min
Persistent=false

[Install]
WantedBy=timers.target
```

With `Persistent=false`, a firing missed while the host was down does not
start a capture at an arbitrary later hour; the next weekday's firing does.
`Restart=on-failure` restarts a session that ended in an error (a fatal
protocol error, exhausted reconnections, an unhandled exception, or a session
in which no connection opened and no print arrived), which exits with a
nonzero status, but not one that ended by the clock after it connected, or
by a signal, which exits with status 0.

Keep an interactive thread in `ExecStart`, which `--threads=auto` gives:
Julia then delivers the stop signal to the task running the session, which
drains the channel and closes the part. Under `--threads=1` or
`--threads=N,0` the signal can end the task that writes the prints, with the
batch it holds, or another task of the session instead of the session; under
`--threads=N,0` with N ≥ 2 it can end the Julia process as well, and the
sidecar then stays `running` ([Architecture](architecture.md), section 4).

## Enable

```bash
loginctl enable-linger "$USER"          # user units run without a login session
systemctl --user daemon-reload
systemctl --user enable --now markettickstreamer-capture.timer
systemctl --user list-timers            # next elapse
journalctl --user -u markettickstreamer-capture -f
```

A 24-hour venue needs no timer. Run the service alone with
`Restart=always`, `RestartSec=5` and `max_session_hours = 24.0`: the
deadline ends each day's session, the restart opens the next, and the gap
between them, the seconds the process takes to come up, is recorded in the
sidecars like every session boundary.

## Verifying a host

`systemd-analyze calendar "Mon..Fri 09:00 America/New_York"` prints the
next elapse in the host's zone and in UTC; `systemd-analyze --user verify
~/.config/systemd/user/markettickstreamer-capture.service` checks the
unit. Both units above were verified on systemd 259. The first run after
enabling is worth watching once through an open: the clock query, the wait,
the first prints, and the scheduled stop at the close appear in the journal
in that order.
