# Run by test/sessions.jl in a process of its own, under a thread layout given on
# the command line: the start-up warning without an interactive thread reads the
# layout of the process it runs in.
using MarketTickStreamer, Dates

config_path, dir, closed_port = ARGS[1], ARGS[2], parse(Int, ARGS[3])
policy = RestPolicy(1, 1, 0)   # no retry: the port is closed, each fetch fails at once
fetches = (
    () -> fetch_itch50(
        "http://127.0.0.1:$closed_port/f/01022020.NASDAQ_ITCH50.gz",
        dir;
        policy,
    ),
    () -> fetch_iex_hist(
        Date(2020, 1, 2),
        dir;
        api_base = "http://127.0.0.1:$closed_port",
        policy,
    ),
)
for fetch in fetches
    try
        fetch()
        println("FETCH returned")
    catch e
        println("FETCH threw ", nameof(typeof(e)))
    end
end
files = run_backfill(load_config(config_path))
println("BACKFILL ", length(files))
bulk_files = run_backfill(load_config(ARGS[4]))
println("BULK ", length(bulk_files))
