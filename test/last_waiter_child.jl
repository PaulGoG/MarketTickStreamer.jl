# Run by test/vendor.jl in a process of its own under `--threads=1`: one call
# whose host is silent, beside a task that waits on the first thread when the
# parent tells it to, as the refresh timer of a session's lock does after each
# refresh. The parent then sends the process the interrupt signal, and the call
# is to end with it.
using MarketTickStreamer
const M = MarketTickStreamer
Base.exit_on_sigint(false)
mode, url, dir = ARGS[1], ARGS[2], ARGS[3]
say(text) = (println(text); flush(stdout))
# The stand-in for the timer: it waits for a line on stdin, answers, and waits
# again, which makes it the task that last waited on the first thread.
Threads.@spawn while !eof(stdin)
    readline(stdin)
    say("POKED")
end
# A read timeout that outlasts the test: the parent signals the children one
# after another, and a request that timed out meanwhile would end by itself.
policy = M.RestPolicy(600, 5, 1)
say("READY")
outcome = try
    if mode == "download"
        M._download_resumable(url, joinpath(dir, "file.bin"), policy)
    elseif mode == "request"
        M._request_with_retry("GET", url, policy)
    elseif mode == "backoff"
        M._get_with_retry(url, Pair{String,String}[]; policy)
    else
        error("mode must be download, request or backoff, got $mode")
    end
    "returned"
catch e
    string(nameof(typeof(e)))
end
say("ENDED $outcome")
