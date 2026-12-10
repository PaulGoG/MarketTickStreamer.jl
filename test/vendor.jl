@testset "itch50: executions priced off the book, crosses, odd lots, breaks" begin
    (; be, alpha, msg, R, A, F, E, C, X, D, U, P, Q, B, S, H) = ITCHBytes
    @test length(R(1, "AAPL", 'Q', 100)) == 41 && length(A(1, 0, 1, 'B', 1, "A", 1)) == 38
    @test length(E(1, 0, 1, 1, 1)) == 33 && length(Q(1, 0, 1, "A", 1, 1, 'O')) == 42
    # Market Category → tape: Nasdaq C, NYSE A, NYSE American and the other
    # exchanges B (as the SIP itself stamps them), unknown categories "".
    @test [MarketTickStreamer._itch50_tape(UInt8(c)) for c in "QGSNAPZVMX "] == ["C", "C", "C", "A", "B", "B", "B", "B", "B", "", ""]
    T0 = 34_200_000_000_000                                        # 09:30 ET in ns
    # The day starts at New York midnight: UTC-5 in winter, UTC-4 in summer.
    utc(dt) = Dates.value(dt - DateTime(1970)) * 1_000_000
    @test MarketTickStreamer._itch50_day_start_ns(Date(2025, 12, 9)) ==
          utc(DateTime(2025, 12, 9, 5))
    @test MarketTickStreamer._itch50_day_start_ns(Date(2025, 7, 1)) ==
          utc(DateTime(2025, 7, 1, 4))
    day0 = 1_577_682_000_000_000_000                               # 2019-12-30 05:00 UTC
    stream = vcat(
        S('O'),
        R(1, "AAPL", 'Q', 100),
        R(2, "IBM", 'N', 100),
        R(3, "SPY", 'P', 100),
        R(4, "ZZZ", 'Q', 0),
        H(1),
        A(1, T0, 10, 'B', 500, "AAPL", 2_900_000),
        F(1, T0, 11, 'S', 100, "AAPL", 2_901_000),
        E(1, T0 + 1, 10, 100, 1001),
        E(1, T0 + 2, 10, 50, 1002),
        X(1, T0 + 3, 10, 350),
        E(1, T0 + 4, 10, 10, 1003),                                # dead order: unresolved
        U(1, T0 + 5, 11, 12, 200, 2_899_500),
        C(1, T0 + 6, 12, 200, 1004, 'Y', 2_899_000),
        A(2, T0 + 7, 13, 'B', 300, "IBM", 1_300_000),
        C(2, T0 + 8, 13, 100, 1005, 'N', 1_300_500),               # non-printable
        P(2, T0 + 9, 75, "IBM", 1_300_250, 1006),
        Q(3, T0 + 10, 0, "SPY", 3_200_000, 1007, 'O'),             # zero shares
        Q(3, T0 + 11, 1_000_000, "SPY", 3_200_000, 1008, 'C'),
        B(1, T0 + 12, 1004),
        A(4, T0 + 13, 20, 'B', 50, "ZZZ", 100_000),
        E(4, T0 + 14, 20, 50, 1009),
        Q(1, T0 + 15, 10, "AAPL", 2_900_000, 1010, 'H'),
        D(1, T0 + 16, 12),
        S('C'),
    )
    mktempdir() do dir
        raw = joinpath(dir, "day.bin")
        write(raw, stream)
        gz = joinpath(dir, "day.gz")
        open(GzipCompressorStream, gz, "w") do io
            write(io, stream)
        end
        date = Date(2019, 12, 30)
        r = itch50_trades(raw, date; symbols = ["AAPL", "IBM", "SPY"])
        @test (r.messages, r.prints, r.broken, r.unresolved, r.symbols, r.truncated) ==
              (25, 5, 1, 1, 3, false)
        got = r.trades
        @test [t.id for t in got] == [1001, 1002, 1006, 1008, 1010]
        @test got[1] == Trade(
            "AAPL",
            day0 + T0 + 1,
            0,
            290.0,
            100.0,
            "Q",
            ["displayed", "sell"],
            "C",
            1001,
        )
        @test got[2].conditions == ["displayed", "sell", "I"] && got[2].size == 50.0
        @test got[3] ==
              Trade("IBM", day0 + T0 + 9, 0, 130.025, 75.0, "Q", ["hidden", "I"], "A", 1006)
        @test got[4] ==
              Trade("SPY", day0 + T0 + 11, 0, 320.0, 1.0e6, "Q", ["cross_close"], "B", 1008)
        @test got[5].conditions == ["cross_halt", "I"] && got[5].symbol == "AAPL"
        # gzip input decodes identically
        @test itch50_trades(gz, date; symbols = ["AAPL", "IBM", "SPY"]).trades == got
        # every symbol, and an unknown round lot never marks an odd lot
        all_r = itch50_trades(raw, date)
        @test [t.id for t in all_r.trades] == [1001, 1002, 1006, 1008, 1009, 1010]
        @test all_r.trades[5] == Trade(
            "ZZZ",
            day0 + T0 + 14,
            0,
            10.0,
            50.0,
            "Q",
            ["displayed", "sell"],
            "C",
            1009,
        )
        @test all_r.symbols == 4
        # broken prints: marked, or kept untouched in one pass
        m = itch50_trades(raw, date; symbols = ["AAPL"], broken = :mark)
        @test [t.id for t in m.trades] == [1001, 1002, 1004, 1010]
        @test m.trades[3].conditions == ["improved", "buy", "broken"] && m.broken == 1
        @test m.trades[3].price == 289.9 && m.trades[3].size == 200.0
        k = itch50_trades(raw, date; symbols = ["AAPL"], broken = :keep)
        @test k.trades[3].conditions == ["improved", "buy"] && k.broken == 1
        # pages stream through each_page; the returned trades are then empty
        pages = Vector{Trade}[]
        s = itch50_trades(
            raw,
            date;
            symbols = ["AAPL", "IBM", "SPY"],
            page_rows = 2,
            each_page = p -> push!(pages, copy(p)),
        )
        @test length.(pages) == [2, 2, 1] && isempty(s.trades) && s.prints == 5
        @test reduce(vcat, pages) == got
        # a file cut inside a message: what precedes it is read, and the cut is reported
        cut = joinpath(dir, "cut.bin")
        write(cut, stream[1:(end-30)])
        c = itch50_trades(cut, date; broken = :keep)
        @test c.truncated && c.prints == 7 && c.messages == 23
        # a file cut between two messages, before the End of Messages event
        # (the last 14 bytes): every print is there, and the file is incomplete
        full = itch50_trades(raw, date; broken = :keep)
        cut2 = joinpath(dir, "cut2.bin")
        write(cut2, stream[1:(end-14)])
        c2 = itch50_trades(cut2, date; broken = :keep)
        @test !full.truncated && c2.truncated
        @test c2.prints == full.prints && c2.messages == full.messages - 1
        # a gzip member cut short, as a partial download is: read to the cut, reported
        gzcut = joinpath(dir, "cut.gz")
        write(gzcut, read(gz)[1:(end-12)])
        gc = itch50_trades(gzcut, date; broken = :keep)
        @test gc.truncated && gc.messages <= 25
        # a cut inside the gzip trailer: every message is there, End of Messages
        # included, and the cut alone makes the file incomplete
        gztrailer = joinpath(dir, "cut-trailer.gz")
        write(gztrailer, read(gz)[1:(end-4)])
        gt = itch50_trades(gztrailer, date; broken = :keep)
        @test gt.messages == full.messages && gt.truncated
        # damaged gzip data is not a cut: a flipped byte fails the reader
        gzbad = joinpath(dir, "bad.gz")
        bad = read(gz)
        bad[length(bad)÷2] ⊻= 0xff
        write(gzbad, bad)
        err = try
            itch50_trades(gzbad, date; broken = :keep)
            nothing
        catch e
            e
        end
        @test err isa IntegrityError && occursin("corrupt gzip data", err.msg)
        @test_throws ArgumentError itch50_trades(raw, date; broken = :void)
        @test_throws ArgumentError itch50_trades(raw, date; page_rows = 0)
        # Breaks of two symbols, one selected: the count follows the
        # selection in every mode (one AAPL break, the IBM one excluded).
        two = joinpath(dir, "two.bin")
        write(
            two,
            vcat(
                R(1, "AAPL", 'Q', 100),
                R(2, "IBM", 'N', 100),
                A(1, T0, 10, 'B', 500, "AAPL", 2_900_000),
                E(1, T0 + 1, 10, 100, 2001),
                A(2, T0 + 2, 13, 'B', 300, "IBM", 1_300_000),
                E(2, T0 + 3, 13, 100, 2002),
                B(1, T0 + 4, 2001),
                B(2, T0 + 5, 2002),
            ),
        )
        @test itch50_trades(two, date; symbols = ["AAPL"], broken = :keep).broken == 1
        @test itch50_trades(two, date; symbols = ["AAPL"], broken = :mark).broken == 1
        # A Stock Directory message repeated for one locate counts the symbol once.
        rep = joinpath(dir, "rep.bin")
        write(rep, vcat(R(1, "AAPL", 'Q', 100), R(1, "AAPL", 'Q', 100), S('C')))
        @test itch50_trades(rep, date; symbols = ["AAPL"]).symbols == 1
        @test itch50_trades(rep, date).symbols == 1
        # A Broken Trade cut to type, locate and tracking (5 bytes) is
        # malformed, not a truncation: the length prefix frames it whole.
        short = joinpath(dir, "short.bin")
        write(short, vcat(stream, be(5, 2), UInt8('B'), be(1, 2), be(0, 2)))
        @test_throws IntegrityError itch50_trades(short, date)
        # Buffer boundaries: 33 messages of eight types, the longest the
        # 46-byte P (prefix included), so a 48-byte chunk holds every one.
        msgs = [
            S('O'),
            R(1, "AAPL", 'Q', 100),
            R(2, "IBM", 'N', 100),
            H(1),
            [A(1, T0 + i, 100 + i, 'B', 100, "AAPL", 2_900_000) for i in 1:6]...,
            [E(1, T0 + 10 + i, 100 + i, 50, 3000 + i) for i in 1:6]...,
            [P(2, T0 + 20 + i, 10, "IBM", 1_300_000, 4000 + i) for i in 1:6]...,
            [Q(1, T0 + 30 + i, 100, "AAPL", 2_900_000, 5000 + i, 'I') for i in 1:4]...,
            [D(1, T0 + 40 + i, 100 + i) for i in 1:6]...,
            S('C'),
        ]
        @test length(msgs) == 33 && maximum(length, msgs) == 46
        long = joinpath(dir, "long.bin")
        write(long, reduce(vcat, msgs))
        # (type byte, length) of every message handed over, and the count.
        collect_scan(chunk) = open(long) do io
            seen = Tuple{UInt8,Int}[]
            scan = MarketTickStreamer._itch50_scan(io; chunk) do buf, i, len
                push!(seen, (buf[i], len))
            end
            (seen, scan.messages)
        end
        ref_scan = collect_scan(8 << 20)
        @test ref_scan[2] == 33
        @test ref_scan[1] == [(x[3], length(x) - 2) for x in msgs]
        for c in (48, 50, 64, 67, 129)
            @test collect_scan(c) == ref_scan
        end
        @test_throws IntegrityError collect_scan(16)           # a message exceeds it
    end
    @test itch50_date("12302019.NASDAQ_ITCH50.gz") == Date(2019, 12, 30)
    @test itch50_date("/x/S112825-v50.txt.gz") == Date(2025, 11, 28)
    @test_throws ArgumentError itch50_date("itch50_05_15.gz")
end

@testset "iex hist: pcap and pcapng framing, IEX-TP sessions, trade reports and breaks" begin
    (;
        le,
        be,
        sym,
        S,
        Qm,
        T,
        B,
        segment,
        frame,
        pad4,
        shb,
        idb,
        epb,
        pcap_header,
        pcap_record,
    ) = IEXBytes
    t0 = 1_577_975_400_000_000_000                         # 2020-01-02 14:30 UTC
    seg_hb = segment(0x8003, 0, 1, []; send = -1)          # pre-session heartbeat
    seg1 = segment(0x8003, 7, 1, [S('O', t0), Qm("AAPL", t0 + 1)])
    seg2 = segment(
        0x8003,
        7,
        3,
        [
            T("AAPL", 0x00, t0 + 2, 100, 1_500_000, 1),
            T("AAPL", 0x20, t0 + 3, 7, 1_500_100, 2),
            T("MSFT", 0xc0, t0 + 4, 200, 3_000_000, 3),
        ],
    )
    seg3 = segment(
        0x8003,
        7,
        6,
        [B("AAPL", t0 + 5, 2), T("SPY", 0x08, t0 + 6, 1000, 4_000_000, 4)],
    )
    # gap: 8 expected
    seg4 = segment(0x8003, 7, 10, [T("AAPL", 0x10, t0 + 7, 50, 1_500_200, 5)])
    ng = vcat(
        shb(),
        idb(),
        epb(frame(seg_hb)),
        epb(frame(seg1)),
        epb(frame(seg2)),
        epb(frame(seg3)),
        epb(frame(seg3)),                                   # seg3 twice: a duplicate
        epb(frame(seg4)),
    )
    mktempdir() do dir
        f = joinpath(dir, "day.pcapng")
        write(f, ng)
        r = iex_hist_trades(f; symbols = ["AAPL", "SPY"])
        @test r.feed == "TOPS1.6"
        # The capture lacks the End of Messages event: it is reported incomplete.
        @test (
            r.packets,
            r.segments,
            r.messages,
            r.prints,
            r.broken,
            r.gaps,
            r.duplicates,
            r.truncated,
        ) == (6, 4, 8, 3, 1, 1, 1, true)
        @test r.trades == [
            Trade("AAPL", t0 + 2, 0, 150.0, 100.0, "V", String[], "", 1),
            Trade("SPY", t0 + 6, 0, 400.0, 1000.0, "V", ["X"], "", 4),
            Trade("AAPL", t0 + 7, 0, 150.02, 50.0, "V", ["8"], "", 5),
        ]
        # With the End of Messages event that closes every session, it is complete.
        seg_end = segment(0x8003, 7, 11, [S('C', t0 + 9)])
        fc = joinpath(dir, "complete.pcapng")
        write(fc, vcat(ng, epb(frame(seg_end))))
        rc = iex_hist_trades(fc; symbols = ["AAPL", "SPY"])
        @test !rc.truncated && rc.trades == r.trades
        @test (rc.packets, rc.segments, rc.messages) ==
              (r.packets + 1, r.segments + 1, r.messages + 1)
        # Another System Event at the end does not stand in for it.
        seg_e = segment(0x8003, 7, 11, [S('E', t0 + 9)])
        fe = joinpath(dir, "no_end.pcapng")
        write(fe, vcat(ng, epb(frame(seg_e))))
        @test iex_hist_trades(fe).truncated
        # Every session must end with it: a second session without the event
        # leaves the capture incomplete, with it the capture is whole.
        seg_s8 = segment(0x8003, 8, 1, [T("AAPL", 0x00, t0 + 10, 100, 1_500_000, 6)])
        seg_s8_end = segment(0x8003, 8, 2, [S('C', t0 + 11)])
        f8 = joinpath(dir, "two_sessions.pcapng")
        write(f8, vcat(ng, epb(frame(seg_end)), epb(frame(seg_s8))))
        @test iex_hist_trades(f8).truncated
        f8c = joinpath(dir, "two_sessions_complete.pcapng")
        write(
            f8c,
            vcat(ng, epb(frame(seg_end)), epb(frame(seg_s8)), epb(frame(seg_s8_end))),
        )
        @test !iex_hist_trades(f8c).truncated
        # DEEP 1.0 (protocol 0x8004) closes its sessions the same way
        seg_d = segment(0x8004, 9, 1, [T("AAPL", 0x00, t0 + 12, 100, 1_500_000, 7)])
        seg_d_end = segment(0x8004, 9, 2, [S('C', t0 + 13)])
        fd = joinpath(dir, "deep.pcapng")
        write(fd, vcat(shb(), idb(), epb(frame(seg_d))))
        rd = iex_hist_trades(fd)
        @test rd.feed == "DEEP1.0" && rd.truncated && rd.prints == 1
        write(fd, vcat(shb(), idb(), epb(frame(seg_d)), epb(frame(seg_d_end))))
        @test !iex_hist_trades(fd).truncated
        # a System Event shorter than its 10 bytes is malformed, not an end,
        # whatever its event code and down to the type byte alone; the error
        # names the file and both lengths
        fs = joinpath(dir, "short_event.pcapng")
        for short in (
            UInt8['S', 'C'],
            UInt8['S'],
            UInt8['S', 'O'],
            vcat(UInt8['S', 'C'], zeros(UInt8, 7)),
        )
            write(fs, vcat(ng, epb(frame(segment(0x8003, 7, 11, [short])))))
            err = try
                iex_hist_trades(fs)
                nothing
            catch e
                e
            end
            @test err isa IntegrityError &&
                  occursin("short_event.pcapng", err.msg) &&
                  occursin("of $(length(short)) bytes, expected at least 10", err.msg)
        end
        all_r = iex_hist_trades(f; tape = Dict("MSFT" => "C"))
        @test [t.id for t in all_r.trades] == [1, 3, 4, 5]
        @test all_r.trades[2] ==
              Trade("MSFT", t0 + 4, 0, 300.0, 200.0, "V", ["F", "T"], "C", 3)
        m = iex_hist_trades(f; symbols = ["AAPL"], broken = :mark, tape = "C")
        @test [t.id for t in m.trades] == [1, 2, 5] && m.trades[2].conditions == ["I", "broken"]
        @test all(t.tape == "C" for t in m.trades)
        k = iex_hist_trades(f; symbols = ["AAPL"], broken = :keep)
        @test [t.id for t in k.trades] == [1, 2, 5] &&
              k.trades[2].conditions == ["I"] &&
              k.broken == 1
        # A Trade Break for MSFT as well: with AAPL selected, :keep still
        # counts the one AAPL break only.
        seg5 = segment(0x8003, 7, 11, [B("MSFT", t0 + 8, 3)])
        f2 = joinpath(dir, "two_breaks.pcapng")
        write(f2, vcat(ng, epb(frame(seg5))))
        @test iex_hist_trades(f2; symbols = ["AAPL"], broken = :keep).broken == 1
        # A protocol the reader does not know (DEEP+ is 0x8005) is skipped and
        # reported, not read as an empty capture without a word.
        f3 = joinpath(dir, "unknown.pcapng")
        write(
            f3,
            vcat(
                shb(),
                idb(),
                epb(frame(segment(0x8005, 7, 1, [T("AAPL", 0, t0, 100, 1_000_000, 1)]))),
            ),
        )
        got3 = @test_logs (:warn, r"another protocol") iex_hist_trades(f3)
        @test got3.prints == 0 && got3.feed == ""
        @test !got3.truncated
        # A segment whose payload ends before its message count: the missing
        # message is counted as a gap, though the sequence numbers agree.
        short = segment(0x8003, 7, 1, [T("AAPL", 0, t0, 100, 1_000_000, 1)])
        short[15:16] .= le(2, 2)                     # claims two messages
        # the next segment follows the claimed count: no second gap
        after = segment(0x8003, 7, 3, [T("AAPL", 0, t0 + 1, 100, 1_000_000, 2)])
        f4 = joinpath(dir, "short.pcapng")
        write(f4, vcat(shb(), idb(), epb(frame(short)), epb(frame(after))))
        got4 = iex_hist_trades(f4)
        @test got4.prints == 2 && got4.messages == 2 && got4.gaps == 1
        # Buffer boundaries: the frames handed over do not depend on the
        # chunk, down to the largest block of the capture (header included).
        frames = [frame(s) for s in (seg_hb, seg1, seg2, seg3, seg3, seg4)]
        blocks = vcat([shb(), idb()], epb.(frames))
        @test reduce(vcat, blocks) == ng
        largest = maximum(length, blocks)
        packet_scan(chunk) = open(f) do io
            lens = Int[]
            scan = MarketTickStreamer._iex_packets(io; chunk) do buf, i, n
                push!(lens, n)
            end
            (lens, scan.packets)
        end
        @test packet_scan(8 << 20) == (length.(frames), 6)
        for c in (largest, largest + 5, 2 * largest - 1)
            @test packet_scan(c) == (length.(frames), 6)
        end
        # gzip, as published
        gz = joinpath(dir, "day.pcap.gz")
        open(GzipCompressorStream, gz, "w") do io
            write(io, ng)
        end
        @test iex_hist_trades(gz; symbols = ["AAPL", "SPY"]).trades == r.trades
        # The same capture with its End of Messages, compressed whole: complete.
        # A member cut inside its trailer keeps every message and reads as a cut.
        gzc = joinpath(dir, "complete.pcap.gz")
        open(GzipCompressorStream, gzc, "w") do io
            write(io, vcat(ng, epb(frame(seg_end))))
        end
        @test !iex_hist_trades(gzc).truncated
        gzcut = joinpath(dir, "cut.pcap.gz")
        write(gzcut, read(gzc)[1:(end-4)])
        gcut = iex_hist_trades(gzcut)
        @test gcut.messages == rc.messages && gcut.truncated
        # damaged gzip data is not a cut: a flipped byte fails the reader
        gzdamaged = joinpath(dir, "bad.pcap.gz")
        damaged = read(gz)
        damaged[length(damaged)÷2] ⊻= 0xff
        write(gzdamaged, damaged)
        err = try
            iex_hist_trades(gzdamaged)
            nothing
        catch e
            e
        end
        @test err isa IntegrityError && occursin("corrupt gzip data", err.msg)
        # bytes after the end of the gzip data, which gzip ignores with a
        # warning, are refused as well
        gztail = joinpath(dir, "tail.pcap.gz")
        write(gztail, vcat(read(gz), zeros(UInt8, 4)))
        err = try
            iex_hist_trades(gztail)
            nothing
        catch e
            e
        end
        @test err isa IntegrityError && occursin("corrupt gzip data", err.msg)
        # After a complete capture, one stray byte or the start of another zlib
        # header reads as a cut, which alone makes it incomplete; two zero bytes
        # are refused.
        for (tail, cut) in (([0x00], true), ([0x78, 0x9c], true), ([0x00, 0x00], false))
            write(gztail, vcat(read(gzc), tail))
            got = try
                iex_hist_trades(gztail)
            catch e
                e
            end
            if cut
                @test got isa NamedTuple && got.truncated && got.messages == rc.messages
            else
                @test got isa IntegrityError && occursin("corrupt gzip data", got.msg)
            end
        end
        # pages
        pages = Vector{Trade}[]
        s = iex_hist_trades(f; page_rows = 3, each_page = p -> push!(pages, copy(p)))
        @test length.(pages) == [3, 1] && isempty(s.trades) && s.prints == 4
        # a capture cut inside a packet block
        cut = joinpath(dir, "cut.pcapng")
        write(cut, ng[1:(end-40)])
        c = iex_hist_trades(cut; broken = :keep)
        @test c.truncated && c.prints == 4 && c.packets == 5
        # classic pcap, 802.1Q-tagged frames, TOPS 1.5 with its reserved bytes
        seg15 = segment(
            0x8002,
            9,
            1,
            [T("ZIEXT", 0x00, t0, 100, 990_500, 429_974; reserved = 4)],
        )
        classic = vcat(
            pcap_header(),
            pcap_record(frame(seg15; vlan = true)),
            pcap_record(frame(seg_hb)),
        )
        p = joinpath(dir, "day.pcap")
        write(p, classic)
        c15 = iex_hist_trades(p)
        @test c15.feed == "TOPS1.5" && c15.packets == 2 && c15.segments == 1
        @test !c15.truncated                # TOPS 1.5 has no End of Messages to wait for
        @test c15.trades ==
              [Trade("ZIEXT", t0, 0, 99.05, 100.0, "V", String[], "", 429_974)]
        # the TOPS specification's own Trade Report example, byte for byte
        golden = UInt8[
            0x54,
            0x00,
            0xc3,
            0xdf,
            0xf7,
            0x05,
            0xa2,
            0x86,
            0x6d,
            0x14,
            0x5a,
            0x49,
            0x45,
            0x58,
            0x54,
            0x20,
            0x20,
            0x20,
            0x64,
            0x00,
            0x00,
            0x00,
            0x24,
            0x1d,
            0x0f,
            0x00,
            0x00,
            0x00,
            0x00,
            0x00,
            0x96,
            0x8f,
            0x06,
            0x00,
            0x00,
            0x00,
            0x00,
            0x00,
        ]
        g = joinpath(dir, "golden.pcapng")
        write(g, vcat(shb(), idb(), epb(frame(segment(0x8003, 1, 1, [golden])))))
        gt = only(iex_hist_trades(g).trades)
        @test gt.symbol == "ZIEXT" && gt.time_ns == 1_471_980_683_662_974_915
        @test gt.price == 99.05 &&
              gt.size == 100.0 &&
              gt.id == 429_974 &&
              isempty(gt.conditions)
        @test_throws ArgumentError iex_hist_trades(f; tape = 3)
        @test_throws ArgumentError iex_hist_trades(f; broken = :void)
        # not a capture at all
        bad = joinpath(dir, "bad.bin")
        write(bad, zeros(UInt8, 64))
        @test_throws IntegrityError iex_hist_trades(bad)
    end
end

@testset "vendor readers on published bytes" begin
    # Fixtures, generators and provenance: test/fixtures/PROVENANCE.md. The
    # committed IEX bytes are checked against facts of the day that do not
    # come from the reader (session hours, AAPL's 100-share round lot); where
    # the local SIP reference exists, every print is also checked against the
    # consolidated tape's record of the same execution: price and size equal,
    # the SIP's stamp after the venue's, the SIP's T, I, O and 6 flags.
    fixtures = joinpath(@__DIR__, "fixtures")
    reference = joinpath(fixtures, "sip_AAPL_20251209.toml")
    sip = isfile(reference) ? TOML.parsefile(reference) : nothing
    ns(dt) = Dates.value(dt - DateTime(1970)) * 1_000_000
    regular = ns(DateTime(2025, 12, 9, 14, 30)):(ns(DateTime(2025, 12, 9, 21))-1)
    function against_sip(trades, rows, bound)
        @test length(rows["price"]) == length(trades)
        for (k, t) in enumerate(trades)
            f = rows["flags"][k]
            @test t.price == rows["price"][k] && t.size == rows["size"][k]
            @test 0 < rows["time_ns"][k] - t.time_ns < bound
            @test ("I" in t.conditions) == occursin('I', f)
            @test ("cross_open" in t.conditions) == occursin('O', f)
            @test ("cross_close" in t.conditions) == occursin('6', f)
        end
    end

    q = iex_hist_trades(joinpath(fixtures, "iex_AAPL_20251209.pcapng"); symbols = ["AAPL"])
    @test (q.prints, q.packets, q.segments) == (10, 10, 10)
    @test q.gaps == 4                     # the excerpt skips the frames between
    @test all(t -> t.symbol == "AAPL" && t.exchange == "V", q.trades)
    @test issorted(map(t -> t.time_ns, q.trades)) && allunique(map(t -> t.id, q.trades))
    for t in q.trades
        @test ("T" in t.conditions) == !(t.time_ns in regular)
        @test ("I" in t.conditions) == (t.size < 100)
    end
    # Imported, the excerpt marks the day: it ends without the End of Messages
    # event, which takes precedence over its sequence gaps as the reason, and
    # a recompaction of the import's raw parts keeps the marker.
    mktempdir() do dir
        p = joinpath(dir, "c.toml")
        write(
            p,
            "[stream]\nsymbols = [\"AAPL\"]\n[storage]\ndata_dir = \"data\"\nprocessed_format = \"csv\"\n[logging]\nlog_to_file = false\n",
        )
        cfg = load_config(p)
        files = run_import(
            cfg,
            joinpath(fixtures, "iex_AAPL_20251209.pcapng");
            format = :iex,
            date = Date(2025, 12, 9),
        )
        @test length(files) == 1
        marker = only(files) * ".incomplete.toml"
        @test occursin("ends early", TOML.parsefile(marker)["reason"])
        compact_raw(cfg, filter(endswith(".jsonl"), readdir(cfg.raw_dir; join = true)))
        @test occursin("ends early", TOML.parsefile(marker)["reason"])
    end
    # Sequence gaps alone mark a day, at the import and at a recompaction;
    # a file that ends early takes precedence as the reason.
    @test MarketTickStreamer._import_marked((; truncated = false, gaps = 4))(
        "AAPL",
        Date(2025, 12, 9),
    ) == "the capture has 4 sequence gaps"
    @test MarketTickStreamer._import_marked((; truncated = true, gaps = 4))(
        "AAPL",
        Date(2025, 12, 9),
    ) == "the vendor file ends early"
    mktempdir() do dir
        sidecar = joinpath(dir, "s1.meta.toml")
        write(
            sidecar,
            "[session]\nstatus = \"completed\"\n[session.source]\ntruncated = false\ngaps = 4\n",
        )
        @test MarketTickStreamer._incomplete_reason(sidecar, "s1") ==
              "session s1 read a capture with 4 sequence gaps"
    end
    if sip === nothing
        @test_skip "local SIP reference not present"
    else
        against_sip(q.trades, sip["iex"], 1_000_000)
        @test all(
            k -> ("T" in q.trades[k].conditions) == occursin('T', sip["iex"]["flags"][k]),
            1:10,
        )
    end

    itch = joinpath(fixtures, "itch50_AAPL_20251209.bin")
    if isfile(itch)
        r = itch50_trades(itch, Date(2025, 12, 9); symbols = ["AAPL"])
        @test (r.messages, r.prints, r.unresolved, r.symbols, r.truncated) ==
              (37, 22, 0, 1, false)
        @test all(t -> t.tape == "C" && t.exchange == "Q", r.trades)
        crosses = filter(t -> startswith(t.conditions[1], "cross"), r.trades)
        @test [c.conditions[1] for c in crosses] == ["cross_open", "cross_close"]
        @test crosses[1].time_ns - regular[1] in 0:60_000_000_000
        @test crosses[2].time_ns - (regular[end] + 1) in 0:60_000_000_000
        for t in r.trades
            t in crosses || @test ("I" in t.conditions) == (t.size < 100)
        end
        sip === nothing || haskey(sip, "itch") && against_sip(r.trades, sip["itch"], 25_000)
    else
        # Nasdaq's sample files carry no licence; the excerpt is cut locally
        # by test/fixtures/extract_itch50.jl.
        @test_skip "ITCH 5.0 golden excerpt not present"
    end
end

# `step()` in a loop for `seconds`. With `signal`, the process first sends
# itself the interrupt signal, which Julia delivers to the task running on the
# first thread at one of its next safepoints: at a random point of the loop,
# and at the latest at the safepoint that ends each pass, whatever `step`
# compiles to. Returns whether an interrupt ended the loop.
function spin(step, seconds; signal::Bool)
    try
        signal && ccall(:kill, Cint, (Cint, Cint), getpid(), Base.SIGINT)
        t = time()
        while time() - t < seconds
            step()
            GC.safepoint()
        end
        return false
    catch e
        e isa InterruptException || rethrow()
        return true
    end
end

# An `IO` that stores at most `room` bytes and reports the rest by a short
# count alone, as an `IOStream` does on a full disk for a block above its
# buffer. A `flush_errno` other than 0 makes `flush` throw the `SystemError` of
# that code, as an `IOStream` does for a smaller block.
struct FullDiskIO <: IO
    stored::Vector{UInt8}
    room::Int
    flush_errno::Int
end
function Base.unsafe_write(io::FullDiskIO, p::Ptr{UInt8}, n::UInt)
    k = min(Int(n), io.room - length(io.stored))
    append!(io.stored, unsafe_wrap(Array, p, k))
    return k
end
Base.flush(io::FullDiskIO) =
    io.flush_errno == 0 ? nothing : throw(SystemError("flush", io.flush_errno))

# A stand-in for a response stream whose `close` throws, as closing a broken
# connection may.
struct BrokenStream
    failure::Exception
end
Base.close(s::BrokenStream) = throw(s.failure)

# An `IO` that takes every write and whose `close` throws `failure`: given an
# error number, the `SystemError` of that number, as the close of a file on a
# network filesystem that reports a full disk only then. `closes` counts the
# calls.
struct CloseFailsIO <: IO
    failure::Exception
    closes::Base.RefValue{Int}
end
CloseFailsIO(failure::Exception) = CloseFailsIO(failure, Ref(0))
CloseFailsIO(errno::Integer) = CloseFailsIO(SystemError("close", errno))
Base.unsafe_write(::CloseFailsIO, ::Ptr{UInt8}, n::UInt) = Int(n)
Base.flush(::CloseFailsIO) = nothing
function Base.close(io::CloseFailsIO)
    io.closes[] += 1
    throw(io.failure)
end

@testset "fetch: resumable Range downloads, announced sizes, CRC-32C" begin
    payload = rand(Xoshiro(3), UInt8, 3 * 1024 * 1024 + 123)
    crc = string(crc32c(payload); base = 16, pad = 8)
    crc_b64 = base64encode([UInt8((crc32c(payload) >> (8 * (3 - k))) & 0xff) for k in 0:3])
    ranges = String[]
    ranges_lock = ReentrantLock()
    port = freeport(8981)
    router = HTTP.Router()
    HTTP.register!(
        router,
        "HEAD",
        "/f/{name}",
        function (req)
            # a URL the host does not know; every other name is announced
            HTTP.getparams(req)["name"] == "unknown.gz" &&
                return HTTP.Response(404, "Not Found")
            return HTTP.Response(
                200,
                [
                    "Content-Length" => string(length(payload)),
                    "x-goog-hash" => "crc32c=$crc_b64,md5=AAAA",
                ],
            )
        end,
    )
    HTTP.register!(
        router,
        "GET",
        "/f/{name}",
        function (req)
            name = HTTP.getparams(req)["name"]
            name == "missing.gz" && return HTTP.Response(404, "Not Found")
            r = HTTP.header(req, "Range", "")
            lock(() -> push!(ranges, r), ranges_lock)
            # a host that fails for good past 2 MiB
            name == "failing.gz" &&
                parse(Int, split(split(r, '=')[2], '-')[1]) >= 2 << 20 &&
                return HTTP.Response(403, "Forbidden")
            # a host that answers a range without saying which
            name == "norange.gz" && return HTTP.Response(206, payload[1:1000])
            # a host that serves the first megabyte and then loses the file
            if name == "vanishing.gz"
                startswith(r, "bytes=0-") || return HTTP.Response(404, "Not Found")
                return HTTP.Response(
                    206,
                    ["Content-Range" => "bytes 0-999999/$(length(payload))"],
                    payload[1:1_000_000],
                )
            end
            # a host that ignores the requested start: the client must not splice
            name == "misaligned.gz" && return HTTP.Response(
                206,
                ["Content-Range" => "bytes 0-$(length(payload)-1)/$(length(payload))"],
                payload,
            )
            if isempty(r)
                return HTTP.Response(
                    200,
                    ["x-goog-hash" => "crc32c=$crc_b64,md5=AAAA"],
                    payload,
                )
            end
            lo, hi = split(split(r, '=')[2], '-')
            from = parse(Int, lo)
            from >= length(payload) && return HTTP.Response(
                416,
                ["Content-Range" => "bytes */$(length(payload))"],
            )
            to =
                isempty(hi) ? length(payload) - 1 :
                min(parse(Int, hi), length(payload) - 1)
            return HTTP.Response(
                206,
                [
                    "Content-Range" => "bytes $from-$to/$(length(payload))",
                    "x-goog-hash" => "crc32c=$crc_b64,md5=AAAA",
                ],
                payload[(from+1):(to+1)],
            )
        end,
    )
    HTTP.register!(
        router,
        "GET",
        "/api/1.0/hist",
        function (req)
            d = get(HTTP.queryparams(HTTP.URI(req.target)), "date", "")
            d == "20200102" || return HTTP.Response(404, "Not Found")
            return HTTP.Response(
                200,
                JSON.json([
                    Dict(
                        "link" => "http://127.0.0.1:$port/f/20200102_IEXTP1_DEEP1.0.pcap.gz",
                        "date" => d,
                        "feed" => "DEEP",
                        "version" => "1.0",
                        "protocol" => "IEXTP1",
                        "size" => string(length(payload)),
                    ),
                    Dict(
                        "link" => "http://127.0.0.1:$port/f/20200102_IEXTP1_TOPS1.6.pcap.gz",
                        "date" => d,
                        "feed" => "TOPS",
                        "version" => "1.6",
                        "protocol" => "IEXTP1",
                        "size" => string(length(payload)),
                    ),
                ]),
            )
        end,
    )
    server = HTTP.serve!(router, "127.0.0.1", port; verbose = false)
    policy = MarketTickStreamer.RestPolicy(10, 5, 1)
    api = "http://127.0.0.1:$port/api/1.0"
    try
        mktempdir() do dir
            # ITCH: a partial file is resumed with a Range request and the size checked
            url = "http://127.0.0.1:$port/f/12302019.NASDAQ_ITCH50.gz"
            partial = joinpath(dir, "itch50", "12302019.NASDAQ_ITCH50.gz.partial")
            mkpath(dirname(partial))
            write(partial, payload[1:1_000_000])
            p = fetch_itch50(url, dir; policy)
            @test p == joinpath(dir, "itch50", "12302019.NASDAQ_ITCH50.gz")
            @test read(p) == payload && !isfile(partial)
            @test ranges == ["bytes=1000000-9388607"]
            @test fetch_itch50(url, dir; policy) == p && ranges == ["bytes=1000000-9388607"]   # reused
            # A URL the server does not know returns nothing. A file it announces
            # and then answers 404 for is the server failing: the fetch throws, and
            # the partial file of an earlier transfer is kept.
            @test fetch_itch50("http://127.0.0.1:$port/f/unknown.gz", dir; policy) ===
                  nothing
            announced_partial = joinpath(dir, "itch50", "missing.gz.partial")
            write(announced_partial, payload[1:5000])
            err = try
                fetch_itch50("http://127.0.0.1:$port/f/missing.gz", dir; policy)
            catch e
                e
            end
            @test err isa VendorError && occursin("announced but missing", err.msg)
            @test read(announced_partial) == payload[1:5000]
            @test !isfile(joinpath(dir, "itch50", "missing.gz"))
            rm(announced_partial; force = true)
            # A file the server announces, serves the first megabyte of and then
            # answers 404 for: the fetch throws and the megabyte stays.
            vanishing_partial = joinpath(dir, "itch50", "vanishing.gz.partial")
            err = try
                fetch_itch50("http://127.0.0.1:$port/f/vanishing.gz", dir; policy)
            catch e
                e
            end
            @test err isa VendorError && occursin("404", err.msg)
            @test isfile(vanishing_partial) &&
                  read(vanishing_partial) == payload[1:1_000_000]
            @test !isfile(joinpath(dir, "itch50", "vanishing.gz"))
            rm(vanishing_partial; force = true)
            # A 404 on the first request of a download: the file is reported absent
            # and nothing is written; a partial file of an earlier call stays as it
            # is, for the call that finds the host serving the file again.
            absent = joinpath(dir, "absent.bin")
            r404 = MarketTickStreamer._download_resumable(
                "http://127.0.0.1:$port/f/missing.gz",
                absent,
                policy,
            )
            @test !r404.found && isempty(r404.headers)
            @test !isfile(absent) && !isfile(absent * ".partial")
            write(absent * ".partial", payload[1:5000])
            r404 = MarketTickStreamer._download_resumable(
                "http://127.0.0.1:$port/f/missing.gz",
                absent,
                policy,
            )
            @test !r404.found && isempty(r404.headers)
            @test read(absent * ".partial") == payload[1:5000] && !isfile(absent)
            rm(absent * ".partial"; force = true)
            # IEX: index, feed selection, download, CRC-32C
            idx = iex_hist_index(Date(2020, 1, 2); api_base = api, policy)
            @test [e["feed"] for e in idx] == ["DEEP", "TOPS"]
            @test iex_hist_index(Date(2020, 1, 3); api_base = api, policy) === nothing
            empty!(ranges)
            q = fetch_iex_hist(Date(2020, 1, 2), dir; feed = "tops", api_base = api, policy)
            @test q == joinpath(dir, "iex", "20200102_IEXTP1_TOPS1.6.pcap.gz") &&
                  read(q) == payload
            @test ranges == ["bytes=0-8388607"]
            @test fetch_iex_hist(
                Date(2020, 1, 2),
                dir;
                feed = "TOPS",
                api_base = api,
                policy,
            ) == q
            @test ranges == ["bytes=0-8388607"]              # verified copy reused
            @test fetch_iex_hist(Date(2020, 1, 3), dir; api_base = api, policy) === nothing
            @test_throws VendorError fetch_iex_hist(
                Date(2020, 1, 2),
                dir;
                feed = "DPLS",
                api_base = api,
                policy,
            )
            # a corrupted copy of the right size is re-downloaded
            bad = copy(payload)
            bad[1] ⊻= 0xff
            write(q, bad)
            @test fetch_iex_hist(Date(2020, 1, 2), dir; api_base = api, policy) == q
            @test read(q) == payload
            # A transfer resumed from a complete partial file meets only a 416,
            # which carries no checksum: the host is asked for it, and a
            # corrupted partial of the right size is caught and removed.
            deep = joinpath(dir, "iex", "20200102_IEXTP1_DEEP1.0.pcap.gz")
            write(deep * ".partial", bad)
            @test_throws IntegrityError fetch_iex_hist(
                Date(2020, 1, 2),
                dir;
                feed = "deep",
                api_base = api,
                policy,
            )
            @test !isfile(deep)
            # chunked transfer: one bounded request per chunk, the last one clipped
            empty!(ranges)
            chunked = joinpath(dir, "chunked.bin")
            r3 = MarketTickStreamer._download_resumable(
                url,
                chunked,
                policy;
                chunk_bytes = 1 << 20,
            )
            @test r3.found && read(chunked) == payload
            @test ranges == [
                "bytes=0-1048575",
                "bytes=1048576-2097151",
                "bytes=2097152-3145727",
                "bytes=3145728-4194303",
            ]
            # a 206 whose range does not start where the partial ends is refused
            mis = joinpath(dir, "misaligned.bin")
            write(mis * ".partial", payload[1:1_000_000])
            # One request per refusal: a refused splice is not retried.
            empty!(ranges)
            @test_throws VendorError MarketTickStreamer._download_resumable(
                "http://127.0.0.1:$port/f/misaligned.gz",
                mis,
                policy,
            )
            @test length(ranges) == 1
            @test filesize(mis * ".partial") == 1_000_000      # untouched, for the next attempt
            # and so is a 206 that names no range at all, with or without a
            # partial file to continue
            nr = joinpath(dir, "norange.bin")
            norange = "http://127.0.0.1:$port/f/norange.gz"
            empty!(ranges)
            @test_throws "refusing to splice" MarketTickStreamer._download_resumable(
                norange,
                nr,
                policy,
            )
            @test length(ranges) == 1
            empty!(ranges)
            @test_throws VendorError MarketTickStreamer._download_resumable(
                norange,
                nr,
                policy,
            )
            @test length(ranges) == 1
            write(nr * ".partial", payload[1:500])
            empty!(ranges)
            @test_throws "refusing to splice" MarketTickStreamer._download_resumable(
                norange,
                nr,
                policy,
            )
            @test length(ranges) == 1
            @test filesize(nr * ".partial") == 500 && !isfile(nr)
            empty!(ranges)
            @test_throws VendorError MarketTickStreamer._download_resumable(
                norange,
                nr,
                policy,
            )
            @test length(ranges) == 1
            @test MarketTickStreamer._content_range_start(
                "bytes 1000000-2097151/3145851",
            ) == 1_000_000
            @test MarketTickStreamer._content_range_total("bytes 0-9/3145851") == 3145851
            @test MarketTickStreamer._content_range_total("") == -1
            # the policy's 10 s, plus 8 MiB at 50 kB/s (167.8 s) with a quarter
            # added: 10 + ceil(209.7)
            @test MarketTickStreamer._chunk_timeout(policy, 8 << 20) == 10 + 210
            # a download cap paces the body: 3.1 MB at 4 MB/s takes at least
            # 0.79 s (a local transfer otherwise takes milliseconds), and a
            # cap below 50 kB/s stretches the chunk timeout to match
            capped = MarketTickStreamer.RestPolicy(10, 5, 1; max_download_rate = 4e6)
            t = @elapsed r4 = MarketTickStreamer._download_resumable(
                url,
                joinpath(dir, "capped.bin"),
                capped,
            )
            @test r4.found && read(joinpath(dir, "capped.bin")) == payload
            @test t >= length(payload) / 4e6
            # several connections: the first chunk alone (it names the
            # length), the rest claimed concurrently and appended in order
            par = MarketTickStreamer.RestPolicy(10, 5, 1; download_connections = 3)
            empty!(ranges)
            pp = joinpath(dir, "parallel.bin")
            r5 = MarketTickStreamer._download_resumable(url, pp, par; chunk_bytes = 1 << 20)
            @test r5.found && read(pp) == payload && !isfile(pp * ".partial")
            @test ranges[1] == "bytes=0-1048575"
            @test sort(ranges[2:end]) == [
                "bytes=1048576-2097151",
                "bytes=2097152-3145727",
                "bytes=3145728-3145850",
            ]
            # a partial file left by a sequential transfer resumes in parallel
            pr = joinpath(dir, "parallel-resumed.bin")
            write(pr * ".partial", payload[1:1_000_000])
            empty!(ranges)
            @test MarketTickStreamer._download_resumable(
                url,
                pr,
                par;
                chunk_bytes = 1 << 20,
            ).found && read(pr) == payload
            @test ranges[1] == "bytes=1000000-2048575" && length(ranges) == 3
            # a transfer reports its progress every `progress_s` seconds
            @test_logs (:info, "downloading") match_mode = :any MarketTickStreamer._download_resumable(
                url,
                joinpath(dir, "progress.bin"),
                par;
                chunk_bytes = 1 << 20,
                progress_s = 0,
            )
            # the cap bounds the sum of the connections
            cappar = MarketTickStreamer.RestPolicy(
                10,
                5,
                1;
                max_download_rate = 4e6,
                download_connections = 2,
            )
            t = @elapsed MarketTickStreamer._download_resumable(
                url,
                joinpath(dir, "capped-parallel.bin"),
                cappar;
                chunk_bytes = 1 << 20,
            )
            @test read(joinpath(dir, "capped-parallel.bin")) == payload
            @test t >= length(payload) / 4e6
            # An interrupt in the caller's wait ends a transfer on two
            # connections at once, whether it lands in the first chunk (about
            # 5 s at 200 kB/s) or in the parallel phase, and nothing is written
            # after the call has returned: the partial file is a prefix of the
            # file, whole chunks only once the parallel phase has begun.
            slow = MarketTickStreamer.RestPolicy(
                10,
                5,
                1;
                max_download_rate = 2e5,
                download_connections = 2,
            )
            ip = joinpath(dir, "interrupted.bin")
            caller = @async MarketTickStreamer._download_resumable(
                url,
                ip,
                slow;
                chunk_bytes = 1 << 20,
            )
            sleep(7.0)
            istaskdone(caller) || schedule(caller, InterruptException(); error = true)
            t = @elapsed err = try
                fetch(caller)
                nothing
            catch e
                e
            end
            @test err isa TaskFailedException && err.task.exception isa InterruptException
            @test t < 2.0
            kept = isfile(ip * ".partial") ? read(ip * ".partial") : UInt8[]
            @test kept == payload[1:length(kept)] && !isfile(ip)
            @test length(kept) < 1 << 20 || length(kept) % (1 << 20) == 0
            sleep(1.5)
            @test (isfile(ip * ".partial") ? filesize(ip * ".partial") : 0) == length(kept)
            # The same on one connection, in the first chunk: the request runs off
            # the caller's thread, so the call returns at the interrupt, and the
            # file does not grow afterwards. The loopback host delivers the chunk
            # at once, so the write guard itself is exercised by the case below.
            seq = MarketTickStreamer.RestPolicy(10, 5, 1; max_download_rate = 2e5)
            sp = joinpath(dir, "interrupted-seq.bin")
            caller = @async MarketTickStreamer._download_resumable(
                url,
                sp,
                seq;
                chunk_bytes = 1 << 20,
            )
            sleep(2.0)
            istaskdone(caller) || schedule(caller, InterruptException(); error = true)
            t = @elapsed err = try
                fetch(caller)
                nothing
            catch e
                e
            end
            @test err isa TaskFailedException && err.task.exception isa InterruptException
            @test t < 2.0
            n1 = isfile(sp * ".partial") ? filesize(sp * ".partial") : 0
            sleep(1.5)
            n2 = isfile(sp * ".partial") ? filesize(sp * ".partial") : 0
            @test n2 == n1
            @test (n2 == 0 || read(sp * ".partial") == payload[1:n2]) && !isfile(sp)
            # The same from a host that sends 4 KiB every 50 ms: what was
            # received is in the file when the call returns, and nothing is
            # written after it (an IOStream holds small writes back otherwise).
            small_port = freeport(9003)
            small_server = HTTP.serve!(
                "127.0.0.1",
                small_port;
                stream = true,
                verbose = false,
            ) do http::HTTP.Stream
                r = HTTP.header(http.message, "Range", "")
                lo, hi = split(split(r, '=')[2], '-')
                from, to = parse(Int, lo), min(parse(Int, hi), length(payload) - 1)
                HTTP.setstatus(http, 206)
                HTTP.setheader(
                    http,
                    "Content-Range" => "bytes $from-$to/$(length(payload))",
                )
                HTTP.setheader(http, "Content-Length" => string(to - from + 1))
                HTTP.startwrite(http)
                try
                    k = from
                    while k <= to
                        n = min(4096, to - k + 1)
                        write(http, payload[(k+1):(k+n)])
                        k += n
                        sleep(0.05)
                    end
                catch e
                    e isa Base.IOError || e isa EOFError || rethrow()
                end
            end
            try
                smp = joinpath(dir, "interrupted-small.bin")
                caller = @async MarketTickStreamer._download_resumable(
                    "http://127.0.0.1:$small_port/f/small.gz",
                    smp,
                    MarketTickStreamer.RestPolicy(10, 5, 1);
                    chunk_bytes = 1 << 20,
                )
                # interrupted once 40 kB have arrived, however long that takes
                timedwait(
                    () -> isfile(smp * ".partial") && filesize(smp * ".partial") >= 40_000,
                    30.0,
                )
                istaskdone(caller) || schedule(caller, InterruptException(); error = true)
                err = try
                    fetch(caller)
                    nothing
                catch e
                    e
                end
                @test err isa TaskFailedException &&
                      err.task.exception isa InterruptException
                n1 = isfile(smp * ".partial") ? filesize(smp * ".partial") : 0
                sleep(1.5)
                n2 = isfile(smp * ".partial") ? filesize(smp * ".partial") : 0
                @test n1 > 0 && n2 == n1
                @test read(smp * ".partial") == payload[1:n2] && !isfile(smp)
            finally
                close(small_server)
            end
            # The write guard of a download attempt: a stop of the guard or of its
            # parent refuses every later write; a stop takes effect before it waits
            # for the lock, and the wait holds through interrupts.
            g = MarketTickStreamer._WriteGuard()
            c = MarketTickStreamer._child(g)
            @test MarketTickStreamer._guarded(() -> 1, c) == 1
            MarketTickStreamer._stop!(g)
            @test MarketTickStreamer._stopped(c)
            @test_throws InterruptException MarketTickStreamer._guarded(() -> 1, c)
            g = MarketTickStreamer._WriteGuard()
            c = MarketTickStreamer._child(g)
            MarketTickStreamer._stop!(c)
            @test !MarketTickStreamer._stopped(g) && MarketTickStreamer._stopped(c)
            @test MarketTickStreamer._guarded(() -> 2, MarketTickStreamer._child(g)) == 2
            # A child made with `own_lock = true` is stopped with its parent through
            # the flag and has a lock of its own, so that its stop does not wait
            # behind a sibling's write; a child sharing the lock does wait.
            g = MarketTickStreamer._WriteGuard()
            a = MarketTickStreamer._child(g; own_lock = true)
            b = MarketTickStreamer._child(g; own_lock = true)
            @test a.lock !== g.lock
            @test a.lock !== b.lock
            @test a.parent === g
            @test MarketTickStreamer._child(g).lock === g.lock
            held = Base.Event()
            release = Base.Event()
            holder = Threads.@spawn lock(b.lock) do
                notify(held)
                wait(release)
            end
            wait(held)
            stopper = Threads.@spawn MarketTickStreamer._stop!(a)
            @test timedwait(() -> istaskdone(stopper), 5.0) === :ok
            @test MarketTickStreamer._stopped(a) &&
                  !MarketTickStreamer._stopped(b) &&
                  !MarketTickStreamer._stopped(g)
            notify(release)
            @test timedwait(() -> istaskdone(holder), 10.0) === :ok
            g.stopped[] = true
            @test MarketTickStreamer._stopped(b)
            @test_throws InterruptException MarketTickStreamer._guarded(() -> 1, b)
            g = MarketTickStreamer._WriteGuard()
            c = MarketTickStreamer._child(g)
            d = MarketTickStreamer._child(g)
            held = Base.Event()
            release = Base.Event()
            holder = Threads.@spawn lock(d.lock) do
                notify(held)
                wait(release)
            end
            wait(held)
            stopper = Threads.@spawn MarketTickStreamer._stop!(c)
            sleep(0.3)
            @test !istaskdone(stopper)
            notify(release)
            @test timedwait(() -> istaskdone(stopper), 10.0) === :ok
            @test timedwait(() -> istaskdone(holder), 10.0) === :ok
            # A body under `_guarded` runs with the guard's lock held, and a stop
            # that begins while it runs returns only after it has ended. The
            # body holds its thread without yielding, as a write in a system
            # call does. The stop begins beside it wherever another thread can
            # run it, which the second answer records: on a single thread it
            # cannot begin before the body has ended, and the third answer
            # shows nothing there.
            g = MarketTickStreamer._WriteGuard()
            stopper_ref = Ref{Task}()
            stop_begun = Threads.Atomic{Bool}(false)
            during = MarketTickStreamer._guarded(g) do
                locked = islocked(g.lock)
                stopper_ref[] = Threads.@spawn begin
                    stop_begun[] = true
                    MarketTickStreamer._stop!(g)
                end
                Libc.systemsleep(0.3)
                (locked, stop_begun[], istaskdone(stopper_ref[]))
            end
            beside = Threads.threadpool() === :interactive || Threads.nthreads(:default) > 1
            @test during == (true, beside, false)
            @test timedwait(() -> istaskdone(stopper_ref[]), 10.0) === :ok
            @test MarketTickStreamer._stopped(g) && !islocked(g.lock)
            # An interrupt signal taken by the task that writes under a guard, in
            # the instant it releases the guard's lock, does not leave the lock
            # held. The task sends its own process the signal and goes on taking
            # and releasing the lock until the interrupt is thrown, so that the
            # signal lands at a random point of that cycle: under a lock taken
            # with `@lock`, a quarter to a third of the signals left it held.
            # Julia delivers the signal to the task running on the first thread:
            # this one, with or without an interactive thread, as long as it
            # runs there.
            if Sys.isunix() && Threads.threadid() == 1
                Base.exit_on_sigint(false)
                guards = [MarketTickStreamer._WriteGuard() for _ in 1:100]
                current = Ref(first(guards))
                cycle = () -> MarketTickStreamer._guarded(() -> nothing, current[])
                spin(cycle, 0.05; signal = false)   # compiled before the first signal
                interrupted = 0
                for guard in guards
                    current[] = guard
                    interrupted += spin(cycle, 5.0; signal = true)
                end
                @test interrupted == 100
                @test count(guard -> islocked(guard.lock), guards) == 0
            else
                @test_skip "an interrupt signal at the release of the guard's lock: the test task is not on the first thread of a Unix process"
            end
            # A try of `_fetch_range` writes under a lock of its own: a chunk
            # arrives while the lock of the guard it was given is held elsewhere.
            g = MarketTickStreamer._WriteGuard()
            held = Base.Event()
            release = Base.Event()
            holder = Threads.@spawn lock(g.lock) do
                notify(held)
                wait(release)
            end
            wait(held)
            own_fetch = @async try
                MarketTickStreamer._fetch_range(
                    "http://127.0.0.1:$port/f/own.gz",
                    Int64(0),
                    Int64(999),
                    MarketTickStreamer.RestPolicy(10, 5, 0),
                    Inf;
                    guard = g,
                )
            catch e
                e
            end
            @test timedwait(() -> istaskdone(own_fetch), 10.0) === :ok
            @test (istaskdone(own_fetch) ? fetch(own_fetch) : nothing) == payload[1:1000]
            notify(release)
            @test timedwait(() -> istaskdone(holder), 10.0) === :ok
            g = MarketTickStreamer._WriteGuard()
            held = Base.Event()
            release = Base.Event()
            holder = Threads.@spawn lock(g.lock) do
                notify(held)
                wait(release)
            end
            wait(held)
            stopper = @async MarketTickStreamer._stop!(g)
            sleep(0.2)
            istaskdone(stopper) || schedule(stopper, InterruptException(); error = true)
            sleep(0.2)
            # the interrupt is held back while the lock is awaited
            @test !istaskdone(stopper)
            @test MarketTickStreamer._stopped(g)
            notify(release)
            @test timedwait(() -> istaskdone(stopper), 10.0) === :ok
            @test stopper.exception isa InterruptException
            wait(holder)
            # Two interrupts in the wait for an attempt: the first stops the guard,
            # the second lands while the stop awaits the lock of a write in
            # progress. The call ends only after that write has reached the file.
            # A task that holds the guard's lock itself stands in for the write:
            # a body under `_guarded` must not wait.
            g = MarketTickStreamer._WriteGuard()
            partial = joinpath(dir, "two-interrupts.bin.partial")
            touch(partial)
            entered = Threads.Atomic{Bool}(false)
            release = Base.Event()
            holder = Threads.@spawn lock(g.lock) do
                entered[] = true
                wait(release)
                open(io -> write(io, b"late"), partial, "a")
            end
            # bounded: a holder that never took the lock fails here
            @test timedwait(() -> entered[], 10.0) === :ok
            caller = @async try
                MarketTickStreamer._await_attempt(() -> wait(release), g)
                (:returned, filesize(partial))
            catch e
                (e, filesize(partial))
            end
            sleep(0.3)
            # a call that has ended already fails the assertions below; an
            # interrupt scheduled into it would end the testset instead
            istaskdone(caller) || schedule(caller, InterruptException(); error = true)
            sleep(0.3)
            @test !istaskdone(caller) && MarketTickStreamer._stopped(g)
            istaskdone(caller) || schedule(caller, InterruptException(); error = true)
            sleep(0.3)
            @test !istaskdone(caller)
            @test filesize(partial) == 0
            notify(release)
            @test timedwait(() -> istaskdone(caller), 10.0) === :ok
            ended, size_then = istaskdone(caller) ? fetch(caller) : (nothing, -1)
            @test ended isa InterruptException
            @test size_then == 4
            @test timedwait(() -> istaskdone(holder), 10.0) === :ok
            # An attempt runs in a task of the default pool. Its failure is thrown
            # as raised, the guard stopped first.
            g = MarketTickStreamer._WriteGuard()
            pool = Ref(:none)
            @test MarketTickStreamer._await_attempt(
                () -> (pool[] = Threads.threadpool(current_task())),
                g,
            ) === nothing
            @test pool[] === :default && !MarketTickStreamer._stopped(g)
            @test_throws ArgumentError MarketTickStreamer._await_attempt(
                () -> throw(ArgumentError("refused")),
                g,
            )
            @test MarketTickStreamer._stopped(g)
            # Under a stopped guard a chunk's body is refused, and a chunk is not
            # asked for: nothing listens on the port, and no connection is tried.
            g = MarketTickStreamer._WriteGuard()
            into = IOBuffer()
            @test MarketTickStreamer._paced_copy!(
                into,
                IOBuffer(b"body"),
                Inf;
                guard = g,
            ) == 4
            @test take!(into) == b"body"
            MarketTickStreamer._stop!(g)
            @test_throws InterruptException MarketTickStreamer._paced_copy!(
                into,
                IOBuffer(b"body"),
                Inf;
                guard = g,
            )
            @test position(into) == 0
            @test_throws InterruptException MarketTickStreamer._fetch_range(
                "http://127.0.0.1:$(freeport(9019))/x",
                Int64(0),
                Int64(9),
                MarketTickStreamer.RestPolicy(1, 1, 0),
                Inf;
                guard = g,
            )
            # A write that falls short, or whose flush reports a full disk, throws
            # `ResourceError` with `resource === :disk`; the bytes stored are a
            # prefix of the block; another failure of `flush` is thrown as raised.
            io = FullDiskIO(UInt8[], 10, 0)
            @test MarketTickStreamer._write_through(io, collect(0x01:0x0a)) == 10
            @test io.stored == collect(0x01:0x0a)
            io = FullDiskIO(UInt8[], 10, 0)
            err = try
                MarketTickStreamer._write_through(io, collect(0x01:0x19))
                nothing
            catch e
                e
            end
            @test err isa ResourceError && err.resource === :disk
            @test occursin("only 10 of 25 bytes", err.msg)
            @test io.stored == collect(0x01:0x0a)
            io = FullDiskIO(UInt8[], 0, 0)
            err = try
                MarketTickStreamer._write_through(io, collect(0x01:0x19))
                nothing
            catch e
                e
            end
            @test err isa ResourceError && err.resource === :disk
            @test occursin("only 0 of 25 bytes", err.msg)
            for code in (Libc.ENOSPC, Libc.EFBIG, Libc.EDQUOT)
                io = FullDiskIO(UInt8[], 100, code)
                err = try
                    MarketTickStreamer._write_through(io, collect(0x01:0x19))
                    nothing
                catch e
                    e
                end
                @test err isa ResourceError && err.resource === :disk
                @test occursin(Libc.strerror(code), err.msg)
            end
            @test_throws SystemError MarketTickStreamer._write_through(
                FullDiskIO(UInt8[], 100, Libc.EIO),
                collect(0x01:0x19),
            )
            into = IOBuffer()
            @test MarketTickStreamer._write_through(into, b"abc") == 3
            @test take!(into) == b"abc"
            # A file that can be opened is; a failure that does not mean a full
            # disk is thrown as raised.
            opened = MarketTickStreamer._open_checked(joinpath(dir, "checked.bin"), "a")
            @test opened isa IOStream
            close(opened)
            @test_throws SystemError MarketTickStreamer._open_checked(
                joinpath(dir, "no-such-directory", "checked.bin"),
                "a",
            )
            # An open that finds no inode or no quota left: the suite cannot run a
            # filesystem out of them, so the failure comes from an opener given in
            # place of `open`.
            for code in (Libc.ENOSPC, Libc.EFBIG, Libc.EDQUOT)
                err = try
                    MarketTickStreamer._open_checked(
                        "/data/x.partial",
                        "a",
                        (path, mode) -> throw(SystemError("opening file $path", code)),
                    )
                    nothing
                catch e
                    e
                end
                @test err isa ResourceError && err.resource === :disk
                @test occursin("/data/x.partial", err.msg) &&
                      occursin(Libc.strerror(code), err.msg)
            end
            @test_throws SystemError MarketTickStreamer._open_checked(
                "/data/x.partial",
                "a",
                (path, mode) -> throw(SystemError("opening file $path", Libc.EACCES)),
            )
            # The guarded open closes its file and reports a full disk that shows
            # only at the close, as a network filesystem may; a failure of the
            # body is passed on whatever the close then meets; an open that finds
            # no space is reported through the same check.
            for code in (Libc.ENOSPC, Libc.EFBIG, Libc.EDQUOT)
                failing = CloseFailsIO(code)
                err = try
                    MarketTickStreamer._open_guarded(
                        io -> MarketTickStreamer._write_through(io, b"abc"),
                        "/data/x.partial",
                        "a",
                        nothing,
                        (path, mode) -> failing,
                    )
                catch e
                    e
                end
                @test err isa ResourceError && err.resource === :disk
                @test err isa ResourceError && occursin("/data/x.partial", err.msg)
                @test failing.closes[] == 1
            end
            failing = CloseFailsIO(Libc.EIO)
            @test_throws SystemError MarketTickStreamer._open_guarded(
                io -> MarketTickStreamer._write_through(io, b"abc"),
                "/data/x.partial",
                "a",
                nothing,
                (path, mode) -> failing,
            )
            # A body that fails: a close that reports a full disk is the failure
            # passed on, since a failure of the transport would be retried onto
            # bytes the close has just reported as not stored; any other failure of
            # the close is dropped and the body's passed on.
            for body in (
                io -> throw(ArgumentError("refused")),
                io -> throw(Base.IOError("connection reset", 0)),
                io -> throw(ResourceError(:disk, "short")),
            )
                failing = CloseFailsIO(Libc.ENOSPC)
                err = try
                    MarketTickStreamer._open_guarded(
                        body,
                        "/data/x.partial",
                        "a",
                        nothing,
                        (path, mode) -> failing,
                    )
                catch e
                    e
                end
                @test err isa ResourceError && err.resource === :disk
                @test failing.closes[] == 1
            end
            failing = CloseFailsIO(Libc.EIO)
            @test_throws ArgumentError MarketTickStreamer._open_guarded(
                io -> throw(ArgumentError("refused")),
                "/data/x.partial",
                "a",
                nothing,
                (path, mode) -> failing,
            )
            @test failing.closes[] == 1
            failing = CloseFailsIO(Libc.EIO)
            @test_throws Base.IOError MarketTickStreamer._open_guarded(
                io -> throw(Base.IOError("connection reset", 0)),
                "/data/x.partial",
                "a",
                nothing,
                (path, mode) -> failing,
            )
            @test failing.closes[] == 1
            # An interrupt thrown by the close is passed on, whatever the body did.
            for body in (
                io -> MarketTickStreamer._write_through(io, b"abc"),
                io -> throw(ArgumentError("refused")),
                io -> throw(ResourceError(:disk, "short")),
            )
                failing = CloseFailsIO(InterruptException())
                err = try
                    MarketTickStreamer._open_guarded(
                        body,
                        "/data/x.partial",
                        "a",
                        nothing,
                        (path, mode) -> failing,
                    )
                catch e
                    e
                end
                @test err isa InterruptException
                @test failing.closes[] == 1
            end
            err = try
                MarketTickStreamer._open_guarded(
                    io -> 1,
                    "/data/x.partial",
                    "a",
                    nothing,
                    (path, mode) ->
                        throw(SystemError("opening file $path", Libc.ENOSPC)),
                )
            catch e
                e
            end
            @test err isa ResourceError && err.resource === :disk
            guarded_path = joinpath(dir, "guarded.bin")
            @test MarketTickStreamer._open_guarded(
                io -> MarketTickStreamer._write_through(io, b"abc"),
                guarded_path,
                "a",
                nothing,
            ) == 3
            @test read(guarded_path) == b"abc"
            # The close of an unread response drops what closing a broken stream
            # throws, an interrupt excepted; a handler's failure is passed on as
            # raised whatever its close meets.
            @test MarketTickStreamer._close_unread(
                BrokenStream(Base.IOError("broken", 0)),
            ) === nothing
            @test_throws InterruptException MarketTickStreamer._close_unread(
                BrokenStream(InterruptException()),
            )
            @test_throws ArgumentError MarketTickStreamer._closing_on_failure(
                () -> throw(ArgumentError("refused")),
                BrokenStream(Base.IOError("broken", 0)),
            )
            @test MarketTickStreamer._closing_on_failure(
                () -> 7,
                BrokenStream(Base.IOError("broken", 0)),
            ) == 7
            if ispath("/dev/full")
                # The kernel's own full device: a block below the 32 KiB buffer of
                # an `IOStream` fails in `flush`, a larger one is reported by a
                # count of zero.
                for nbytes in (10_000, 100_000)
                    err = open("/dev/full", "w") do io
                        try
                            MarketTickStreamer._write_through(io, zeros(UInt8, nbytes))
                            nothing
                        catch e
                            e
                        end
                    end
                    @test err isa ResourceError && err.resource === :disk
                end
            end
            # The pause of the rate cap lasts its time without a guard and under one
            # that is not stopped, and ends with the guard's stop or its parent's.
            t0 = time()
            @test MarketTickStreamer._pause(0.35, nothing) === nothing
            @test 0.3 <= time() - t0 < 5.0
            g = MarketTickStreamer._WriteGuard()
            t0 = time()
            @test MarketTickStreamer._pause(0.35, g) === nothing
            @test 0.3 <= time() - t0 < 5.0
            g = MarketTickStreamer._WriteGuard()
            pausing = Threads.@spawn try
                MarketTickStreamer._pause(60.0, g)
                :returned
            catch e
                e
            end
            sleep(0.3)
            @test !istaskdone(pausing)
            g.stopped[] = true
            @test timedwait(() -> istaskdone(pausing), 5.0) === :ok
            @test (istaskdone(pausing) ? fetch(pausing) : nothing) isa InterruptException
            g = MarketTickStreamer._WriteGuard()
            c = MarketTickStreamer._child(g)
            pausing = Threads.@spawn try
                MarketTickStreamer._pause(60.0, c)
                :returned
            catch e
                e
            end
            sleep(0.3)
            @test !istaskdone(pausing)
            g.stopped[] = true
            @test timedwait(() -> istaskdone(pausing), 5.0) === :ok
            @test (istaskdone(pausing) ? fetch(pausing) : nothing) isa InterruptException
            g = MarketTickStreamer._WriteGuard()
            g.stopped[] = true
            t0 = time()
            @test_throws InterruptException MarketTickStreamer._pause(60.0, g)
            @test time() - t0 < 5.0
            # A block of 100 kB at 10 kB/s is written at once and followed by a
            # pause of ten seconds; the stop ends the pause.
            g = MarketTickStreamer._WriteGuard()
            into = IOBuffer()
            copying = Threads.@spawn try
                MarketTickStreamer._paced_copy!(
                    into,
                    IOBuffer(zeros(UInt8, 100_000)),
                    1.0e4;
                    guard = g,
                )
                :returned
            catch e
                e
            end
            @test timedwait(() -> position(into) == 100_000, 10.0; pollint = 0.02) === :ok
            sleep(0.3)
            @test !istaskdone(copying)
            g.stopped[] = true
            @test timedwait(() -> istaskdone(copying), 5.0) === :ok
            @test (istaskdone(copying) ? fetch(copying) : nothing) isa InterruptException
            @test position(into) == 100_000
            # A stopped attempt sends no further request: a host that keeps
            # failing sees the try in flight and nothing after it. The host
            # holds its answer until the stop has taken effect, so that the
            # retry's backoff begins after the stop on any machine.
            fail_port = freeport(9011)
            hits = Threads.Atomic{Int}(0)
            answer = Base.Event()
            fail_server = HTTP.serve!("127.0.0.1", fail_port; verbose = false) do _
                Threads.atomic_add!(hits, 1)
                wait(answer)
                HTTP.Response(503)
            end
            stop_log = Test.TestLogger()
            try
                caller = Base.CoreLogging.with_logger(stop_log) do
                    @async MarketTickStreamer._download_resumable(
                        "http://127.0.0.1:$fail_port/x",
                        joinpath(dir, "stopped.bin"),
                        MarketTickStreamer.RestPolicy(1, 1, 1),
                    )
                end
                @test timedwait(() -> hits[] >= 1, 30.0) === :ok
                istaskdone(caller) || schedule(caller, InterruptException(); error = true)
                # bounded: a stop that waited for the request in flight fails here
                @test timedwait(() -> istaskdone(caller), 10.0) === :ok
                notify(answer)
                err = try
                    fetch(caller)
                    nothing
                catch e
                    e
                end
                @test err isa TaskFailedException &&
                      err.task.exception isa InterruptException
                sleep(2.5)                  # past the first backoff, 1.5 s at most
                @test hits[] == 1
                # answered 503 after the stop, the try in flight announced no retry
                @test !any(r -> occursin("retrying", string(r.message)), stop_log.logs)
            finally
                notify(answer)
                close(fail_server)
            end
            # The same for a parallel transfer: once the first chunk has named the
            # length, the requests of both connections are held, and answered 503
            # after the stop; neither connection asks again.
            pfail_port = freeport(9013)
            phits = Threads.Atomic{Int}(0)
            panswer = Base.Event()
            pfail_server = HTTP.serve!("127.0.0.1", pfail_port; verbose = false) do _
                k = Threads.atomic_add!(phits, 1) + 1
                if k > 1
                    wait(panswer)
                    return HTTP.Response(503)
                end
                HTTP.Response(
                    206,
                    ["Content-Range" => "bytes 0-999/4000", "Content-Length" => "1000"],
                    zeros(UInt8, 1000),
                )
            end
            pstop_log = Test.TestLogger()
            try
                caller = Base.CoreLogging.with_logger(pstop_log) do
                    @async MarketTickStreamer._download_resumable(
                        "http://127.0.0.1:$pfail_port/x",
                        joinpath(dir, "stopped-parallel.bin"),
                        MarketTickStreamer.RestPolicy(30, 1, 1; download_connections = 2);
                        chunk_bytes = 1000,
                    )
                end
                @test timedwait(() -> phits[] >= 3, 30.0) === :ok
                istaskdone(caller) || schedule(caller, InterruptException(); error = true)
                @test timedwait(() -> istaskdone(caller), 10.0) === :ok
                notify(panswer)
                err = try
                    fetch(caller)
                    nothing
                catch e
                    e
                end
                @test err isa TaskFailedException &&
                      err.task.exception isa InterruptException
                sleep(2.5)                  # past the first backoff, 1.5 s at most
                @test phits[] == 3
                @test !any(r -> occursin("retrying", string(r.message)), pstop_log.logs)
            finally
                notify(panswer)
                close(pfail_server)
            end
            # A connection that fails for good stops the retries of the others. Of
            # three connections one is refused (400), once the requests of all
            # three are at the host; the other two are answered 503 after the
            # transfer has failed, and neither asks again.
            qfail_port = freeport(9015)
            qhits = Threads.Atomic{Int}(0)
            qanswer = Base.Event()
            qfail_server = HTTP.serve!("127.0.0.1", qfail_port; verbose = false) do req
                k = Threads.atomic_add!(qhits, 1) + 1
                k == 1 && return HTTP.Response(
                    206,
                    ["Content-Range" => "bytes 0-999/4000", "Content-Length" => "1000"],
                    zeros(UInt8, 1000),
                )
                if HTTP.header(req, "Range") == "bytes=1000-1999"
                    timedwait(() -> qhits[] >= 4, 30.0)
                    return HTTP.Response(400)
                end
                wait(qanswer)
                HTTP.Response(503)
            end
            qstop_log = Test.TestLogger()
            # `f()` in a task of its own, awaited for `bound_s` seconds: whether
            # it ended by then, and what it returned or threw. A call that has
            # not ended is ended with an interrupt: a transfer that never
            # learned of its failure would otherwise hold the suite without end.
            function bounded(f, bound_s)
                task = @async try
                    f()
                catch e
                    e
                end
                ended = timedwait(() -> istaskdone(task), bound_s) === :ok
                ended || schedule(task, InterruptException(); error = true)
                timedwait(() -> istaskdone(task), 10.0)
                return (; ended, value = istaskdone(task) ? fetch(task) : nothing)
            end
            try
                # The host holds its other two answers until the call has ended.
                refused = bounded(30.0) do
                    Base.CoreLogging.with_logger(qstop_log) do
                        MarketTickStreamer._download_resumable(
                            "http://127.0.0.1:$qfail_port/x",
                            joinpath(dir, "failed-parallel.bin"),
                            MarketTickStreamer.RestPolicy(
                                30,
                                1,
                                1;
                                download_connections = 3,
                            );
                            chunk_bytes = 1000,
                        )
                    end
                end
                @test refused.ended
                err = refused.value
                @test err isa VendorError && occursin("with status 400", err.msg)
                @test qhits[] == 4
                notify(qanswer)
                sleep(2.5)                  # past the first backoff, 1.5 s at most
                @test qhits[] == 4
                @test !any(r -> occursin("retrying", string(r.message)), qstop_log.logs)
            finally
                notify(qanswer)
                close(qfail_server)
            end
            # A stopped download ends its request in flight: the host, sending
            # 400 kB in pieces over five seconds, finds the connection closed
            # instead of sending them all.
            cut_port = freeport(9021)
            cut_sent = Threads.Atomic{Int}(0)
            cut_whole = Threads.Atomic{Int}(0)
            cut_closed = Threads.Atomic{Int}(0)
            cut_server = HTTP.serve!(
                "127.0.0.1",
                cut_port;
                stream = true,
                verbose = false,
            ) do http::HTTP.Stream
                HTTP.setstatus(http, 206)
                HTTP.setheader(http, "Content-Range" => "bytes 0-399999/400000")
                HTTP.setheader(http, "Content-Length" => "400000")
                HTTP.startwrite(http)
                try
                    for _ in 1:100
                        write(http, zeros(UInt8, 4000))
                        Threads.atomic_add!(cut_sent, 4000)
                        sleep(0.05)
                    end
                    Threads.atomic_add!(cut_whole, 1)
                catch e
                    # a write to a connection its peer has closed
                    e isa Base.IOError || rethrow()
                    Threads.atomic_add!(cut_closed, 1)
                end
            end
            try
                cut_partial = joinpath(dir, "cut.bin.partial")
                caller = @async MarketTickStreamer._download_resumable(
                    "http://127.0.0.1:$cut_port/x",
                    joinpath(dir, "cut.bin"),
                    MarketTickStreamer.RestPolicy(30, 1, 0),
                )
                @test timedwait(
                    () -> isfile(cut_partial) && filesize(cut_partial) >= 8000,
                    30.0;
                    pollint = 0.02,
                ) === :ok
                cut_at_stop = cut_sent[]
                istaskdone(caller) || schedule(caller, InterruptException(); error = true)
                @test timedwait(() -> istaskdone(caller), 10.0) === :ok
                @test caller.exception isa InterruptException
                kept = filesize(cut_partial)
                # bounded past the five seconds a host left to send everything takes
                @test timedwait(() -> cut_whole[] + cut_closed[] == 1, 10.0) === :ok
                # Two pieces reach the socket after the stop, the one in flight and
                # the one that draws the reset; five allow for a slow runner.
                @test cut_closed[] == 1 && cut_whole[] == 0
                @test cut_sent[] - cut_at_stop <= 20_000
                @test filesize(cut_partial) == kept
            finally
                close(cut_server)
            end
            # The same on two connections: once the first chunk has named the
            # length, the hosts of both chunks in flight find their connections
            # closed, and no third chunk is asked for.
            pcut_port = freeport(9023)
            pcut_begun = Threads.Atomic{Int}(0)
            pcut_whole = Threads.Atomic{Int}(0)
            pcut_closed = Threads.Atomic{Int}(0)
            pcut_sent = Threads.Atomic{Int}(0)
            pcut_server = HTTP.serve!(
                "127.0.0.1",
                pcut_port;
                stream = true,
                verbose = false,
            ) do http::HTTP.Stream
                lo, hi = split(split(HTTP.header(http.message, "Range", ""), '=')[2], '-')
                from, to = parse(Int, lo), parse(Int, hi)
                HTTP.setstatus(http, 206)
                HTTP.setheader(http, "Content-Range" => "bytes $from-$to/400000")
                HTTP.setheader(http, "Content-Length" => string(to - from + 1))
                HTTP.startwrite(http)
                if from == 0
                    write(http, zeros(UInt8, to - from + 1))
                    return nothing
                end
                Threads.atomic_add!(pcut_begun, 1)
                try
                    for _ in 1:25
                        write(http, zeros(UInt8, 4000))
                        Threads.atomic_add!(pcut_sent, 4000)
                        sleep(0.2)
                    end
                    Threads.atomic_add!(pcut_whole, 1)
                catch e
                    # a write to a connection its peer has closed
                    e isa Base.IOError || rethrow()
                    Threads.atomic_add!(pcut_closed, 1)
                end
            end
            try
                pcut_partial = joinpath(dir, "pcut.bin.partial")
                caller = @async MarketTickStreamer._download_resumable(
                    "http://127.0.0.1:$pcut_port/x",
                    joinpath(dir, "pcut.bin"),
                    MarketTickStreamer.RestPolicy(30, 1, 0; download_connections = 2);
                    chunk_bytes = 100_000,
                )
                @test timedwait(() -> pcut_begun[] >= 2, 30.0) === :ok
                sleep(0.5)
                pcut_at_stop = pcut_sent[]
                istaskdone(caller) || schedule(caller, InterruptException(); error = true)
                @test timedwait(() -> istaskdone(caller), 10.0) === :ok
                @test caller.exception isa InterruptException
                @test timedwait(() -> pcut_whole[] + pcut_closed[] == 2, 10.0) === :ok
                # two pieces per host after the stop, as above; five each allowed
                @test pcut_closed[] == 2 && pcut_whole[] == 0
                @test pcut_sent[] - pcut_at_stop <= 40_000
                @test pcut_begun[] == 2
                @test filesize(pcut_partial) == 100_000
            finally
                close(pcut_server)
            end
            # Under a rate cap a stopped request closes its connection within the
            # poll of the pause, not after the pause the cap imposes. The stop
            # comes once the 200 kB the host sent at once are in the file: the
            # pause then under way is that of the last block read, 3.3 s for one
            # of 64 KiB at 20 kB/s and ten for all of it.
            cap_port = freeport(9029)
            cap_whole = Threads.Atomic{Int}(0)
            cap_closed = Threads.Atomic{Int}(0)
            cap_closed_at = Ref(0.0)
            cap_server = HTTP.serve!(
                "127.0.0.1",
                cap_port;
                stream = true,
                verbose = false,
            ) do http::HTTP.Stream
                HTTP.setstatus(http, 206)
                HTTP.setheader(http, "Content-Range" => "bytes 0-1999999/2000000")
                HTTP.setheader(http, "Content-Length" => "2000000")
                HTTP.startwrite(http)
                try
                    write(http, zeros(UInt8, 200_000))
                    for _ in 1:900
                        write(http, zeros(UInt8, 2000))
                        sleep(0.05)
                    end
                    Threads.atomic_add!(cap_whole, 1)
                catch e
                    # a write to a connection its peer has closed
                    e isa Base.IOError || rethrow()
                    cap_closed_at[] = time()
                    Threads.atomic_add!(cap_closed, 1)
                end
            end
            try
                cap_partial = joinpath(dir, "cap.bin.partial")
                caller = @async MarketTickStreamer._download_resumable(
                    "http://127.0.0.1:$cap_port/x",
                    joinpath(dir, "cap.bin"),
                    MarketTickStreamer.RestPolicy(30, 1, 0; max_download_rate = 20_000),
                )
                @test timedwait(
                    () -> isfile(cap_partial) && filesize(cap_partial) >= 200_000,
                    30.0;
                    pollint = 0.02,
                ) === :ok
                sleep(0.3)
                cap_stop_at = time()
                istaskdone(caller) || schedule(caller, InterruptException(); error = true)
                @test timedwait(() -> istaskdone(caller), 10.0) === :ok
                @test caller.exception isa InterruptException
                @test timedwait(() -> cap_whole[] + cap_closed[] == 1, 8.0) === :ok
                @test cap_closed[] == 1 && cap_whole[] == 0
                @test cap_closed_at[] - cap_stop_at < 1.5
            finally
                close(cap_server)
            end
            if ispath("/dev/full")
                # The partial file is a link to the kernel's full device, which
                # stores nothing; the download ends with a `ResourceError` after one
                # request, whether the bytes arrive in one block or in small ones,
                # and is not retried.
                full_port = freeport(9031)
                full_hits = Threads.Atomic{Int}(0)
                full_small = Threads.Atomic{Bool}(false)
                full_server = HTTP.serve!(
                    "127.0.0.1",
                    full_port;
                    stream = true,
                    verbose = false,
                ) do http::HTTP.Stream
                    spec = split(HTTP.header(http.message, "Range", ""), '=')[2]
                    lo, hi = split(spec, '-')
                    from = parse(Int, lo)
                    to = min(parse(Int, hi), 299_999)
                    Threads.atomic_add!(full_hits, 1)
                    HTTP.setstatus(http, 206)
                    HTTP.setheader(http, "Content-Range" => "bytes $from-$to/300000")
                    HTTP.setheader(http, "Content-Length" => string(to - from + 1))
                    HTTP.startwrite(http)
                    try
                        if full_small[]
                            for _ in 1:cld(to-from+1, 2000)
                                write(http, zeros(UInt8, min(2000, to - from + 1)))
                                sleep(0.05)
                            end
                        else
                            write(http, zeros(UInt8, to - from + 1))
                        end
                    catch e
                        # a write to a connection its peer has closed
                        e isa Base.IOError || rethrow()
                    end
                end
                try
                    for small in (false, true)
                        full_small[] = small
                        full_hits[] = 0
                        full_path = joinpath(dir, "full-$small.bin")
                        symlink("/dev/full", full_path * ".partial")
                        err = try
                            MarketTickStreamer._download_resumable(
                                "http://127.0.0.1:$full_port/x",
                                full_path,
                                MarketTickStreamer.RestPolicy(30, 1, 2);
                                chunk_bytes = 100_000,
                            )
                            nothing
                        catch e
                            e
                        end
                        @test err isa ResourceError && err.resource === :disk
                        @test full_hits[] == 1
                        @test !isfile(full_path)
                        rm(full_path * ".partial")
                    end
                    # The append of a parallel transfer notices the chunk it could
                    # not store.
                    full_small[] = false
                    ptmp = joinpath(dir, "pfull.bin.partial")
                    symlink("/dev/full", ptmp)
                    pfull = @async try
                        MarketTickStreamer._download_parallel!(
                            "http://127.0.0.1:$full_port/x",
                            ptmp,
                            Int64(0),
                            Int64(300_000),
                            MarketTickStreamer.RestPolicy(
                                30,
                                1,
                                0;
                                download_connections = 2,
                            ),
                            Int64(100_000),
                        )
                        :returned
                    catch e
                        e
                    end
                    @test timedwait(() -> istaskdone(pfull), 20.0) === :ok
                    r = istaskdone(pfull) ? fetch(pfull) : nothing
                    @test r isa ResourceError && r.resource === :disk
                    rm(ptmp)
                finally
                    close(full_server)
                end
            end
            # A connection asked for a range and answered 200 closes the response
            # instead of reading it; the error is the vendor's and is thrown at
            # once, without a retry.
            whole_port = freeport(9033)
            whole_hits = Threads.Atomic{Int}(0)
            whole_sent = Threads.Atomic{Int}(0)
            whole_whole = Threads.Atomic{Int}(0)
            whole_closed = Threads.Atomic{Int}(0)
            whole_server = HTTP.serve!(
                "127.0.0.1",
                whole_port;
                stream = true,
                verbose = false,
            ) do http::HTTP.Stream
                Threads.atomic_add!(whole_hits, 1)
                HTTP.setstatus(http, 200)
                HTTP.setheader(http, "Content-Length" => "4000000")
                HTTP.startwrite(http)
                try
                    for _ in 1:1000
                        write(http, zeros(UInt8, 4000))
                        Threads.atomic_add!(whole_sent, 4000)
                        sleep(0.02)
                    end
                    Threads.atomic_add!(whole_whole, 1)
                catch e
                    # a write to a connection its peer has closed
                    e isa Base.IOError || rethrow()
                    Threads.atomic_add!(whole_closed, 1)
                end
            end
            try
                fetching = @async try
                    MarketTickStreamer._fetch_range(
                        "http://127.0.0.1:$whole_port/x",
                        Int64(0),
                        Int64(99_999),
                        MarketTickStreamer.RestPolicy(30, 1, 2),
                        Inf,
                    )
                    :returned
                catch e
                    e
                end
                @test timedwait(() -> istaskdone(fetching), 10.0) === :ok
                r = istaskdone(fetching) ? fetch(fetching) : nothing
                @test r isa VendorError && occursin("with status 200", r.msg)
                @test whole_hits[] == 1
                @test timedwait(() -> whole_whole[] + whole_closed[] == 1, 10.0) === :ok
                @test whole_closed[] == 1 && whole_whole[] == 0
                @test whole_sent[] <= 400_000
            finally
                close(whole_server)
            end
            # The same for a 206 that starts elsewhere, on several connections and
            # on one.
            off_port = freeport(9035)
            off_hits = Threads.Atomic{Int}(0)
            off_sent = Threads.Atomic{Int}(0)
            off_whole = Threads.Atomic{Int}(0)
            off_closed = Threads.Atomic{Int}(0)
            off_server = HTTP.serve!(
                "127.0.0.1",
                off_port;
                stream = true,
                verbose = false,
            ) do http::HTTP.Stream
                Threads.atomic_add!(off_hits, 1)
                HTTP.setstatus(http, 206)
                HTTP.setheader(http, "Content-Range" => "bytes 5-4000004/4000005")
                HTTP.setheader(http, "Content-Length" => "4000000")
                HTTP.startwrite(http)
                try
                    for _ in 1:1000
                        write(http, zeros(UInt8, 4000))
                        Threads.atomic_add!(off_sent, 4000)
                        sleep(0.02)
                    end
                    Threads.atomic_add!(off_whole, 1)
                catch e
                    # a write to a connection its peer has closed
                    e isa Base.IOError || rethrow()
                    Threads.atomic_add!(off_closed, 1)
                end
            end
            try
                fetching = @async try
                    MarketTickStreamer._fetch_range(
                        "http://127.0.0.1:$off_port/x",
                        Int64(0),
                        Int64(99_999),
                        MarketTickStreamer.RestPolicy(30, 1, 2),
                        Inf,
                    )
                    :returned
                catch e
                    e
                end
                @test timedwait(() -> istaskdone(fetching), 10.0) === :ok
                r = istaskdone(fetching) ? fetch(fetching) : nothing
                @test r isa VendorError && occursin("refusing to splice", r.msg)
                @test off_hits[] == 1
                @test timedwait(() -> off_whole[] + off_closed[] == 1, 10.0) === :ok
                @test off_closed[] == 1 && off_whole[] == 0
                @test off_sent[] <= 400_000
                off_hits[] = 0
                off_sent[] = 0
                off_whole[] = 0
                off_closed[] = 0
                downloading = @async try
                    MarketTickStreamer._download_resumable(
                        "http://127.0.0.1:$off_port/x",
                        joinpath(dir, "off.bin"),
                        MarketTickStreamer.RestPolicy(30, 1, 2),
                    )
                    :returned
                catch e
                    e
                end
                @test timedwait(() -> istaskdone(downloading), 10.0) === :ok
                r = istaskdone(downloading) ? fetch(downloading) : nothing
                @test r isa VendorError && occursin("refusing to splice", r.msg)
                @test off_hits[] == 1
                @test timedwait(() -> off_whole[] + off_closed[] == 1, 10.0) === :ok
                @test off_closed[] == 1 && off_whole[] == 0
                @test off_sent[] <= 400_000
                @test !isfile(joinpath(dir, "off.bin")) &&
                      !isfile(joinpath(dir, "off.bin.partial"))
            finally
                close(off_server)
            end
            # A host that serves the first chunk and then answers 404 fails to
            # deliver the file; the download throws and keeps what it has, where it
            # used to delete the partial file and report the file as absent.
            gone_port = freeport(9037)
            gone_hits = Threads.Atomic{Int}(0)
            gone_server = HTTP.serve!("127.0.0.1", gone_port; verbose = false) do _
                k = Threads.atomic_add!(gone_hits, 1) + 1
                k == 1 && return HTTP.Response(
                    206,
                    ["Content-Range" => "bytes 0-99999/400000"],
                    payload[1:100_000],
                )
                HTTP.Response(404, "Not Found")
            end
            try
                gone_path = joinpath(dir, "gone.bin")
                err = try
                    MarketTickStreamer._download_resumable(
                        "http://127.0.0.1:$gone_port/x",
                        gone_path,
                        MarketTickStreamer.RestPolicy(30, 1, 2);
                        chunk_bytes = 100_000,
                    )
                    nothing
                catch e
                    e
                end
                @test err isa VendorError && occursin("404", err.msg)
                @test gone_hits[] == 2
                @test read(gone_path * ".partial") == payload[1:100_000]
                @test !isfile(gone_path)
            finally
                close(gone_server)
            end
            # The first try is answered 206 and its connection is cut after 1000
            # bytes; the retry is answered 404. What the head of the first try said
            # stands although its body failed: the download throws and keeps the
            # 1000 bytes.
            regone_port = freeport(9039)
            regone_hits = Threads.Atomic{Int}(0)
            regone_server = HTTP.serve!(
                "127.0.0.1",
                regone_port;
                stream = true,
                verbose = false,
            ) do http::HTTP.Stream
                k = Threads.atomic_add!(regone_hits, 1) + 1
                if k == 1
                    HTTP.setstatus(http, 206)
                    HTTP.setheader(http, "Content-Range" => "bytes 0-99999/400000")
                    HTTP.setheader(http, "Content-Length" => "100000")
                    HTTP.startwrite(http)
                    write(http, payload[1:1000])
                    close(http.stream)
                else
                    HTTP.setstatus(http, 404)
                    HTTP.startwrite(http)
                    write(http, "Not Found")
                end
            end
            try
                regone_path = joinpath(dir, "regone.bin")
                err = try
                    MarketTickStreamer._download_resumable(
                        "http://127.0.0.1:$regone_port/x",
                        regone_path,
                        MarketTickStreamer.RestPolicy(30, 1, 2);
                        chunk_bytes = 100_000,
                    )
                    nothing
                catch e
                    e
                end
                @test err isa VendorError && occursin("404", err.msg)
                @test regone_hits[] == 2
                @test read(regone_path * ".partial") == payload[1:1000]
                @test !isfile(regone_path)
            finally
                close(regone_server)
            end
            if ispath("/dev/null")
                # After the first chunk the host replaces the partial file by a link
                # to the null device, which takes every write and keeps none: the
                # chunks of the parallel pass are appended without error and the file
                # has not grown. The download refuses to go on, where it would ask
                # for the same bytes without end.
                null_port = freeport(9043)
                null_path = joinpath(dir, "null.bin")
                null_partial = null_path * ".partial"
                null_swapped = Threads.Atomic{Bool}(false)
                null_lock = ReentrantLock()
                null_server = HTTP.serve!("127.0.0.1", null_port; verbose = false) do req
                    lo, hi = split(split(HTTP.header(req, "Range", ""), '=')[2], '-')
                    from = parse(Int, lo)
                    to = min(parse(Int, hi), 399_999)
                    # Once, when the parallel pass asks for its first chunk. Every
                    # request of that pass takes the lock before it is answered, so
                    # that no chunk is appended between the two steps of the swap.
                    if from >= 100_000
                        lock(null_lock) do
                            if !null_swapped[]
                                rm(null_partial)
                                symlink("/dev/null", null_partial)
                                null_swapped[] = true
                            end
                        end
                    end
                    HTTP.Response(
                        206,
                        ["Content-Range" => "bytes $from-$to/400000"],
                        payload[(from+1):(to+1)],
                    )
                end
                try
                    nulling = @async try
                        MarketTickStreamer._download_resumable(
                            "http://127.0.0.1:$null_port/x",
                            null_path,
                            MarketTickStreamer.RestPolicy(
                                30,
                                1,
                                0;
                                download_connections = 2,
                            );
                            chunk_bytes = 100_000,
                        )
                        :returned
                    catch e
                        e
                    end
                    @test timedwait(() -> istaskdone(nulling), 10.0) === :ok
                    r = istaskdone(nulling) ? fetch(nulling) : nothing
                    @test r isa VendorError && occursin("no progress", r.msg)
                    @test null_swapped[]
                    @test !isfile(null_path)
                finally
                    close(null_server)
                    rm(null_partial; force = true)
                end
            end
            # The same on several connections: once the first chunk has named the
            # length, the connections of the parallel pass are answered 404. The
            # download throws and the first chunk stays.
            pgone_port = freeport(9045)
            pgone_hits = Threads.Atomic{Int}(0)
            pgone_server = HTTP.serve!("127.0.0.1", pgone_port; verbose = false) do _
                k = Threads.atomic_add!(pgone_hits, 1) + 1
                k == 1 && return HTTP.Response(
                    206,
                    ["Content-Range" => "bytes 0-99999/400000"],
                    payload[1:100_000],
                )
                HTTP.Response(404, "Not Found")
            end
            try
                pgone_path = joinpath(dir, "pgone.bin")
                pgone = @async try
                    MarketTickStreamer._download_resumable(
                        "http://127.0.0.1:$pgone_port/x",
                        pgone_path,
                        MarketTickStreamer.RestPolicy(30, 1, 0; download_connections = 2);
                        chunk_bytes = 100_000,
                    )
                    :returned
                catch e
                    e
                end
                @test timedwait(() -> istaskdone(pgone), 20.0) === :ok
                r = istaskdone(pgone) ? fetch(pgone) : nothing
                @test r isa VendorError && occursin("status 404", r.msg)
                @test read(pgone_path * ".partial") == payload[1:100_000]
                @test !isfile(pgone_path)
            finally
                close(pgone_server)
            end
            # What a response's head said of the file stands when its body's
            # connection fails after the last byte: the retry is answered 416, and
            # the headers returned are those of the 206.
            head_port = freeport(9025)
            head_hits = Threads.Atomic{Int}(0)
            head_server = HTTP.serve!(
                "127.0.0.1",
                head_port;
                stream = true,
                verbose = false,
            ) do http::HTTP.Stream
                if Threads.atomic_add!(head_hits, 1) == 0
                    HTTP.setstatus(http, 206)
                    HTTP.setheader(http, "Content-Range" => "bytes 0-999/1000")
                    HTTP.setheader(http, "X-Sum" => "abc")
                    HTTP.startwrite(http)
                    write(http, payload[1:1000])
                    close(http.stream)
                    return nothing
                end
                HTTP.setstatus(http, 416)
                HTTP.startwrite(http)
                return nothing
            end
            try
                hp = joinpath(dir, "head.bin")
                r = MarketTickStreamer._download_resumable(
                    "http://127.0.0.1:$head_port/x",
                    hp,
                    MarketTickStreamer.RestPolicy(10, 5, 2),
                )
                @test r.found && read(hp) == payload[1:1000] && head_hits[] == 2
                @test any(
                    h -> lowercase(h.first) == "x-sum" && h.second == "abc",
                    r.headers,
                )
            finally
                close(head_server)
            end
            # A connection's own failure stops the others before the caller has
            # read it. The caller is held inside `progress` after the first
            # chunk; one connection is then refused (400), and the requests of
            # the other two are answered 503 while the caller is still held.
            # Neither announces a retry or asks again.
            cfail_port = freeport(9027)
            cfail_hits = Threads.Atomic{Int}(0)
            cfail_refused = Threads.Atomic{Bool}(false)
            cfail_answer = Base.Event()
            cfail_entered = Base.Event()
            cfail_hold = Base.Event()
            cfail_log = Test.TestLogger()
            cfail_server = HTTP.serve!("127.0.0.1", cfail_port; verbose = false) do req
                Threads.atomic_add!(cfail_hits, 1)
                r = HTTP.header(req, "Range")
                r == "bytes=0-999" && return HTTP.Response(
                    206,
                    ["Content-Range" => "bytes 0-999/4000", "Content-Length" => "1000"],
                    zeros(UInt8, 1000),
                )
                if r == "bytes=1000-1999"
                    timedwait(() -> cfail_hits[] >= 4, 30.0)
                    wait(cfail_entered)
                    cfail_refused[] = true
                    return HTTP.Response(400)
                end
                wait(cfail_answer)
                HTTP.Response(503)
            end
            try
                caller = Base.CoreLogging.with_logger(cfail_log) do
                    @async MarketTickStreamer._download_parallel!(
                        "http://127.0.0.1:$cfail_port/x",
                        joinpath(dir, "cfail.bin.partial"),
                        Int64(0),
                        Int64(4000),
                        MarketTickStreamer.RestPolicy(30, 1, 1; download_connections = 3),
                        Int64(1000);
                        progress = _ -> (notify(cfail_entered); wait(cfail_hold)),
                    )
                end
                @test timedwait(() -> cfail_refused[], 30.0) === :ok
                sleep(0.5)                  # the refusal has reached its connection
                @test cfail_hits[] == 4
                @test !istaskdone(caller)
                notify(cfail_answer)
                sleep(2.5)                  # past the first backoff, 1.5 s at most
                @test cfail_hits[] == 4
                @test !any(r -> occursin("retrying", string(r.message)), cfail_log.logs)
                notify(cfail_hold)
                @test timedwait(() -> istaskdone(caller), 10.0) === :ok
                @test caller.exception isa VendorError &&
                      occursin("with status 400", caller.exception.msg)
            finally
                notify(cfail_entered)
                notify(cfail_answer)
                notify(cfail_hold)
                close(cfail_server)
            end
            # No connection asks for a chunk more than `2n` chunks ahead of the
            # file, and the file's progress lets it go on. Two connections, twelve
            # chunks, the caller held inside `progress` after the first append:
            # chunks 1 to 5 are asked for and no other, however long the caller
            # is held. Released, the transfer completes with every chunk asked
            # for once.
            win_port = freeport(9047)
            win_bytes = UInt8[(7i) % 251 for i in 0:11_999]
            win_starts = Int[]
            win_lock = ReentrantLock()
            win_hold = Base.Event()
            win_server = HTTP.serve!("127.0.0.1", win_port; verbose = false) do req
                m = match(r"bytes=(\d+)-(\d+)", HTTP.header(req, "Range"))
                a, b = parse(Int, m[1]), parse(Int, m[2])
                lock(() -> push!(win_starts, a), win_lock)
                return HTTP.Response(
                    206,
                    [
                        "Content-Range" => "bytes $a-$b/12000",
                        "Content-Length" => string(b - a + 1),
                    ],
                    win_bytes[(a+1):(b+1)],
                )
            end
            win_tmp = joinpath(dir, "window.bin.partial")
            asked = () -> lock(() -> sort(win_starts), win_lock)
            win_caller = @async MarketTickStreamer._download_parallel!(
                "http://127.0.0.1:$win_port/x",
                win_tmp,
                Int64(0),
                Int64(12_000),
                MarketTickStreamer.RestPolicy(30, 1, 0; download_connections = 2),
                Int64(1000);
                progress = _ -> wait(win_hold),
            )
            try
                @test timedwait(() -> length(asked()) >= 5, 30.0) === :ok
                sleep(0.5)                  # fifty looks of a connection waiting for the file
                @test asked() == [0, 1000, 2000, 3000, 4000]
                @test !istaskdone(win_caller)
                notify(win_hold)
                @test timedwait(() -> istaskdone(win_caller), 30.0) === :ok
                @test !istaskfailed(win_caller)
                @test asked() == collect(0:1000:11_000)
                @test isfile(win_tmp) && read(win_tmp) == win_bytes
            finally
                notify(win_hold)
                # A transfer that does not end is ended here with an interrupt:
                # its caller and its connections would otherwise go on looking
                # for chunks until the process exits.
                timedwait(() -> istaskdone(win_caller), 5.0) === :ok ||
                    schedule(win_caller, InterruptException(); error = true)
                close(win_server)
            end
            # The transfer has ended, whichever way.
            @test timedwait(() -> istaskdone(win_caller), 10.0) === :ok
            # a connection that fails for good ends the transfer; what was
            # appended is a prefix of the file, whole chunks only
            pf = joinpath(dir, "failing.bin")
            failing = bounded(30.0) do
                MarketTickStreamer._download_resumable(
                    "http://127.0.0.1:$port/f/failing.gz",
                    pf,
                    par;
                    chunk_bytes = 1 << 20,
                )
            end
            @test failing.ended && failing.value isa VendorError
            kept = read(pf * ".partial")
            @test length(kept) in (1 << 20, 2 << 20) &&
                  kept == payload[1:length(kept)] &&
                  !isfile(pf)
            # a connection that breaks mid-chunk resumes from its last byte
            dropped = Ref(false)
            drop_ranges = String[]
            drop_port = freeport(8991)
            drop_server = HTTP.serve!(
                "127.0.0.1",
                drop_port;
                stream = true,
                verbose = false,
            ) do http::HTTP.Stream
                r = HTTP.header(http.message, "Range", "")
                lock(() -> push!(drop_ranges, r), ranges_lock)
                lo, hi = split(split(r, '=')[2], '-')
                from, to = parse(Int, lo), min(parse(Int, hi), length(payload) - 1)
                body = payload[(from+1):(to+1)]
                HTTP.setstatus(http, 206)
                HTTP.setheader(
                    http,
                    "Content-Range" => "bytes $from-$to/$(length(payload))",
                )
                HTTP.setheader(http, "Content-Length" => string(length(body)))
                HTTP.startwrite(http)
                if from == 2 << 20 && !dropped[]
                    dropped[] = true
                    write(http, body[1:(length(body)÷2)])
                    close(http.stream)
                else
                    write(http, body)
                end
            end
            try
                pd = joinpath(dir, "dropped.bin")
                @test MarketTickStreamer._download_resumable(
                    "http://127.0.0.1:$drop_port/f/dropped.gz",
                    pd,
                    MarketTickStreamer.RestPolicy(10, 5, 2; download_connections = 3);
                    chunk_bytes = 1 << 20,
                ).found && read(pd) == payload
                @test dropped[] && "bytes=2621440-3145727" in drop_ranges
            finally
                close(drop_server)
            end
            # A connection that breaks after a chunk's last byte (a chunked answer
            # without its end): the retry has nothing left to ask for, and no
            # second request goes out.
            tail_hits = Threads.Atomic{Int}(0)
            tail_port = freeport(8995)
            tail_server = HTTP.serve!(
                "127.0.0.1",
                tail_port;
                stream = true,
                verbose = false,
            ) do http::HTTP.Stream
                Threads.atomic_add!(tail_hits, 1)
                lo, hi =
                    split(split(HTTP.header(http.message, "Range", ""), '=')[2], '-')
                from, to = parse(Int, lo), parse(Int, hi)
                HTTP.setstatus(http, 206)
                HTTP.setheader(
                    http,
                    "Content-Range" => "bytes $from-$to/$(length(payload))",
                )
                HTTP.startwrite(http)
                write(http, payload[(from+1):(to+1)])
                close(http.stream)
            end
            try
                chunk = MarketTickStreamer._fetch_range(
                    "http://127.0.0.1:$tail_port/f/tail.gz",
                    Int64(0),
                    Int64(999),
                    MarketTickStreamer.RestPolicy(10, 5, 2),
                    Inf,
                )
                @test chunk == payload[1:1000] && tail_hits[] == 1
            finally
                close(tail_server)
            end
            # A 404 whose connection breaks before the answer ends is retried,
            # and the retry's answer decides: the file is there after all.
            flaky_hits = Threads.Atomic{Int}(0)
            flaky_port = freeport(8997)
            flaky_server = HTTP.serve!(
                "127.0.0.1",
                flaky_port;
                stream = true,
                verbose = false,
            ) do http::HTTP.Stream
                if Threads.atomic_add!(flaky_hits, 1) == 0
                    HTTP.setstatus(http, 404)
                    HTTP.startwrite(http)
                    write(http, "not yet")
                    close(http.stream)
                    return nothing
                end
                lo, hi =
                    split(split(HTTP.header(http.message, "Range", ""), '=')[2], '-')
                from, to = parse(Int, lo), min(parse(Int, hi), length(payload) - 1)
                if from >= length(payload)
                    HTTP.setstatus(http, 416)
                    HTTP.startwrite(http)
                    return nothing
                end
                body = payload[(from+1):(to+1)]
                HTTP.setstatus(http, 206)
                HTTP.setheader(
                    http,
                    "Content-Range" => "bytes $from-$to/$(length(payload))",
                )
                HTTP.setheader(http, "Content-Length" => string(length(body)))
                HTTP.startwrite(http)
                write(http, body)
                return nothing
            end
            try
                pf2 = joinpath(dir, "flaky.bin")
                r = MarketTickStreamer._download_resumable(
                    "http://127.0.0.1:$flaky_port/f/flaky.gz",
                    pf2,
                    MarketTickStreamer.RestPolicy(10, 5, 2);
                    chunk_bytes = 1 << 20,
                )
                @test r.found && read(pf2) == payload
            finally
                close(flaky_server)
            end
            # Likewise a 416 on a broken connection: read whole, it would say the
            # file is complete; the retry's 206 decides.
            broken_hits = Threads.Atomic{Int}(0)
            broken_port = freeport(8999)
            broken_server = HTTP.serve!(
                "127.0.0.1",
                broken_port;
                stream = true,
                verbose = false,
            ) do http::HTTP.Stream
                if Threads.atomic_add!(broken_hits, 1) == 0
                    HTTP.setstatus(http, 416)
                    HTTP.startwrite(http)
                    write(http, "not yet")
                    close(http.stream)
                    return nothing
                end
                asked = HTTP.header(http.message, "Range", "")
                if isempty(asked)              # not a range request: answered, not thrown
                    HTTP.setstatus(http, 400)
                    HTTP.startwrite(http)
                    return nothing
                end
                lo, hi = split(split(asked, '=')[2], '-')
                from, to = parse(Int, lo), min(parse(Int, hi), length(payload) - 1)
                if from >= length(payload)
                    HTTP.setstatus(http, 416)
                    HTTP.startwrite(http)
                    return nothing
                end
                body = payload[(from+1):(to+1)]
                HTTP.setstatus(http, 206)
                HTTP.setheader(
                    http,
                    "Content-Range" => "bytes $from-$to/$(length(payload))",
                )
                HTTP.setheader(http, "Content-Length" => string(length(body)))
                HTTP.startwrite(http)
                write(http, body)
                return nothing
            end
            try
                pb = joinpath(dir, "broken416.bin")
                r = MarketTickStreamer._download_resumable(
                    "http://127.0.0.1:$broken_port/f/broken416.gz",
                    pb,
                    MarketTickStreamer.RestPolicy(10, 5, 2);
                    chunk_bytes = 1 << 20,
                )
                @test r.found && read(pb) == payload
            finally
                close(broken_server)
            end
            slow = MarketTickStreamer.RestPolicy(10, 5, 1; max_download_rate = 10_000)
            # 8 MiB at the 10 kB/s cap is 838.9 s: 10 + ceil(1.25 × 838.9)
            @test MarketTickStreamer._chunk_timeout(slow, 8 << 20) == 10 + 1049
            @test MarketTickStreamer._crc32c_from_headers([
                "X-Goog-Hash" => "crc32c=$crc_b64,md5=AAAA",
            ]) == crc
            @test MarketTickStreamer._crc32c_from_headers(["Content-Type" => "x"]) ===
                  nothing
        end
    finally
        close(server)
    end
end

@testset "import: a vendor day through sink, compaction and sidecar" begin
    msg = ITCHBytes.msg
    E = ITCHBytes.E
    R(loc, stock) = ITCHBytes.R(loc, stock, 'Q', 100)
    A(loc, ts, ref, sh, px) = ITCHBytes.A(loc, ts, ref, 'S', sh, "", px)
    T0 = 34_200_000_000_000
    stream = vcat(
        msg('S', 0, 0, [UInt8('O')]),
        R(1, "AAPL"),
        R(2, "MSFT"),
        A(1, T0, 1, 1000, 2_900_000),
        A(2, T0, 2, 1000, 1_600_000),
        [E(1, T0 + k, 1, 100, 100 + k) for k in 1:3]...,
        [E(2, T0 + k, 2, 100, 200 + k) for k in 1:2]...,
        msg('S', 0, 0, [UInt8('C')]),
    )
    mktempdir() do dir
        file = joinpath(dir, "12302019.NASDAQ_ITCH50.gz")
        open(GzipCompressorStream, file, "w") do io
            write(io, stream)
        end
        p = joinpath(dir, "c.toml")
        write(
            p,
            "[stream]\nsymbols = [\"AAPL\", \"MSFT\"]\n[storage]\ndata_dir = \"data\"\nprocessed_format = \"csv\"\n[logging]\nlog_to_file = false\n",
        )
        cfg = load_config(p)
        files = run_import(cfg, file; format = :itch50)
        @test length(files) == 2
        @test sort(basename.(dirname.(files))) == ["AAPL", "MSFT"]
        @test all(endswith("2019-12-30.csv"), files)
        @test length(collect(replay_source(files; pace = :max))) == 5
        metas = filter(endswith(".meta.toml"), readdir(cfg.raw_dir; join = true))
        @test length(metas) == 1
        meta = TOML.parsefile(only(metas))
        @test startswith(meta["session"]["id"], "import_itch50_")
        @test meta["session"]["status"] == "completed"
        @test meta["session"]["ticks"] == 5 && meta["session"]["ticks_processed"] == 5
        src = meta["session"]["source"]
        @test src["file"] == basename(file) && src["format"] == "itch50"
        @test src["bytes"] == filesize(file) && length(src["sha256"]) == 64
        @test src["messages"] == 11 && src["prints"] == 5 && src["truncated"] == false
        # The same day without its End of Messages event, in a tree of its
        # own: imported, and marked incomplete; a recompaction of its raw
        # parts keeps the marker; the whole file needs `replace`, as for any
        # day in the tree, and clears the marker.
        cut_file = joinpath(dir, "cut", "12302019.NASDAQ_ITCH50.gz")
        mkpath(dirname(cut_file))
        open(GzipCompressorStream, cut_file, "w") do io
            write(io, stream[1:(end-14)])           # the last message is S('C')
        end
        pc = joinpath(dirname(cut_file), "c.toml")
        write(
            pc,
            "[stream]\nsymbols = [\"AAPL\", \"MSFT\"]\n[storage]\ndata_dir = \"data\"\nprocessed_format = \"csv\"\n[logging]\nlog_to_file = false\n",
        )
        cfg_cut = load_config(pc)
        cut_files = run_import(cfg_cut, cut_file; format = :itch50)
        @test all(endswith("2019-12-30.csv"), cut_files) && length(cut_files) == 2
        aapl = joinpath(cfg_cut.processed_dir, "AAPL")
        @test isfile(joinpath(aapl, "2019-12-30.csv.incomplete.toml"))
        @test length(processed_files(cfg_cut.processed_dir, "AAPL")) == 1
        @test isempty(processed_files(cfg_cut.processed_dir, "AAPL"; complete = true))
        compact_raw(
            cfg_cut,
            filter(endswith(".jsonl"), readdir(cfg_cut.raw_dir; join = true)),
        )
        @test isfile(joinpath(aapl, "2019-12-30.csv.incomplete.toml"))
        whole = joinpath(dirname(cut_file), "whole", "12302019.NASDAQ_ITCH50.gz")
        mkpath(dirname(whole))
        cp(file, whole)
        @test_throws ArgumentError run_import(cfg_cut, whole; format = :itch50)
        run_import(cfg_cut, whole; format = :itch50, replace = true)
        @test !isfile(joinpath(aapl, "2019-12-30.csv.incomplete.toml"))
        @test length(processed_files(cfg_cut.processed_dir, "AAPL"; complete = true)) == 1
        @test length(meta["session"]["raw_files"]) == 1
        # a second import of one symbol without the raw copy: processed again
        # (safesave keeps the first), raw parts gone, the sidecar lists none.
        # the day exists: refused unless the displacement is explicit
        @test_throws ArgumentError run_import(
            cfg,
            file;
            format = :itch50,
            symbols = ["AAPL"],
        )
        # The readers select symbols case-insensitively, so the collision
        # check does as well.
        @test_throws ArgumentError run_import(
            cfg,
            file;
            format = :itch50,
            symbols = ["aapl"],
        )
        # Arguments are checked before the session exists: nothing is left behind.
        raw_before = readdir(cfg.raw_dir)
        @test_throws "broken must be" run_import(
            cfg,
            file;
            format = :itch50,
            broken = :discard,
        )
        @test_throws "tape must be" run_import(cfg, file; format = :iex, tape = 1)
        @test readdir(cfg.raw_dir) == raw_before
        # An import files prints on the New York calendar and refuses another one.
        utc_dir = joinpath(dir, "utc")
        mkpath(utc_dir)
        cfg_utc = load_config(mock_binance_config_toml(utc_dir; ws_port = 1, rest_port = 1))
        @test_throws ArgumentError run_import(cfg_utc, file; format = :itch50)
        files2 = run_import(
            cfg,
            file;
            format = :itch50,
            symbols = ["AAPL"],
            keep_raw = false,
            replace = true,
        )
        @test length(files2) == 1
        raws = filter(endswith(".jsonl"), readdir(cfg.raw_dir; join = true))
        @test length(raws) == 1                       # the first session's part only
        metas = filter(endswith(".meta.toml"), readdir(cfg.raw_dir; join = true))
        @test length(metas) == 2
        @test_throws ArgumentError run_import(cfg, file; format = :csv)
        # an IEX file whose name carries no date needs `date`
        anon = joinpath(dir, "capture.pcap.gz")
        write(anon, zeros(UInt8, 16))
        @test_throws ArgumentError run_import(cfg, anon; format = :iex)
        @test iex_hist_date("20200102_IEXTP1_TOPS1.6.pcap.gz") == Date(2020, 1, 2)
        @test_throws ArgumentError iex_hist_date("capture.pcap.gz")
        @test_throws ArgumentError run_import(
            cfg,
            joinpath(dir, "missing.gz");
            format = :iex,
        )
    end
end

@testset "an interrupt reaches a caller without an interactive thread past another waiting task" begin
    # Julia throws an interrupt in the task that last waited on its first
    # thread. Under `--threads=1` every task of a call waits there, and so does
    # the refresh timer of a session's lock: once it had waited after the
    # caller, with the request's own tasks parked on a silent host, the first
    # Ctrl-C ended the timer and the call went on. A child process makes one
    # call against a host that does not answer further; a task beside it waits
    # when told to, the caller having begun its wait before; a second later the
    # child is sent the signal. The caller waits anew every few milliseconds
    # and is the task the signal finds.
    # The caller's wait ends with the task, however the task ended, and throws
    # nothing of its own; a pause in pieces lasts as long as asked.
    wait_often, sleep_often =
        MarketTickStreamer._wait_often, MarketTickStreamer._sleep_often
    quick = Threads.@spawn 7
    @test wait_often(quick) === nothing && fetch(quick) == 7
    failing = Threads.@spawn error("failed on purpose")
    @test wait_often(failing) === nothing && istaskfailed(failing)
    slow = Threads.@spawn sleep(0.3)
    t = @elapsed wait_often(slow)
    @test 0.25 < t < 2.0
    t = @elapsed sleep_often(0.35)
    @test 0.35 <= t < 2.0
    @test (@elapsed sleep_often(0)) < 0.2
    # A delay that `sleep` refuses is refused. The infinite one is tried in a
    # task and given two seconds: accepted, it would be slept without end.
    @test_throws ArgumentError sleep_often(-1)
    @test_throws ArgumentError sleep_often(NaN)
    endless = Threads.@spawn sleep_often(Inf)
    @test timedwait(() -> istaskdone(endless), 2.0) === :ok
    @test istaskfailed(endless) && endless.exception isa ArgumentError
    # A task that has ended is seen at the first look, before any pause: the
    # shortest of twenty waits takes less than a millisecond, where the
    # shortest pause takes two.
    ended = Threads.@spawn nothing
    wait(ended)
    @test minimum(@elapsed(wait_often(ended)) for _ in 1:20) < 0.001
    # The pause before a look: a twentieth of the time waited, from a
    # millisecond up to the longest one.
    pause = MarketTickStreamer._look_pause
    @test pause(0) == 0.001 && pause(19_000_000) == 0.001
    @test pause(40_000_000) ≈ 0.002 && pause(100_000_000) ≈ 0.005
    @test pause(200_000_000) == 0.01 && pause(3_600_000_000_000) == 0.01
    @test pause(typemax(UInt64)) == 0.01
    @test MarketTickStreamer.CALLER_POLL_S == 0.01
    if Sys.isunix()
        child = joinpath(@__DIR__, "last_waiter_child.jl")
        port = freeport(9061)
        hold = Base.Event()
        hits = Dict(m => Threads.Atomic{Int}(0) for m in ("download", "request", "backoff"))
        server = HTTP.serve!("127.0.0.1", port; stream = true, verbose = false) do http
            mode = String(strip(http.message.target, '/'))
            if mode == "download"
                HTTP.setstatus(http, 206)
                HTTP.setheader(http, "Content-Range" => "bytes 0-8388607/40000000")
                HTTP.setheader(http, "Content-Length" => "8388608")
                HTTP.startwrite(http)
                write(http, zeros(UInt8, 1000))
                Threads.atomic_add!(hits[mode], 1)
                wait(hold)                       # silent, the connection open
            elseif mode == "request"
                Threads.atomic_add!(hits[mode], 1)
                wait(hold)                       # no answer
            else
                HTTP.setstatus(http, 503)
                # The longest pause a server is granted: it outlasts the test,
                # whose three children are signalled one after another.
                HTTP.setheader(http, "Retry-After" => "600")
                HTTP.setheader(http, "Content-Length" => "0")
                HTTP.startwrite(http)
                Threads.atomic_add!(hits[mode], 1)
            end
            return nothing
        end
        mktempdir() do root
            runs = Dict{String,Any}()
            try
                for mode in ("download", "request", "backoff")
                    dir = joinpath(root, mode)
                    mkpath(dir)
                    out_path, err_path =
                        joinpath(dir, "child.out"), joinpath(dir, "child.err")
                    touch(out_path)
                    poke = Pipe()
                    cmd = `$(Base.julia_cmd()) --startup-file=no --threads=1
                           --project=$(Base.active_project()) $child $mode
                           http://127.0.0.1:$port/$mode $dir`
                    process = run(
                        pipeline(cmd; stdin = poke, stdout = out_path, stderr = err_path);
                        wait = false,
                    )
                    close(poke.out)
                    runs[mode] = (; process, poke, out_path)
                end
                said(mode, text) = occursin(text, read(runs[mode].out_path, String))
                for mode in ("download", "request", "backoff")
                    r = runs[mode]
                    # The call is under way: its request has reached the host,
                    # and its caller waits.
                    @test timedwait(() -> said(mode, "READY"), 300.0) === :ok
                    @test timedwait(() -> hits[mode][] >= 1, 120.0) === :ok
                    # Two seconds for the child to take what the host has sent
                    # and for every task of the call to wait: with less, a
                    # child still compiling could let another task of the call
                    # take the signal, and the test would pass whatever the
                    # caller does.
                    sleep(2.0)
                    # The other task waits now, after the caller did.
                    println(r.poke.in, "wait")
                    flush(r.poke.in)
                    @test timedwait(() -> said(mode, "POKED"), 30.0) === :ok
                    sleep(1.0)
                    kill(r.process, Base.SIGINT)
                    @test timedwait(() -> said(mode, "ENDED"), 10.0) === :ok
                    @test said(mode, "ENDED InterruptException")
                end
            finally
                notify(hold)
                for r in values(runs)
                    process_exited(r.process) || kill(r.process, Base.SIGKILL)
                    close(r.poke)
                end
                close(server)
            end
        end
    else
        @test_skip "an interrupt signal sent to a child process: Unix only"
    end
end
