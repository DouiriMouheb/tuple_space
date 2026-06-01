-module(bench_gs).
-export([run/0]).

run() ->
    ts_gs:new(bench),
    N = 1000,
    OutT = timed(fun(I) -> ts_gs:out(bench, {test, I}) end, N),
    RdT  = timed(fun(I) -> ts_gs:rd(bench, {test, I}) end, N),
    InT  = timed(fun(I) -> ts_gs:in(bench, {test, I}) end, N),
    io:format("OUT ~.2f us~n", [OutT]),
    io:format("RD  ~.2f us~n", [RdT]),
    io:format("IN  ~.2f us~n", [InT]),
    halt(0).

timed(Fun, N) ->
    Start = erlang:monotonic_time(microsecond),
    lists:foreach(Fun, lists:seq(1, N)),
    End = erlang:monotonic_time(microsecond),
    (End - Start) / N.