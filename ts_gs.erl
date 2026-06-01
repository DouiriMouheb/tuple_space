-module(ts_gs).
-behaviour(gen_server).

%% Public API
-export([new/1, out/2, in/2, in/3, rd/2, rd/3, addNode/2, removeNode/2, nodes/1]).
%% gen_server callbacks
-export([init/1, handle_call/3, handle_cast/2, handle_info/2]).

-record(state, {name, tuples = [], nodes = [], pending = []}).

%% A pending request: {Op, Pattern, From, Wrap, TimerRef}
%%   Op       = in | rd
%%   Wrap     = bare    -> reply Tuple        (in/2, rd/2)
%%            = wrapped -> reply {ok, Tuple}  (in/3, rd/3)
%%   TimerRef = none | reference()  (server-side timeout)

%% ================= Public API =================

new(Name) ->
    {ok, _Pid} = gen_server:start({local, Name}, ?MODULE, [Name], []),
    {ok, Name}.

out(TS, Tuple) ->
    gen_server:call(TS, {out, Tuple}).

in(TS, Pattern) ->
    gen_server:call(TS, {request, in, Pattern, bare, infinity}, infinity).

rd(TS, Pattern) ->
    gen_server:call(TS, {request, rd, Pattern, bare, infinity}, infinity).

in(TS, Pattern, Timeout) ->
    gen_server:call(TS, {request, in, Pattern, wrapped, Timeout}, infinity).

rd(TS, Pattern, Timeout) ->
    gen_server:call(TS, {request, rd, Pattern, wrapped, Timeout}, infinity).

addNode(TS, Node) ->
    gen_server:call(TS, {addNode, Node}, 15000).

removeNode(TS, Node) ->
    gen_server:call(TS, {removeNode, Node}).

nodes(TS) ->
    gen_server:call(TS, nodes).

%% ================= Callbacks =================

init([Name]) ->
    {ok, #state{name = Name}}.

handle_call({out, Tuple}, _From, State) ->
    [gen_server:cast({State#state.name, N}, {replicate_out, Tuple}) || N <- State#state.nodes],
    {reply, ok, add_tuple(Tuple, State)};

handle_call({request, Op, Pattern, Wrap, Timeout}, From, State) ->
    case match(Pattern, State#state.tuples) of
        {ok, Found} ->
            State2 = consume_if_in(Op, Found, State),
            {reply, wrap(Wrap, Found), State2};
        none ->
            Ref = case Timeout of
                      infinity -> none;
                      _        -> erlang:send_after(Timeout, self(), {req_timeout, From})
                  end,
            Pending = [{Op, Pattern, From, Wrap, Ref} | State#state.pending],
            {noreply, State#state{pending = Pending}}
    end;

handle_call({addNode, Node}, _From, State) ->
    case lists:member(Node, State#state.nodes) of
        true ->
            {reply, ok, State};
        false ->
            case net_adm:ping(Node) of
                pong ->
                    erlang:monitor_node(Node, true),
                    gen_server:cast({State#state.name, Node},
                                    {sync, State#state.tuples, node(), State#state.name}),
                    {reply, ok, State#state{nodes = [Node | State#state.nodes]}};
                pang ->
                    {reply, {err, node_unreachable}, State}
            end
    end;

handle_call({removeNode, Node}, _From, State) ->
    erlang:monitor_node(Node, false),
    {reply, ok, State#state{nodes = State#state.nodes -- [Node]}};

handle_call(nodes, _From, State) ->
    {reply, [node() | State#state.nodes], State}.

handle_cast({replicate_out, Tuple}, State) ->
    {noreply, add_tuple(Tuple, State)};

handle_cast({replicate_in, Tuple}, State) ->
    {noreply, State#state{tuples = delete_one(Tuple, State#state.tuples)}};

handle_cast({sync, RemoteTuples, FromNode, _Name}, State) ->
    erlang:monitor_node(FromNode, true),
    Nodes = case lists:member(FromNode, State#state.nodes) of
                true  -> State#state.nodes;
                false -> [FromNode | State#state.nodes]
            end,
    Merged = State#state.tuples ++ RemoteTuples,
    {noreply, serve_pending(State#state{tuples = Merged, nodes = Nodes})}.

handle_info({req_timeout, From}, State) ->
    case lists:keytake(From, 3, State#state.pending) of
        {value, _Entry, Rest} ->
            gen_server:reply(From, {err, timeout}),
            {noreply, State#state{pending = Rest}};
        false ->
            {noreply, State}
    end;

handle_info({nodedown, Node}, State) ->
    io:format("Node ~p went down, removing from TS~n", [Node]),
    {noreply, State#state{nodes = State#state.nodes -- [Node]}}.

%% ================= Helpers =================

wrap(bare, T)    -> T;
wrap(wrapped, T) -> {ok, T}.

consume_if_in(in, Found, State) ->
    [gen_server:cast({State#state.name, N}, {replicate_in, Found}) || N <- State#state.nodes],
    State#state{tuples = delete_one(Found, State#state.tuples)};
consume_if_in(rd, _Found, State) ->
    State.

delete_one(Tuple, List) -> List -- [Tuple].

add_tuple(Tuple, State) ->
    serve_pending(State#state{tuples = [Tuple | State#state.tuples]}).

serve_pending(State) ->
    {Tuples2, Pending2} =
        serve(lists:reverse(State#state.pending), [],
              State#state.tuples, State#state.nodes, State#state.name),
    State#state{tuples = Tuples2, pending = Pending2}.

serve([], Keep, Tuples, _Nodes, _Name) ->
    {Tuples, lists:reverse(Keep)};
serve([{Op, Pattern, From, Wrap, Ref} | Rest], Keep, Tuples, Nodes, Name) ->
    case match(Pattern, Tuples) of
        {ok, Found} ->
            cancel_timer(Ref),
            gen_server:reply(From, wrap(Wrap, Found)),
            case Op of
                in ->
                    [gen_server:cast({Name, N}, {replicate_in, Found}) || N <- Nodes],
                    serve(Rest, Keep, delete_one(Found, Tuples), Nodes, Name);
                rd ->
                    serve(Rest, Keep, Tuples, Nodes, Name)
            end;
        none ->
            serve(Rest, [{Op, Pattern, From, Wrap, Ref} | Keep], Tuples, Nodes, Name)
    end.

cancel_timer(none) -> ok;
cancel_timer(Ref)  -> erlang:cancel_timer(Ref), ok.

%% ================= Pattern matching =================

match(_Pattern, []) -> none;
match(Pattern, [Tuple | Rest]) ->
    case tuple_match(Pattern, Tuple) of
        true  -> {ok, Tuple};
        false -> match(Pattern, Rest)
    end.

tuple_match(Pattern, Tuple) when is_tuple(Pattern), is_tuple(Tuple) ->
    tuple_size(Pattern) == tuple_size(Tuple) andalso
    lists:all(fun({P, T}) -> P == '_' orelse P == T end,
              lists:zip(tuple_to_list(Pattern), tuple_to_list(Tuple)));
tuple_match(_, _) -> false.