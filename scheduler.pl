% Cloud Job Scheduler -- Decision Engine
% Enhanced with: Resource Allocation Graph (RAG), A* Search,
%                Admissible Heuristic, Dependency Validation
% Features: Priority, DAG Dependencies, Preemption, Benchmarking, User Input

:- use_module(library(lists)).
:- use_module(library(apply)).

:- discontiguous job/1, cpu_req/2, mem_req/2, deadline/2, exec_time/2, priority/2, depends_on/2.
:- discontiguous vm/1, cpu_cap/2, mem_cap/2, cost/2, speed/2.

job(j1). cpu_req(j1,2). mem_req(j1,4). deadline(j1,10). exec_time(j1,8). priority(j1,high).
job(j2). cpu_req(j2,1). mem_req(j2,2). deadline(j2,5).  exec_time(j2,3). priority(j2,low).
job(j3). cpu_req(j3,3). mem_req(j3,2). deadline(j3,7).  exec_time(j3,6). priority(j3,high).
job(j4). cpu_req(j4,1). mem_req(j4,1). deadline(j4,15). exec_time(j4,4). priority(j4,low).
job(j5). cpu_req(j5,2). mem_req(j5,3). deadline(j5,12). exec_time(j5,5). priority(j5,high).

depends_on(j1, []). depends_on(j2, []). depends_on(j3, [j1]).
depends_on(j4, [j2]). depends_on(j5, [j1, j2]).

vm(v1). cpu_cap(v1,4). mem_cap(v1,8). cost(v1,5). speed(v1,1.0).
vm(v2). cpu_cap(v2,2). mem_cap(v2,4). cost(v2,3). speed(v2,1.2).
vm(v3). cpu_cap(v3,6). mem_cap(v3,8). cost(v3,8). speed(v3,1.5).

:- dynamic user_job/1.
:- dynamic user_cpu_req/2, user_mem_req/2, user_deadline/2.
:- dynamic user_exec_time/2, user_priority/2, user_depends_on/2.
:- dynamic user_vm/1.
:- dynamic user_cpu_cap/2, user_mem_cap/2, user_cost/2, user_speed/2.

% ============================================================
%  ACCESSORS
% ============================================================

all_jobs(Jobs) :-
    findall(J, job(J), Pre),
    findall(J, user_job(J), User),
    append(Pre, User, Jobs).

all_vms(VMs) :-
    findall(V, vm(V), Pre),
    findall(V, user_vm(V), User),
    append(Pre, User, VMs).

get_cpu_req(J, C)   :- ( cpu_req(J, C)   -> true ; user_cpu_req(J, C) ).
get_mem_req(J, M)   :- ( mem_req(J, M)   -> true ; user_mem_req(J, M) ).
get_deadline(J, D)  :- ( deadline(J, D)  -> true ; user_deadline(J, D) ).
get_exec_time(J, T) :- ( exec_time(J, T) -> true ; user_exec_time(J, T) ).
get_priority(J, P)  :- ( priority(J, P)  -> true ; user_priority(J, P) ).
get_depends_on(J, Deps) :- ( depends_on(J, Deps) -> true ; user_depends_on(J, Deps) ; Deps = [] ).
get_cpu_cap(V, C)   :- ( cpu_cap(V, C)   -> true ; user_cpu_cap(V, C) ).
get_mem_cap(V, M)   :- ( mem_cap(V, M)   -> true ; user_mem_cap(V, M) ).
get_cost(V, C)      :- ( cost(V, C)      -> true ; user_cost(V, C) ).
get_speed(V, S)     :- ( speed(V, S)     -> true ; user_speed(V, S) ).

% ============================================================
%  RESOURCE ALLOCATION GRAPH (RAG)
% ============================================================
% The RAG models the scheduler's knowledge state as a graph:
%   - job_node(J)           : a job vertex
%   - vm_node(V)            : a VM vertex
%   - request_edge(J, V)    : job J is requesting VM V
%   - assignment_edge(V, J) : VM V has been assigned job J
%   - capacity_edge(V,C,M)  : VM V has CPU=C, MEM=M remaining

:- dynamic rag_job_node/1.
:- dynamic rag_vm_node/1.
:- dynamic rag_request_edge/2.
:- dynamic rag_assignment_edge/2.
:- dynamic rag_capacity_edge/3.

:- dynamic dt_node/6.      % dt_node(ID, ParentID, Label, GCost, FCost, Status)
:- dynamic dt_ctr/1.
:- dynamic dt_exp_step/2.  % dt_exp_step(StepN, NodeID)
:- dynamic dt_exp_ctr/1.

build_rag :-
    retractall(rag_job_node(_)),
    retractall(rag_vm_node(_)),
    retractall(rag_request_edge(_,_)),
    retractall(rag_assignment_edge(_,_)),
    retractall(rag_capacity_edge(_,_,_)),
    all_jobs(Jobs),
    all_vms(VMs),
    maplist([J]>>(assert(rag_job_node(J))), Jobs),
    maplist([V]>>(
        assert(rag_vm_node(V)),
        get_cpu_cap(V, C), get_mem_cap(V, M),
        assert(rag_capacity_edge(V, C, M))
    ), VMs),
    % Request edges: job requests every VM it could potentially use
    forall(
        (member(J, Jobs), member(V, VMs), can_allocate(J, rag_vm_state(V))),
        assert(rag_request_edge(J, V))
    ).

% RAG state accessor — reads current capacity from RAG
rag_vm_state(V, CPU, MEM) :- rag_capacity_edge(V, CPU, MEM).

% Update RAG after an assignment: reduce capacity and add assignment edge
rag_assign(Job, VM) :-
    rag_capacity_edge(VM, CPU, MEM),
    get_cpu_req(Job, C), get_mem_req(Job, M),
    NCPU is CPU - C, NMEM is MEM - M,
    retract(rag_capacity_edge(VM, CPU, MEM)),
    assert(rag_capacity_edge(VM, NCPU, NMEM)),
    assert(rag_assignment_edge(VM, Job)).

% can_allocate using RAG capacity
can_allocate_rag(Job, VM) :-
    rag_capacity_edge(VM, CPU, MEM),
    get_cpu_req(Job, C), C =< CPU,
    get_mem_req(Job, M), M =< MEM.

print_rag :-
    nl, write('=== Resource Allocation Graph ==='), nl,
    write('  [Job Nodes]'), nl,
    forall(rag_job_node(J), format('    job_node(~w)~n', [J])),
    write('  [VM Nodes + Capacity]'), nl,
    forall(rag_capacity_edge(V,C,M), format('    vm_node(~w) cpu=~w mem=~w~n', [V,C,M])),
    write('  [Request Edges: job -> vm]'), nl,
    forall(rag_request_edge(J,V), format('    ~w --> ~w~n', [J,V])),
    write('  [Assignment Edges: vm -> job]'), nl,
    ( \+ rag_assignment_edge(_,_) ->
        write('    (none yet)'), nl
    ;
        forall(rag_assignment_edge(V,J), format('    ~w ==> ~w~n', [V,J]))
    ).

% ============================================================
%  DEPENDENCY VALIDATION
% ============================================================
% Explicit predicate-logic-based DAG validation.
% Checks that depends_on edges form a strict DAG before scheduling.

validate_dag(Jobs) :-
    ( detect_dep_cycle(Jobs, Cycle) ->
        format('[ERROR] Dependency cycle detected: ~w~n', [Cycle]),
        fail
    ;
        write('[OK] Dependency graph is a valid DAG.'), nl
    ).

detect_dep_cycle(Jobs, Cycle) :-
    member(Start, Jobs),
    dfs_dep(Start, [Start], Cycle),
    !.

dfs_dep(Job, Visited, Cycle) :-
    get_depends_on(Job, Deps),
    member(Dep, Deps),
    ( member(Dep, Visited) ->
        Cycle = [Dep | Visited]
    ;
        dfs_dep(Dep, [Dep | Visited], Cycle)
    ).

dependency_satisfied(Job, Scheduled) :-
    get_depends_on(Job, Deps),
    forall(member(D, Deps), member(D, Scheduled)).

explain_dependency(Job, Before) :-
    get_depends_on(Job, Deps),
    ( Deps = [] ->
        format('  ~w has no dependencies; can run immediately.~n', [Job])
    ;
        forall(member(D, Deps), (
            member(D, Before) ->
                format('  ~w must run before ~w [SATISFIED]~n', [D, Job])
            ;
                format('  ~w must run before ~w [PENDING]~n', [D, Job])
        ))
    ).

print_dependency_report(Jobs) :-
    nl, write('=== Dependency Validation Report ==='), nl,
    validate_dag(Jobs),
    write('  [Dependency Explanation]'), nl,
    foldl([J, Seen, [J|Seen]]>>(explain_dependency(J, Seen)), Jobs, [], _).

% ============================================================
%  ORIGINAL ALLOCATION HELPERS (kept for preemption / FCFS / RR)
% ============================================================

build_vm_states(States) :-
    all_vms(VMs),
    maplist([V, vm_state(V,C,M)]>>(get_cpu_cap(V,C), get_mem_cap(V,M)), VMs, States).

can_allocate(Job, vm_state(VM, CPU, MEM)) :-
    get_cpu_req(Job, C), C =< CPU,
    get_mem_req(Job, M), M =< MEM,
    ( vm(VM) ; user_vm(VM) ).

can_allocate(Job, rag_vm_state(VM)) :-
    rag_capacity_edge(VM, CPU, MEM),
    get_cpu_req(Job, C), C =< CPU,
    get_mem_req(Job, M), M =< MEM.

meets_deadline(Job, VM) :-
    get_exec_time(Job, T),
    get_speed(VM, S),
    Finish is T / S,
    get_deadline(Job, D),
    Finish =< D.

valid_assignment(Job, vm_state(VM, CPU, MEM)) :-
    can_allocate(Job, vm_state(VM, CPU, MEM)),
    meets_deadline(Job, VM).

valid_assignment_rag(Job, VM) :-
    can_allocate_rag(Job, VM),
    meets_deadline(Job, VM).

update_vm_state([], _, _, []).
update_vm_state([vm_state(VM,CPU,MEM)|Rest], VM, Job, [vm_state(VM,NCPU,NMEM)|Rest]) :-
    get_cpu_req(Job, C), get_mem_req(Job, M),
    NCPU is CPU - C, NMEM is MEM - M.
update_vm_state([X|Rest], VM, Job, [X|Updated]) :-
    X = vm_state(Other,_,_), Other \= VM,
    update_vm_state(Rest, VM, Job, Updated).


% ============================================================
%  TOPOLOGICAL SORT (enhanced with validation)
% ============================================================

topo_sort(AllJobs, Sorted) :- topo_visit(AllJobs, [], Sorted).

topo_visit([], Visited, Visited).
topo_visit([J|Rest], Visited, Sorted) :-
    ( member(J, Visited) -> topo_visit(Rest, Visited, Sorted)
    ;
        get_depends_on(J, Deps),
        topo_visit(Deps, Visited, V1),
        ( member(J, V1) -> topo_visit(Rest, V1, Sorted)
        ; append(V1, [J], V2), topo_visit(Rest, V2, Sorted) )
    ).

safe_topo_sort(Jobs, Sorted) :-
    ( validate_dag(Jobs) -> true ; true ),   % report but don't abort
    ( catch(topo_sort(Jobs, Sorted), _, fail) -> true ; sort_jobs(Jobs, Sorted) ).

is_high_priority(Job) :- get_priority(Job, high).

sort_jobs(Jobs, Sorted) :-
    include(is_high_priority, Jobs, High),
    exclude(is_high_priority, Jobs, Low),
    append(High, Low, Sorted).

% ============================================================
%  DECISION TREE INSTRUMENTATION
% ============================================================

dt_init :-
    retractall(dt_node(_,_,_,_,_,_)),
    retractall(dt_ctr(_)),
    retractall(dt_exp_step(_,_)),
    retractall(dt_exp_ctr(_)),
    assert(dt_ctr(0)),
    assert(dt_exp_ctr(0)).

dt_new_id(ID) :- retract(dt_ctr(N)), ID is N+1, assert(dt_ctr(ID)).

dt_record(ID, PID, Label, G, F) :- assert(dt_node(ID, PID, Label, G, F, open)).

dt_set_status(ID, S) :-
    retract(dt_node(ID, P, L, G, F, _)),
    assert(dt_node(ID, P, L, G, F, S)).

dt_mark_path(none) :- !.
dt_mark_path(ID) :-
    dt_node(ID, PID, _, _, _, _),
    dt_set_status(ID, optimal),
    dt_mark_path(PID).

% ============================================================
%  A* SEARCH
% ============================================================
% State:   astar_state(Remaining, Assigned, VMStates, GCost)
%   Remaining  = jobs not yet scheduled (in topo order)
%   Assigned   = list of (Job, VM) pairs decided so far
%   VMStates   = current vm_state list
%   GCost      = actual cost accumulated so far
%
% Heuristic h(State):
%   For each remaining job, take the minimum VM cost among VMs
%   that have enough total capacity (optimistic — ignores contention).
%   This is ADMISSIBLE: never overestimates true remaining cost.

heuristic([], 0).
heuristic([Job|Rest], H) :-
    all_vms(VMs),
    findall(C, (
        member(V, VMs),
        get_cpu_cap(V, TC), get_mem_cap(V, TM),
        get_cpu_req(Job, JC), JC =< TC,
        get_mem_req(Job, JM), JM =< TM,
        get_cost(V, C)
    ), Costs),
    ( Costs = [] -> MinC = 0 ; min_list(Costs, MinC) ),
    heuristic(Rest, HR),
    H is MinC + HR.

% Open list entry: f_cost-astar_state(...)
% We simulate a priority queue using a sorted list on f = g + h

astar_search(InitState, BestAssign, BestCost, BestNodeID) :-
    InitState = astar_state(Jobs, [], VMStates, 0),
    heuristic(Jobs, H0),
    F0 is H0,
    dt_init,
    dt_new_id(RootID),
    dt_record(RootID, none, root, 0, F0),
    astar_loop(
        [F0-astar_state(Jobs, [], VMStates, 0, RootID)],
        [], BestAssign, BestCost, BestNodeID
    ).

astar_loop([], _, [], -1, none) :-
    write('[ERROR] A* found no solution.'), nl.

astar_loop(
    [_F-astar_state([], Assigned, _, GCost, NodeID)|_],
    _, Assigned, GCost, NodeID
) :-
    dt_mark_path(NodeID), !.

astar_loop([_F-Current|Open], Closed, BestAssign, BestCost, BestNodeID) :-
    Current = astar_state(Remaining, Assigned, VMStates, GCost, NodeID),
    ( member(astar_state(Remaining, Assigned, VMStates, GCost, _), Closed) ->
        dt_set_status(NodeID, pruned),
        astar_loop(Open, Closed, BestAssign, BestCost, BestNodeID)
    ;
        dt_set_status(NodeID, expanded),
        retract(dt_exp_ctr(ES)), ES1 is ES+1, assert(dt_exp_ctr(ES1)),
        assert(dt_exp_step(ES1, NodeID)),
        expand_astar(Current, Successors),
        maplist([Succ, FVal-Succ]>>(
            Succ = astar_state(R, _, _, G, _),
            heuristic(R, H),
            FVal is G + H
        ), Successors, Weighted),
        append(Open, Weighted, OpenRaw),
        sort(OpenRaw, NewOpen),
        astar_loop(NewOpen, [Current|Closed], BestAssign, BestCost, BestNodeID)
    ).

expand_astar(astar_state([Job|Rest], Assigned, VMStates, GCost, ParentID), Successors) :-
    findall(
        astar_state(Rest, [(Job,VM)|Assigned], NewStates, NewG, ChildID),
        (
            member(vm_state(VM, CPU, MEM), VMStates),
            valid_assignment(Job, vm_state(VM, CPU, MEM)),
            update_vm_state(VMStates, VM, Job, NewStates),
            get_cost(VM, C),
            NewG is GCost + C,
            dt_new_id(ChildID),
            atomic_list_concat([Job, '->', VM], Label),
            heuristic(Rest, H),
            F is NewG + H,
            dt_record(ChildID, ParentID, Label, NewG, F)
        ),
        Successors
    ).

% Build trace from A* assignment for display
build_trace([], []).
build_trace([(Job, VM)|Rest], [Exp|Trace]) :-
    get_cost(VM, C),
    atomic_list_concat([Job, '->', VM, ' cost=', C], Exp),
    build_trace(Rest, Trace).

% ============================================================
%  DECISION TREE VISUALIZATION
% ============================================================

n_spaces(N, S) :-
    length(Codes, N), maplist(=(0' ), Codes), atom_codes(S, Codes).

center_pad(Atom, W, Result) :-
    atom_length(Atom, L),
    ( L >= W -> Result = Atom
    ;
        Rem is W - L, Left is Rem // 2, Right is Rem - Left,
        n_spaces(Left, LP), n_spaces(Right, RP),
        atomic_list_concat([LP, Atom, RP], Result)
    ).

print_branch_cols(Col, N, _) :- Col >= N, !.
print_branch_cols(Col, N, CW) :-
    Half is CW // 2,
    n_spaces(Half, SP), write(SP),
    ( N =:= 1 -> write('|')
    ; Col =:= 0 -> write('/')
    ; Col =:= N-1 -> write('\\')
    ; write('|')
    ),
    After is CW - Half - 1,
    n_spaces(After, SA), write(SA),
    Col1 is Col + 1,
    print_branch_cols(Col1, N, CW).

child_col_width(Children, CW) :-
    findall(W, (
        member(cinfo(_, Lab, G, F, _), Children),
        atom_length(Lab, NL),
        H is F - G, format(atom(GH),'g=~w,h=~w',[G,H]), atom_length(GH, GL),
        W is max(NL, GL)
    ), Ws),
    max_list(Ws, MaxW),
    CW is MaxW + 4.

print_label_row(Children, CW) :-
    maplist([cinfo(_,Lab,_,_,_)]>>(
        center_pad(Lab, CW, P), write(P)
    ), Children).

print_gh_row(Children, CW) :-
    maplist([cinfo(_,_,G,F,_)]>>(
        H is F - G,
        format(atom(GH),'g=~w,h=~w',[G,H]),
        center_pad(GH, CW, P), write(P)
    ), Children).

print_best_row(Children, MinF, CW) :-
    maplist([cinfo(_,_,_,F,_)]>>(
        ( F =:= MinF -> center_pad('^', CW, P) ; n_spaces(CW, P) ),
        write(P)
    ), Children).

print_decision_tree :-
    nl, write('=== A* Decision Tree ==='), nl,
    findall(N-ID, dt_exp_step(N, ID), Pairs),
    sort(Pairs, Sorted),
    ( Sorted = [] ->
        write('  (no expansions recorded)'), nl
    ;
        maplist([N-ID]>>(print_expansion_step(N, ID)), Sorted)
    ).

print_expansion_step(StepN, NodeID) :-
    dt_node(NodeID, _, Label, G, F, _),
    H is F - G,
    nl,
    format('  Step ~w: ~w   g=~w h=~w f=~w~n', [StepN, Label, G, H, F]),
    nl,
    findall(cinfo(CID, CLabel, CG, CF, CStatus),
            dt_node(CID, NodeID, CLabel, CG, CF, CStatus),
            Children),
    sort(Children, SortedC),
    ( SortedC = [] ->
        write('     (goal reached — schedule complete)'), nl
    ;
        findall(CF2, member(cinfo(_,_,_,CF2,_), SortedC), FCosts),
        min_list(FCosts, MinF),
        child_col_width(SortedC, CW),
        length(SortedC, N),
        write('  '), print_branch_cols(0, N, CW), nl,
        write('  '), print_label_row(SortedC, CW), nl,
        write('  '), print_gh_row(SortedC, CW), nl,
        write('  '), print_best_row(SortedC, MinF, CW), nl
    ).

status_sym(optimal,  '*').
status_sym(expanded, 'E').
status_sym(pruned,   'P').
status_sym(open,     'O').

find_best_schedule(Jobs, BestAssign, BestCost, BestTrace) :-
    build_vm_states(VMStates),
    safe_topo_sort(Jobs, Sorted),
    InitState = astar_state(Sorted, [], VMStates, 0),
    ( astar_search(InitState, RevAssign, BestCost, _NodeID) ->
        reverse(RevAssign, BestAssign),
        build_trace(BestAssign, BestTrace)
    ;
        write('[ERROR] A* found no schedule.'), nl,
        BestAssign = [], BestCost = -1, BestTrace = []
    ).



% ============================================================
%  PRINT UTILITIES
% ============================================================

print_assignments([]).
print_assignments([(J,V)|Rest]) :-
    format('  ~w -> ~w~n', [J,V]), print_assignments(Rest).

print_trace([]).
print_trace([H|T]) :-
    format('  - ~w~n', [H]), print_trace(T).

print_job_table([]).
print_job_table([J|Rest]) :-
    get_cpu_req(J,C), get_mem_req(J,M), get_deadline(J,D),
    get_exec_time(J,T), get_priority(J,P),
    format('  ~w | cpu=~w mem=~w deadline=~w exec=~w priority=~w~n', [J,C,M,D,T,P]),
    print_job_table(Rest).

print_vm_table([]).
print_vm_table([V|Rest]) :-
    get_cpu_cap(V,C), get_mem_cap(V,M), get_cost(V,Co), get_speed(V,S),
    format('  ~w | cpu=~w mem=~w cost=~w speed=~w~n', [V,C,M,Co,S]),
    print_vm_table(Rest).

% ============================================================
%  USER INPUT
% ============================================================

add_job :-
    nl, write('--- Add New Job ---'), nl,
    write('Job ID (e.g. jA): '), read(JID),
    ( job(JID) ; user_job(JID) ->
        format('[ERROR] Job ~w already exists.~n', [JID])
    ;
        write('CPU required (integer): '),    read(CPU),
        write('Memory required (integer): '), read(MEM),
        write('Deadline (integer): '),        read(DL),
        write('Exec time (integer): '),       read(ET),
        write('Priority (high/low): '),       read(PR),
        write('Dependencies as list (e.g. [j1,j2] or []): '), read(Deps),
        ( memberchk(PR, [high, low]) ->
            assert(user_job(JID)),
            assert(user_cpu_req(JID, CPU)),
            assert(user_mem_req(JID, MEM)),
            assert(user_deadline(JID, DL)),
            assert(user_exec_time(JID, ET)),
            assert(user_priority(JID, PR)),
            assert(user_depends_on(JID, Deps)),
            format('[OK] Job ~w added.~n', [JID])
        ;
            write('[ERROR] Priority must be high or low.'), nl
        )
    ).

add_vm :-
    nl, write('--- Add New VM ---'), nl,
    write('VM ID (e.g. vA): '), read(VID),
    ( vm(VID) ; user_vm(VID) ->
        format('[ERROR] VM ~w already exists.~n', [VID])
    ;
        write('CPU capacity (integer): '),  read(CPU),
        write('Memory capacity (integer): '), read(MEM),
        write('Cost per use (integer): '),  read(CO),
        write('Speed multiplier (float, e.g. 1.0): '), read(SP),
        assert(user_vm(VID)),
        assert(user_cpu_cap(VID, CPU)),
        assert(user_mem_cap(VID, MEM)),
        assert(user_cost(VID, CO)),
        assert(user_speed(VID, SP)),
        format('[OK] VM ~w added.~n', [VID])
    ).

list_all :-
    nl, write('=== Predefined Jobs ==='), nl,
    findall(J, job(J), PreJobs), print_job_table(PreJobs),
    write('=== User-defined Jobs ==='), nl,
    findall(J, user_job(J), UserJobs),
    ( UserJobs = [] -> write('  (none)'), nl ; print_job_table(UserJobs) ),
    nl,
    write('=== Predefined VMs ==='), nl,
    findall(V, vm(V), PreVMs), print_vm_table(PreVMs),
    write('=== User-defined VMs ==='), nl,
    findall(V, user_vm(V), UserVMs),
    ( UserVMs = [] -> write('  (none)'), nl ; print_vm_table(UserVMs) ).

remove_job(JID) :-
    ( job(JID) ->
        format('[DENIED] ~w is predefined and cannot be removed.~n', [JID])
    ; user_job(JID) ->
        retract(user_job(JID)),
        retractall(user_cpu_req(JID,_)), retractall(user_mem_req(JID,_)),
        retractall(user_deadline(JID,_)), retractall(user_exec_time(JID,_)),
        retractall(user_priority(JID,_)), retractall(user_depends_on(JID,_)),
        format('[OK] Job ~w removed.~n', [JID])
    ;
        format('[ERROR] Job ~w not found.~n', [JID])
    ).

remove_vm(VID) :-
    ( vm(VID) ->
        format('[DENIED] ~w is predefined and cannot be removed.~n', [VID])
    ; user_vm(VID) ->
        retract(user_vm(VID)),
        retractall(user_cpu_cap(VID,_)), retractall(user_mem_cap(VID,_)),
        retractall(user_cost(VID,_)), retractall(user_speed(VID,_)),
        format('[OK] VM ~w removed.~n', [VID])
    ;
        format('[ERROR] VM ~w not found.~n', [VID])
    ).

% ============================================================
%  QUERY HELPERS
% ============================================================

check_job(Job, VM) :-
    build_vm_states(States),
    member(vm_state(VM,CPU,MEM), States),
    ( valid_assignment(Job, vm_state(VM,CPU,MEM)) ->
        format('~w fits on ~w and meets deadline.~n', [Job,VM])
    ;
        format('~w CANNOT run on ~w.~n', [Job,VM])
    ).

valid_vms_for(Job, VMs) :-
    build_vm_states(States),
    findall(VM, (
        member(vm_state(VM,CPU,MEM), States),
        valid_assignment(Job, vm_state(VM,CPU,MEM))
    ), VMs).

show_order(Order) :-
    all_jobs(Jobs),
    safe_topo_sort(Jobs, Order).

% ============================================================
%  MAIN REPORT
% ============================================================

run :-
    nl,
    write('========================================'), nl,
    write('     CLOUD JOB SCHEDULER -- REPORT'), nl,
    write('========================================'), nl,

    write('--- Predefined Jobs ---'), nl,
    findall(J, job(J), PreJobs), print_job_table(PreJobs),

    write('--- Predefined VMs ---'), nl,
    findall(V, vm(V), PreVMs), print_vm_table(PreVMs),

    findall(J, user_job(J), UserJobs),
    ( UserJobs \= [] ->
        nl, write('--- User-defined Jobs ---'), nl,
        print_job_table(UserJobs)
    ; true ),

    findall(V, user_vm(V), UserVMs),
    ( UserVMs \= [] ->
        nl, write('--- User-defined VMs ---'), nl,
        print_vm_table(UserVMs)
    ; true ),

    % Build and display RAG
    all_jobs(AllJobs),
    build_rag,
    print_rag,

    % Dependency validation report
    print_dependency_report(AllJobs),

    nl, write('--- A* Optimal Schedule ---'), nl,
    find_best_schedule(AllJobs, Assign, Cost, Trace),
    print_assignments(Assign),
    format('~nTotal Cost: ~w~n', [Cost]),
    nl, write('Trace:'), nl,
    print_trace(Trace),

    print_decision_tree,

    nl, write('========================================'), nl.
