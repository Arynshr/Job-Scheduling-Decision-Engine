% Cloud Job Scheduler -- Decision Engine
% Features: Priority, DAG Dependencies, Preemption, Benchmarking, User Input

:- use_module(library(lists)).
:- use_module(library(apply)).

:- discontiguous job/1, cpu_req/2, mem_req/2, deadline/2, exec_time/2, priority/2, depends_on/2.
:- discontiguous vm/1, cpu_cap/2, mem_cap/2, cost/2, speed/2.

% -------------------------------------------------------
% PREDEFINED JOBS
% -------------------------------------------------------
job(j1). cpu_req(j1,2). mem_req(j1,4). deadline(j1,10). exec_time(j1,8). priority(j1,high).
job(j2). cpu_req(j2,1). mem_req(j2,2). deadline(j2,5).  exec_time(j2,3). priority(j2,low).
job(j3). cpu_req(j3,3). mem_req(j3,2). deadline(j3,7).  exec_time(j3,6). priority(j3,high).
job(j4). cpu_req(j4,1). mem_req(j4,1). deadline(j4,15). exec_time(j4,4). priority(j4,low).
job(j5). cpu_req(j5,2). mem_req(j5,3). deadline(j5,12). exec_time(j5,5). priority(j5,high).

depends_on(j1, []). depends_on(j2, []). depends_on(j3, [j1]).
depends_on(j4, [j2]). depends_on(j5, [j1, j2]).

% -------------------------------------------------------
% PREDEFINED VMs
% -------------------------------------------------------
vm(v1). cpu_cap(v1,4). mem_cap(v1,8). cost(v1,5). speed(v1,1.0).
vm(v2). cpu_cap(v2,2). mem_cap(v2,4). cost(v2,3). speed(v2,1.2).
vm(v3). cpu_cap(v3,6). mem_cap(v3,8). cost(v3,8). speed(v3,1.5).

% -------------------------------------------------------
% DYNAMIC STORE: user-defined jobs and VMs live here
% -------------------------------------------------------
:- dynamic user_job/1.
:- dynamic user_cpu_req/2, user_mem_req/2, user_deadline/2.
:- dynamic user_exec_time/2, user_priority/2, user_depends_on/2.
:- dynamic user_vm/1.
:- dynamic user_cpu_cap/2, user_mem_cap/2, user_cost/2, user_speed/2.

% -------------------------------------------------------
% UNIFIED ACCESSORS: checks predefined then user-defined
% -------------------------------------------------------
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

% Build vm_state list from all VMs (predefined + user)
build_vm_states(States) :-
    all_vms(VMs),
    maplist([V, vm_state(V,C,M)]>>(get_cpu_cap(V,C), get_mem_cap(V,M)), VMs, States).

% -------------------------------------------------------
% CONSTRAINTS
% -------------------------------------------------------
can_allocate(Job, vm_state(VM, CPU, MEM)) :-
    get_cpu_req(Job, C), C =< CPU,
    get_mem_req(Job, M), M =< MEM,
    ( vm(VM) ; user_vm(VM) ).

meets_deadline(Job, VM) :-
    get_exec_time(Job, T),
    get_speed(VM, S),
    Finish is T / S,
    get_deadline(Job, D),
    Finish =< D.

valid_assignment(Job, vm_state(VM, CPU, MEM)) :-
    can_allocate(Job, vm_state(VM, CPU, MEM)),
    meets_deadline(Job, VM).

% -------------------------------------------------------
% VM STATE UPDATE
% -------------------------------------------------------
update_vm_state([], _, _, []).
update_vm_state([vm_state(VM,CPU,MEM)|Rest], VM, Job, [vm_state(VM,NCPU,NMEM)|Rest]) :-
    get_cpu_req(Job, C), get_mem_req(Job, M),
    NCPU is CPU - C, NMEM is MEM - M.
update_vm_state([X|Rest], VM, Job, [X|Updated]) :-
    X = vm_state(Other,_,_), Other \= VM,
    update_vm_state(Rest, VM, Job, Updated).

% -------------------------------------------------------
% PREEMPTION
% -------------------------------------------------------
attempt_preemption(Job, States, NewStates, VM, Log) :-
    get_priority(Job, high),

    member(vm_state(VM, AvailCPU, AvailMEM), States),

    get_cpu_cap(VM, TotalCPU),
    get_mem_cap(VM, TotalMEM),

    % VM must have something allocated
    UsedCPU is TotalCPU - AvailCPU,
    UsedMEM is TotalMEM - AvailMEM,
    (UsedCPU > 0 ; UsedMEM > 0),

    % Check if job fits in TOTAL capacity
    get_cpu_req(Job, JC), JC =< TotalCPU,
    get_mem_req(Job, JM), JM =< TotalMEM,

    % Restore VM to full capacity (simulate eviction safely)
    maplist(restore_vm(VM, TotalCPU, TotalMEM), States, FreedStates),

    % Validate assignment AFTER preemption
    valid_assignment(Job, vm_state(VM, TotalCPU, TotalMEM)),

    update_vm_state(FreedStates, VM, Job, NewStates),

    atomic_list_concat(['[PREEMPT] ', Job, ' forced onto ', VM], Log).

restore_vm(VM, CPU, MEM, vm_state(VM,_,_), vm_state(VM,CPU,MEM)) :- !.
restore_vm(_, _, _, State, State).
% -------------------------------------------------------
% DAG TOPOLOGICAL SORT
% -------------------------------------------------------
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
    ( catch(topo_sort(Jobs, Sorted), _, fail) -> true ; sort_jobs(Jobs, Sorted) ).

% -------------------------------------------------------
% PRIORITY SORT
% -------------------------------------------------------
is_high_priority(Job) :- get_priority(Job, high).

sort_jobs(Jobs, Sorted) :-
    include(is_high_priority, Jobs, High),
    exclude(is_high_priority, Jobs, Low),
    append(High, Low, Sorted).

% -------------------------------------------------------
% COST
% -------------------------------------------------------
total_cost([], 0).
total_cost([(_,unscheduled)|Rest], Total) :-
    total_cost(Rest, Total).
total_cost([(_,VM)|Rest], Total) :-
    VM \= unscheduled,
    get_cost(VM, C),
    total_cost(Rest, R),
    Total is C + R.
% -------------------------------------------------------
% CORE SCHEDULER
% -------------------------------------------------------
schedule([], _, [], []).

schedule([Job|Rest], VMStates, [(Job,VM)|Assigns], Trace) :-
    (
        member(vm_state(VM,CPU,MEM), VMStates),
        valid_assignment(Job, vm_state(VM,CPU,MEM)),
        update_vm_state(VMStates, VM, Job, NewStates),
        get_cost(VM, C),
        atomic_list_concat([Job, '->', VM, ' cost=', C], Exp),
        ExtraLog = []
    ;
        attempt_preemption(Job, VMStates, NewStates, VM, PLog),
        get_cost(VM, C),
        atomic_list_concat([Job, '->', VM, ' cost=', C, ' (preempted)'], Exp),
        ExtraLog = [PLog]
    ),
    schedule(Rest, NewStates, Assigns, SubTrace),
    append(ExtraLog, [Exp|SubTrace], Trace).

schedule([Job|Rest], VMStates, [(Job, unscheduled)|Assigns], Trace) :-
    \+ (
        member(vm_state(VM,CPU,MEM), VMStates),
        valid_assignment(Job, vm_state(VM,CPU,MEM))
    ),
    % No preemption possible
    \+ attempt_preemption(Job, VMStates, _, _, _),

    atomic_list_concat(['[SKIPPED] ', Job, ' -- no valid VM'], Exp),

    schedule(Rest, VMStates, Assigns, SubTrace),
    Trace = [Exp|SubTrace].

% -------------------------------------------------------
% FIND BEST SCHEDULE
% -------------------------------------------------------
find_best_schedule(Jobs, BestAssign, BestCost, BestTrace) :-
    build_vm_states(VMStates),
    safe_topo_sort(Jobs, Sorted),
    findall(
        sol(Assign, Cost, Trace),
        ( schedule(Sorted, VMStates, Assign, Trace), total_cost(Assign, Cost) ),
        Solutions
    ),
    ( Solutions = [] ->
        write('[ERROR] No schedule found.'), nl,
        BestAssign = [], BestCost = -1, BestTrace = []
    ;
        select_best(Solutions, sol(BestAssign, BestCost, BestTrace))
    ).

select_best([X], X).
select_best([sol(A1,C1,T1), sol(A2,C2,T2)|Rest], Best) :-
    ( C1 =< C2 -> select_best([sol(A1,C1,T1)|Rest], Best)
    ;             select_best([sol(A2,C2,T2)|Rest], Best) ).

% -------------------------------------------------------
% BENCHMARKS
% -------------------------------------------------------
benchmark_fcfs(Jobs, Cost) :-
    build_vm_states(States),
    fcfs_assign(Jobs, States, Assign),
    total_cost(Assign, Cost).

fcfs_assign([], _, []).
fcfs_assign([Job|Rest], States, [(Job,VM)|Assign]) :-
    ( member(vm_state(VM,CPU,MEM), States),
      valid_assignment(Job, vm_state(VM,CPU,MEM)), !,
      update_vm_state(States, VM, Job, S2)
    ; VM = unscheduled, S2 = States ),
    fcfs_assign(Rest, S2, Assign).

benchmark_rr(Jobs, Cost) :-
    build_vm_states(States),
    findall(V, member(vm_state(V,_,_), States), VMs),
    rr_assign(Jobs, States, VMs, VMs, Assign),
    total_cost(Assign, Cost).

rr_assign([], _, _, _, []).
rr_assign([J|Rest], States, [], All, A) :- rr_assign([J|Rest], States, All, All, A).
rr_assign([Job|Rest], States, [VM|Cycle], All, [(Job,VM)|Assign]) :-
    ( member(vm_state(VM,CPU,MEM), States),
      valid_assignment(Job, vm_state(VM,CPU,MEM))
    -> update_vm_state(States, VM, Job, S2)
    ;  S2 = States ),
    rr_assign(Rest, S2, Cycle, All, Assign).

% -------------------------------------------------------
% PRINT HELPERS
% -------------------------------------------------------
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

% -------------------------------------------------------
% USER INPUT: ADD JOB
% Prompts for all job fields interactively
% Usage: add_job.
% -------------------------------------------------------
add_job :-
    nl, write('--- Add New Job ---'), nl,
    write('Job ID (e.g. jA): '), read(JID),
    ( job(JID) ; user_job(JID) ->
        format('[ERROR] Job ~w already exists. Use a different ID.~n', [JID])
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
            format('[OK] Job ~w added successfully.~n', [JID])
        ;
            write('[ERROR] Priority must be high or low.'), nl
        )
    ).

% -------------------------------------------------------
% USER INPUT: ADD VM
% Usage: add_vm.
% -------------------------------------------------------
add_vm :-
    nl, write('--- Add New VM ---'), nl,
    write('VM ID (e.g. vA): '), read(VID),
    ( vm(VID) ; user_vm(VID) ->
        format('[ERROR] VM ~w already exists. Use a different ID.~n', [VID])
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
        format('[OK] VM ~w added successfully.~n', [VID])
    ).

% -------------------------------------------------------
% LIST current state of all jobs and VMs
% Usage: list_all.
% -------------------------------------------------------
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

% -------------------------------------------------------
% REMOVE a user-defined job (cannot remove predefined)
% Usage: remove_job(jA).
% -------------------------------------------------------
remove_job(JID) :-
    ( job(JID) ->
        format('[DENIED] ~w is a predefined job and cannot be removed.~n', [JID])
    ; user_job(JID) ->
        retract(user_job(JID)),
        retractall(user_cpu_req(JID,_)), retractall(user_mem_req(JID,_)),
        retractall(user_deadline(JID,_)), retractall(user_exec_time(JID,_)),
        retractall(user_priority(JID,_)), retractall(user_depends_on(JID,_)),
        format('[OK] Job ~w removed.~n', [JID])
    ;
        format('[ERROR] Job ~w not found.~n', [JID])
    ).

% -------------------------------------------------------
% REMOVE a user-defined VM
% Usage: remove_vm(vA).
% -------------------------------------------------------
remove_vm(VID) :-
    ( vm(VID) ->
        format('[DENIED] ~w is a predefined VM and cannot be removed.~n', [VID])
    ; user_vm(VID) ->
        retract(user_vm(VID)),
        retractall(user_cpu_cap(VID,_)), retractall(user_mem_cap(VID,_)),
        retractall(user_cost(VID,_)), retractall(user_speed(VID,_)),
        format('[OK] VM ~w removed.~n', [VID])
    ;
        format('[ERROR] VM ~w not found.~n', [VID])
    ).

% -------------------------------------------------------
% MAIN ENTRY POINT
% -------------------------------------------------------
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
        nl, write('--- User-defined Jobs (included in schedule) ---'), nl,
        print_job_table(UserJobs)
    ; true ),

    findall(V, user_vm(V), UserVMs),
    ( UserVMs \= [] ->
        nl, write('--- User-defined VMs (included in schedule) ---'), nl,
        print_vm_table(UserVMs)
    ; true ),

    nl, write('--- Optimal Schedule ---'), nl,
    all_jobs(Jobs),
    find_best_schedule(Jobs, Assign, Cost, Trace),
    print_assignments(Assign),
    format('~nTotal Cost: ~w~n', [Cost]),
    nl, write('Trace:'), nl,
    print_trace(Trace),

    nl, write('--- Benchmark Comparison ---'), nl,
    benchmark_fcfs(Jobs, FCFSCost),
    benchmark_rr(Jobs, RRCost),
    format('  FCFS Cost:        ~w~n', [FCFSCost]),
    format('  Round Robin Cost: ~w~n', [RRCost]),
    format('  Optimal Cost:     ~w~n', [Cost]),
    nl, write('========================================'), nl.

% -------------------------------------------------------
% UTILITY QUERIES
% -------------------------------------------------------

% check_job(j1, v2).  -- can this job run on this VM?
check_job(Job, VM) :-
    build_vm_states(States),
    member(vm_state(VM,CPU,MEM), States),
    ( valid_assignment(Job, vm_state(VM,CPU,MEM)) ->
        format('~w fits on ~w and meets deadline.~n', [Job,VM])
    ;
        format('~w CANNOT run on ~w.~n', [Job,VM])
    ).

% valid_vms_for(j3, VMs).  -- which VMs can run this job?
valid_vms_for(Job, VMs) :-
    build_vm_states(States),
    findall(VM, (
        member(vm_state(VM,CPU,MEM), States),
        valid_assignment(Job, vm_state(VM,CPU,MEM))
    ), VMs).

% show_order(Order).  -- DAG + priority resolved execution order
show_order(Order) :-
    all_jobs(Jobs),
    safe_topo_sort(Jobs, Order).
