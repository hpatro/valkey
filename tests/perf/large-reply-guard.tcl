# Test harness for the large reply guard (design-docs/large-reply-guard.md).
#
# Not part of the default suite (tests/perf is not in test_helper.tcl's
# test_dirs). Run it explicitly:
#
#   ./runtest --single tests/perf/large-reply-guard.tcl
#
# LRG_MODES selects what runs (default "accounting contention"):
#
# accounting  Assertions. The guard charges c->net_output_bytes_curr_cmd when a
#             top-level command completes. COMMANDLOG large-reply records that
#             same counter at the same point in call(), so its entries show
#             exactly what the guard charges.
#
# contention  Reports. Small GETs are measured with no large reads (baseline),
#             next to an unthrottled large-read load, next to the same load
#             limited on the client side (valkey-benchmark --rps), and next to
#             the same load limited by the server-side guard. The client-side
#             limit is what a perfect guard would achieve; the guard's numbers
#             should come close to it. Guard scenarios are skipped while the
#             server has no large-reply-guard config.
#
# overhead    Reports. Small GETs with no large readers, alternating between
#             variants in rotating order to cancel drift: this server with the
#             guard off, with the guard on (if available), and another binary
#             (if --other-server-path is given, e.g. an unstable build). Prints
#             each variant's median and spread, so a difference can be told
#             apart from noise.
#
# Results are printed as "LRG," lines plus summary tables. Environment knobs:
#   LRG_MODES              modes to run                       (default "accounting contention")
#   LRG_IO_THREADS         io-threads values to run           (default "1 4")
#   LRG_RUNS               contention repetitions; median     (default 3)
#   LRG_SMALL_REQUESTS     small GETs per contention run      (default 200000)
#   LRG_SMALL_CLIENTS      small-read clients                 (default 50)
#   LRG_LARGE_CLIENTS      large-read clients                 (default 8)
#   LRG_MANY_CLIENTS       large-read clients for the many-connection guard run (default 64)
#   LRG_WORKLOADS          large-read workloads               (default "string hash mixed")
#   LRG_STRING_SIZE        large string value bytes           (default 1048576)
#   LRG_HASH_FIELDS        fields per large hash, 100 B each  (default 10000)
#   LRG_MIXED_SIZES        value sizes of the mixed workload  (default 256 KB .. 4 MB, 8 sizes)
#   LRG_BUDGETS            budgets as fractions of the unthrottled large-read
#                          throughput                         (default "0.5 0.25 0.1")
#   LRG_GUARD_THRESHOLD    large-reply-guard-threshold, bytes (default 1048576)
#   LRG_OVERHEAD_ROUNDS    overhead rounds                    (default 10)
#   LRG_OVERHEAD_PIPELINES overhead pipeline depths           (default "1 16")
#   LRG_RUN_TIMEOUT        seconds before a small-read benchmark counts as hung (default 120)
#
# Every result line includes load1, the host's 1-minute load average when the
# measurement ended. Numbers taken under a high load are not comparable.

source tests/support/benchmark.tcl

proc lrg_env {name default} {
    if {[info exists ::env($name)] && $::env($name) ne ""} { return $::env($name) }
    return $default
}

set ::lrg_modes          [lrg_env LRG_MODES "accounting contention"]
set ::lrg_io_threads     [lrg_env LRG_IO_THREADS "1 4"]
set ::lrg_runs           [lrg_env LRG_RUNS 3]
set ::lrg_small_requests [lrg_env LRG_SMALL_REQUESTS 200000]
set ::lrg_small_clients  [lrg_env LRG_SMALL_CLIENTS 50]
set ::lrg_large_clients  [lrg_env LRG_LARGE_CLIENTS 8]
set ::lrg_many_clients   [lrg_env LRG_MANY_CLIENTS 64]
set ::lrg_workloads      [lrg_env LRG_WORKLOADS "string hash mixed"]
set ::lrg_string_size    [lrg_env LRG_STRING_SIZE 1048576]
set ::lrg_hash_fields    [lrg_env LRG_HASH_FIELDS 10000]
set ::lrg_mixed_sizes    [lrg_env LRG_MIXED_SIZES "262144 524288 786432 1048576 1572864 2097152 3145728 4194304"]
set ::lrg_budgets        [lrg_env LRG_BUDGETS "0.5 0.25 0.1"]
set ::lrg_guard_threshold [lrg_env LRG_GUARD_THRESHOLD 1048576]
set ::lrg_overhead_rounds [lrg_env LRG_OVERHEAD_ROUNDS 10]
set ::lrg_overhead_pipelines [lrg_env LRG_OVERHEAD_PIPELINES "1 16"]
set ::lrg_run_timeout    [lrg_env LRG_RUN_TIMEOUT 120]

set ::lrg_num_large_keys 8
set ::lrg_num_small_keys 100000
set ::lrg_small_value_size 100
set ::lrg_hash_value_size 100
set ::lrg_results {}
set ::lrg_overhead_results {}

proc lrg_mode {name} { expr {[lsearch -exact $::lrg_modes $name] >= 0} }

proc lrg_load1 {} {
    if {[catch {exec sysctl -n vm.loadavg} out]} { return ? }
    return [lindex [string trim $out "{} \n"] 0]
}

proc lrg_bench_readable {fd} {
    append ::lrg_bench_buf [read $fd]
    if {[eof $fd]} { set ::lrg_bench_done eof }
}

# Run a foreground benchmark and return its output. If it does not finish within
# LRG_RUN_TIMEOUT seconds, kill it and fail with the server's view of its clients,
# instead of stalling until runtest's own timeout.
proc lrg_run_bench {cmd {level 0}} {
    set fd [open "|[list {*}$cmd] 2>/dev/null" r]
    fconfigure $fd -blocking 0
    set ::lrg_bench_buf ""
    set ::lrg_bench_done ""
    fileevent $fd readable [list lrg_bench_readable $fd]
    set timer [after [expr {$::lrg_run_timeout * 1000}] {set ::lrg_bench_done timeout}]
    vwait ::lrg_bench_done
    after cancel $timer
    if {$::lrg_bench_done eq "timeout"} {
        catch {exec kill {*}[pid $fd]}
        catch {close $fd}
        set clients [r $level info clients]
        set throttling [r $level info throttling]
        fail "benchmark did not finish in $::lrg_run_timeout s (load1=[lrg_load1]): $cmd\n$clients\n$throttling"
    }
    catch {close $fd}
    return $::lrg_bench_buf
}

# valkey-benchmark against the server at `level`, in the same DB as the test
# client (the test framework selects DB 9 unless --singledb is given).
proc lrg_bench {opts {level 0}} {
    set db [expr {$::singledb ? 0 : 9}]
    valkeybenchmark [srv $level host] [srv $level port] [concat [list --dbnum $db] $opts]
}

# The guard exists once the server knows its config.
proc lrg_guard_available {{level 0}} {
    expr {[llength [r $level config get large-reply-guard]] > 0}
}

proc lrg_guard_set {mode {bytes_per_sec 0} {level 0}} {
    if {$mode eq "no"} {
        r $level config set large-reply-guard no
        return
    }
    r $level config set large-reply-guard-threshold $::lrg_guard_threshold
    r $level config set large-reply-guard-bytes-per-sec $bytes_per_sec
    r $level config set large-reply-guard-burst 0
    r $level config set large-reply-guard $mode
}

# RESP2 sizes, used to compute expected reply bytes.
proc lrg_bulk_len {n} { expr {[string length "\$$n\r\n"] + $n + 2} }
proc lrg_array_hdr_len {n} { string length "*$n\r\n" }

proc lrg_string_reply_len {} { lrg_bulk_len $::lrg_string_size }
proc lrg_small_reply_len {} { lrg_bulk_len $::lrg_small_value_size }
proc lrg_hash_reply_len {} {
    # Field names are f%06d (7 bytes).
    set per_field [expr {[lrg_bulk_len 7] + [lrg_bulk_len $::lrg_hash_value_size]}]
    expr {[lrg_array_hdr_len [expr {2 * $::lrg_hash_fields}]] + $::lrg_hash_fields * $per_field}
}
# Average reply size of the mixed workload; its keys are read uniformly.
proc lrg_mixed_reply_len {} {
    set total 0
    foreach s $::lrg_mixed_sizes { incr total [lrg_bulk_len $s] }
    expr {$total / [llength $::lrg_mixed_sizes]}
}
proc lrg_reply_len {workload} {
    switch $workload {
        string { return [lrg_string_reply_len] }
        hash { return [lrg_hash_reply_len] }
        mixed { return [lrg_mixed_reply_len] }
    }
}

# valkey-benchmark expands __rand_int__ to a 12-digit, zero-padded number.
proc lrg_key {prefix i} { format "%s:%012d" $prefix $i }

proc lrg_populate_small {{level 0}} {
    set sval [string repeat s $::lrg_small_value_size]
    set cmd [lrg_bench [list -q -n $::lrg_num_small_keys -r $::lrg_num_small_keys --sequential \
        -c 50 -P 64 -- SET small:__rand_int__ $sval] $level]
    if {[catch {exec {*}$cmd 2>@1} out]} { fail "populate benchmark failed: $out" }
}

proc lrg_populate {} {
    r flushall
    set big [string repeat x $::lrg_string_size]
    set hval [string repeat v $::lrg_hash_value_size]
    set hargs {}
    for {set f 0} {$f < $::lrg_hash_fields} {incr f} {
        lappend hargs [format "f%06d" $f] $hval
    }
    for {set i 0} {$i < $::lrg_num_large_keys} {incr i} {
        r set [lrg_key big $i] $big
        r hset [lrg_key bighash $i] {*}$hargs
    }
    assert_equal $::lrg_num_large_keys [llength $::lrg_mixed_sizes]
    set i 0
    foreach s $::lrg_mixed_sizes {
        r set [lrg_key mix $i] [string repeat m $s]
        incr i
    }
    lrg_populate_small
    assert_equal [expr {$::lrg_num_small_keys + 3 * $::lrg_num_large_keys}] [r dbsize]
}

# Return the large-reply COMMANDLOG entries as a list of {cmdname value}.
proc lrg_large_reply_entries {} {
    set out {}
    foreach e [r commandlog get -1 large-reply] {
        lappend out [list [string tolower [lindex [lindex $e 3] 0]] [lindex $e 2]]
    }
    return $out
}

proc lrg_value_for {entries cmdname} {
    foreach e $entries {
        if {[lindex $e 0] eq $cmdname} { return [lindex $e 1] }
    }
    return -1
}

proc lrg_accounting_tests {io_threads} {
    set big0 [lrg_key big 0]
    set big1 [lrg_key big 1]
    set hash0 [lrg_key bighash 0]

    r config set commandlog-reply-larger-than 1024
    r config set commandlog-large-reply-max-len 128

    test "LRG accounting io-threads=$io_threads: GET large string (copy avoidance path)" {
        r commandlog reset large-reply
        r get $big0
        set entries [lrg_large_reply_entries]
        puts "LRG,accounting,io-threads=$io_threads,get,$entries"
        assert_equal [lrg_string_reply_len] [lrg_value_for $entries get]
    }

    test "LRG accounting io-threads=$io_threads: HGETALL large hash" {
        r commandlog reset large-reply
        r hgetall $hash0
        set entries [lrg_large_reply_entries]
        puts "LRG,accounting,io-threads=$io_threads,hgetall,$entries"
        assert_equal [lrg_hash_reply_len] [lrg_value_for $entries hgetall]
    }

    test "LRG accounting io-threads=$io_threads: MGET of large strings" {
        r commandlog reset large-reply
        r mget $big0 $big1 [lrg_key big 2] [lrg_key big 3]
        set entries [lrg_large_reply_entries]
        puts "LRG,accounting,io-threads=$io_threads,mget,$entries"
        set expected [expr {[lrg_array_hdr_len 4] + 4 * [lrg_string_reply_len]}]
        assert_equal $expected [lrg_value_for $entries mget]
    }

    test "LRG accounting io-threads=$io_threads: MULTI/EXEC charges the whole transaction at EXEC" {
        r commandlog reset large-reply
        r multi
        r get $big0
        r get $big1
        r exec
        set entries [lrg_large_reply_entries]
        puts "LRG,accounting,io-threads=$io_threads,exec,$entries"
        set expected [expr {[lrg_array_hdr_len 2] + 2 * [lrg_string_reply_len]}]
        assert_equal $expected [lrg_value_for $entries exec]
    }

    test "LRG accounting io-threads=$io_threads: EVAL is charged what the script returns" {
        r commandlog reset large-reply
        r eval {return server.call('get', KEYS[1])} 1 $big0
        set entries [lrg_large_reply_entries]
        puts "LRG,accounting,io-threads=$io_threads,eval-returns-value,$entries"
        assert_equal [lrg_string_reply_len] [lrg_value_for $entries eval]
    }

    test "LRG accounting io-threads=$io_threads: EVAL that reads but returns little is not a large reply" {
        r commandlog reset large-reply
        r eval {server.call('get', KEYS[1]); return 1} 1 $big0
        set entries [lrg_large_reply_entries]
        # Whatever the inner GET logs belongs to the script's internal client,
        # not the caller. The caller's EVAL must not show up as a large reply.
        puts "LRG,accounting,io-threads=$io_threads,eval-returns-int,$entries"
        assert_equal -1 [lrg_value_for $entries eval]
    }

    r config set commandlog-reply-larger-than [expr {1024 * 1024}]
}

proc lrg_parse_csv {out} {
    set line [lindex [split [string trim $out] "\n"] end]
    set fields {}
    foreach f [split $line ","] { lappend fields [string trim $f "\""] }
    # test, rps, avg, min, p50, p95, p99, p999, max
    return [dict create rps [lindex $fields 1] p50 [lindex $fields 4] \
                        p99 [lindex $fields 6] p999 [lindex $fields 7]]
}

proc lrg_wait_clients_at_most {n} {
    wait_for_condition 100 100 {
        [s connected_clients] <= $n
    } else {
        fail "background benchmark clients did not disconnect"
    }
}

# Start the large-read load in the background. Returns its pid, or "" if none.
proc lrg_start_large {workload rps clients} {
    switch $workload {
        none { return "" }
        string { set cmd [list GET big:__rand_int__] }
        hash { set cmd [list HGETALL bighash:__rand_int__] }
        mixed { set cmd [list GET mix:__rand_int__] }
    }
    set opts [list -n 1000000000 -c $clients --threads 4 -r $::lrg_num_large_keys]
    if {$rps > 0} { lappend opts --rps $rps }
    set pid [exec {*}[lrg_bench [concat $opts -- $cmd]] >/dev/null 2>/dev/null &]
    wait_for_condition 100 100 {
        [s connected_clients] > $clients
    } else {
        fail "large-read benchmark did not connect"
    }
    after 1000 ;# let the large load reach a steady state
    return $pid
}

proc lrg_stop_large {pid} {
    if {$pid eq ""} return
    catch {exec kill $pid}
    lrg_wait_clients_at_most 1
}

# Guard counters; zero while the guard does not exist.
proc lrg_guard_counters {} {
    set out [dict create]
    foreach f {charged_bytes throttled_commands} {
        set v [getInfoProperty [r info throttling] large_reply_guard_$f]
        dict set out $f [expr {$v eq "" ? 0 : $v}]
    }
    return $out
}

# One measurement: small GETs, with optional large-read load at an optional
# client-side rate. Returns small-read stats, the large-reply throughput, and
# what the guard charged and delayed during the measurement.
proc lrg_measure_once {workload large_rps large_clients} {
    set pid [lrg_start_large $workload $large_rps $large_clients]
    set g0 [lrg_guard_counters]
    set b0 [s total_net_output_bytes]
    set t0 [clock milliseconds]
    set out [lrg_run_bench [lrg_bench [list -n $::lrg_small_requests -c $::lrg_small_clients \
        -r $::lrg_num_small_keys --csv -- GET small:__rand_int__]]]
    set t1 [clock milliseconds]
    set b1 [s total_net_output_bytes]
    set g1 [lrg_guard_counters]
    lrg_stop_large $pid

    set res [lrg_parse_csv $out]
    dict set res load1 [lrg_load1]
    set secs [expr {max(0.001, ($t1 - $t0) / 1000.0)}]
    set small_bytes [expr {$::lrg_small_requests * [lrg_small_reply_len]}]
    set large_bytes [expr {max(0, $b1 - $b0 - $small_bytes)}]
    dict set res large_mbps [expr {$large_bytes / $secs / 1e6}]
    dict set res charged_mbps [expr {([dict get $g1 charged_bytes] - [dict get $g0 charged_bytes]) / $secs / 1e6}]
    dict set res throttled [expr {[dict get $g1 throttled_commands] - [dict get $g0 throttled_commands]}]
    return $res
}

proc lrg_median {values} {
    set sorted [lsort -real $values]
    lindex $sorted [expr {[llength $sorted] / 2}]
}

# Run one scenario LRG_RUNS times and record the medians.
#   load          none | string | hash | mixed
#   large_rps     client-side limit in requests/s, 0 for none
#   guard_bytes   server-side guard budget in bytes/s, 0 for guard off
proc lrg_measure {io_threads workload scenario load large_rps large_clients guard_bytes target_mbps} {
    if {$guard_bytes > 0} { lrg_guard_set yes $guard_bytes }
    set samples {}
    for {set i 0} {$i < $::lrg_runs} {incr i} {
        lappend samples [lrg_measure_once $load $large_rps $large_clients]
    }
    if {$guard_bytes > 0} { lrg_guard_set no }

    set res [dict create]
    foreach k {rps p50 p99 p999 large_mbps charged_mbps throttled load1} {
        set vals {}
        foreach s $samples { lappend vals [dict get $s $k] }
        dict set res $k [lrg_median $vals]
    }
    dict set res target_mbps $target_mbps
    puts [format "LRG,contention,io-threads=%s,%s,%s,small_rps=%.0f,p50=%.3f,p99=%.3f,p999=%.3f,large_MBps=%.1f,target_MBps=%s,charged_MBps=%.1f,throttled=%s,load1=%s" \
        $io_threads $workload $scenario [dict get $res rps] [dict get $res p50] [dict get $res p99] \
        [dict get $res p999] [dict get $res large_mbps] $target_mbps [dict get $res charged_mbps] [dict get $res throttled] \
        [dict get $res load1]]
    lappend ::lrg_results [list $io_threads $workload $scenario $res]
    return $res
}

proc lrg_contention_tests {io_threads} {
    set guard [lrg_guard_available]
    if {!$guard} {
        puts "LRG,contention,io-threads=$io_threads,guard scenarios skipped: server has no large-reply-guard config"
    }
    foreach workload $::lrg_workloads {
        test "LRG contention io-threads=$io_threads: $workload" {
            set reply_len [lrg_reply_len $workload]
            set lc $::lrg_large_clients
            lrg_measure $io_threads $workload baseline none 0 $lc 0 -
            set unthrottled [lrg_measure $io_threads $workload unthrottled $workload 0 $lc 0 -]
            set full_mbps [dict get $unthrottled large_mbps]
            foreach frac $::lrg_budgets {
                set target_bytes [expr {wide($full_mbps * $frac * 1e6)}]
                set target_mbps [format %.1f [expr {$target_bytes / 1e6}]]
                set rps [expr {max(1, int($target_bytes / $reply_len))}]
                lrg_measure $io_threads $workload "client-$frac" $workload $rps $lc 0 $target_mbps
                if {$guard} {
                    lrg_measure $io_threads $workload "guard-$frac" $workload 0 $lc $target_bytes $target_mbps
                }
            }
            # One shared budget must hold however many connections the large
            # readers open. Use the middle budget.
            if {$guard} {
                set frac [lindex $::lrg_budgets [expr {[llength $::lrg_budgets] / 2}]]
                set target_bytes [expr {wide($full_mbps * $frac * 1e6)}]
                lrg_measure $io_threads $workload "guard-$frac-c$::lrg_many_clients" $workload 0 \
                    $::lrg_many_clients $target_bytes [format %.1f [expr {$target_bytes / 1e6}]]
            }
        }
    }
}

proc lrg_print_contention_summary {} {
    puts "\nLRG contention summary: small-read p99 relative to baseline; large-reply MB/s achieved vs target."
    puts "charged = bytes the guard charged (replies under the threshold are not charged); throttled = commands the guard delayed."
    puts [format "%-10s %-7s %-16s %10s %9s %9s %10s %10s %10s %10s %6s" io-threads load scenario small-rps p99-ms x-base large-MBps target charged throttled load1]
    set base_p99 [dict create]
    foreach r $::lrg_results {
        lassign $r io workload scenario res
        if {$scenario eq "baseline"} { dict set base_p99 $io,$workload [dict get $res p99] }
    }
    foreach r $::lrg_results {
        lassign $r io workload scenario res
        set b [dict get $base_p99 $io,$workload]
        set ratio [expr {$b > 0 ? [dict get $res p99] / $b : 0}]
        puts [format "%-10s %-7s %-16s %10.0f %9.3f %8.2fx %10.1f %10s %10.1f %10s %6s" $io $workload $scenario \
            [dict get $res rps] [dict get $res p99] $ratio [dict get $res large_mbps] [dict get $res target_mbps] \
            [dict get $res charged_mbps] [dict get $res throttled] [dict get $res load1]]
    }
}

# Overhead: small GETs only. `variants` is a list of {label level guard_mode}.
proc lrg_overhead_tests {io_threads variants} {
    foreach pipeline $::lrg_overhead_pipelines {
        test "LRG overhead io-threads=$io_threads pipeline=$pipeline" {
            set n [expr {$::lrg_small_requests * $pipeline}]
            set samples [dict create]
            set nv [llength $variants]
            for {set round 0} {$round < $::lrg_overhead_rounds} {incr round} {
                # Rotate the order every round so drift hits all variants alike.
                for {set j 0} {$j < $nv} {incr j} {
                    lassign [lindex $variants [expr {($round + $j) % $nv}]] label level guard_mode
                    if {$guard_mode ne "-"} { lrg_guard_set $guard_mode 100000000 $level }
                    set out [lrg_run_bench [lrg_bench [list -n $n -c $::lrg_small_clients -P $pipeline \
                        -r $::lrg_num_small_keys --csv -- GET small:__rand_int__] $level] $level]
                    if {$guard_mode ne "-"} { lrg_guard_set no 0 $level }
                    set sample [lrg_parse_csv $out]
                    puts [format "LRG,overhead-run,io-threads=%s,pipeline=%s,round=%d,%s,rps=%s,load1=%s" \
                        $io_threads $pipeline $round $label [dict get $sample rps] [lrg_load1]]
                    dict lappend samples $label $sample
                }
            }
            foreach v $variants {
                set label [lindex $v 0]
                set rps {}
                set p99 {}
                foreach s [dict get $samples $label] {
                    lappend rps [dict get $s rps]
                    lappend p99 [dict get $s p99]
                }
                set mean [expr {[tcl::mathop::+ {*}$rps] / double([llength $rps])}]
                set var 0.0
                foreach x $rps { set var [expr {$var + ($x - $mean) ** 2}] }
                set sd_pct [expr {100.0 * sqrt($var / max(1, [llength $rps] - 1)) / $mean}]
                set row [dict create rps [lrg_median $rps] sd_pct $sd_pct p99 [lrg_median $p99] \
                    min [lindex [lsort -real $rps] 0] max [lindex [lsort -real $rps] end]]
                puts [format "LRG,overhead,io-threads=%s,pipeline=%s,%s,rps_median=%.0f,rps_sd=%.2f%%,rps_min=%.0f,rps_max=%.0f,p99=%.3f" \
                    $io_threads $pipeline $label [dict get $row rps] $sd_pct [dict get $row min] [dict get $row max] [dict get $row p99]]
                lappend ::lrg_overhead_results [list $io_threads $pipeline $label $row]
            }
        }
    }
}

proc lrg_print_overhead_summary {} {
    puts "\nLRG overhead summary: small GETs, no large readers. delta is the median vs. the first variant;"
    puts "it is within noise when |delta| is below about twice the reference's sd."
    puts [format "%-10s %-8s %-14s %12s %8s %9s %8s" io-threads pipeline variant rps-median sd p99-ms delta]
    set ref [dict create]
    foreach r $::lrg_overhead_results {
        lassign $r io p label row
        if {![dict exists $ref $io,$p]} { dict set ref $io,$p [dict get $row rps] }
        set delta [expr {100.0 * ([dict get $row rps] - [dict get $ref $io,$p]) / [dict get $ref $io,$p]}]
        puts [format "%-10s %-8s %-14s %12.0f %7.2f%% %9.3f %+7.2f%%" $io $p $label [dict get $row rps] \
            [dict get $row sd_pct] [dict get $row p99] $delta]
    }
}

set lrg_overrides {
    notify-keyspace-events {""}
    enable-debug-assert no
    loglevel notice
    latency-monitor-threshold 0
    save {""}
    appendonly no
}

foreach io_threads $::lrg_io_threads {
    set ov [concat $lrg_overrides [list io-threads $io_threads]]
    if {[lrg_mode accounting] || [lrg_mode contention]} {
        start_server [list overrides $ov tags {perf large-reply-guard}] {
            lrg_populate
            if {[lrg_mode accounting]} { lrg_accounting_tests $io_threads }
            if {[lrg_mode contention]} { lrg_contention_tests $io_threads }
        }
    }
    if {[lrg_mode overhead]} {
        start_server [list overrides $ov tags {perf large-reply-guard}] {
            lrg_populate_small
            set variants [list [list guard-off 0 [expr {[lrg_guard_available] ? "no" : "-"}]]]
            if {[lrg_guard_available]} { lappend variants [list guard-on-idle 0 yes] }
            if {$::other_server_path ne ""} {
                start_server [list overrides $ov start-other-server 1 tags {perf large-reply-guard}] {
                    lrg_populate_small
                    # Levels are relative to the innermost server: this one is 0.
                    set inner {}
                    foreach v $variants { lappend inner [lreplace $v 1 1 -1] }
                    lappend inner [list other-binary 0 -]
                    lrg_overhead_tests $io_threads $inner
                }
            } else {
                lrg_overhead_tests $io_threads $variants
            }
        }
    }
}

if {[llength $::lrg_results] > 0} { lrg_print_contention_summary }
if {[llength $::lrg_overhead_results] > 0} { lrg_print_overhead_summary }
