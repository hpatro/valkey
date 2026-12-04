start_server {tags {"large-reply-guard"} overrides {save {""}}} {
    # RESP2 length of a bulk string reply of n bytes.
    proc bulk_len {n} { expr {[string length "\$$n\r\n"] + $n + 2} }

    proc guard_info {field} {
        getInfoProperty [r info throttling] large_reply_guard_$field
    }

    # Turn the guard off and on again, so every test starts from a fresh, full bucket.
    proc reset_guard {mode bytes_per_sec burst} {
        r config set large-reply-guard no
        r config set large-reply-guard-threshold 65536
        r config set large-reply-guard-bytes-per-sec $bytes_per_sec
        r config set large-reply-guard-burst $burst
        r config set large-reply-guard-max-wait-ms 0
        r config set large-reply-guard $mode
    }

    # Milliseconds a command takes on the default client.
    proc elapsed_ms {args} {
        set start [clock milliseconds]
        r {*}$args
        expr {[clock milliseconds] - $start}
    }

    set big_size 1048576
    r set big [string repeat x $big_size]
    r set small [string repeat s 100]

    test {Large reply guard is off by default} {
        assert_equal no [lindex [r config get large-reply-guard] 1]
        assert_equal no [guard_info mode]
        r get big
        assert_equal 0 [guard_info charged_commands]
    }

    test {Large reply guard resolves the auto burst} {
        r config set large-reply-guard-burst 0
        r config set large-reply-guard-bytes-per-sec 1000000
        assert_equal 1000000 [guard_info burst_bytes]
        r config set large-reply-guard-bytes-per-sec 1g
        assert_equal 268435456 [guard_info burst_bytes]
        r config set large-reply-guard-burst 5000000
        assert_equal 5000000 [guard_info burst_bytes]
        assert_error "*argument must be between*" {r config set large-reply-guard-bytes-per-sec 41g}
    }

    test {Large reply guard never charges or delays small replies} {
        reset_guard yes 4096 0
        set charged [guard_info charged_commands]
        set throttled [guard_info throttled_commands]
        for {set i 0} {$i < 1000} {incr i} { r get small }
        assert_equal $charged [guard_info charged_commands]
        assert_equal $throttled [guard_info throttled_commands]
    }

    test {Large reply guard charges the exact reply size, with COMMANDLOG large-reply off} {
        # With COMMANDLOG large-reply off, a large string sent by reference is only
        # counted because the guard is on.
        set old [lindex [r config get commandlog-reply-larger-than] 1]
        r config set commandlog-reply-larger-than -1
        reset_guard dry-run 1g 0
        set bytes [guard_info charged_bytes]
        r get big
        assert_equal [expr {$bytes + [bulk_len $big_size]}] [guard_info charged_bytes]
        r config set commandlog-reply-larger-than $old
    }

    test {Large reply guard delays the next command of a large reader once} {
        # 1 MB/s with a 200 KB burst: a 1 MB reply leaves about 200 KB of debt, which
        # takes about 200 ms to repay.
        reset_guard yes 1000000 200000
        set throttled [guard_info throttled_commands]
        set start [clock milliseconds]
        r get big
        r ping
        set waited [expr {[clock milliseconds] - $start}]
        assert_morethan_equal $waited 150
        assert_lessthan $waited 2000
        assert_equal [expr {$throttled + 1}] [guard_info throttled_commands]
        # PING's small reply cleared the flag: the next command does not wait.
        assert_lessthan [elapsed_ms ping] 100
    }

    test {Large reply guard does not delay other clients while a large reader waits} {
        reset_guard yes 4096 0
        set rd [valkey_deferring_client]
        $rd get big
        $rd ping
        wait_for_condition 50 20 {
            [guard_info throttled_clients] == 1
        } else {
            fail "large reader was not queued"
        }
        assert_lessthan [elapsed_ms get small] 100
        r config set large-reply-guard no
        assert_equal [string length [$rd read]] $big_size
        assert_equal PONG [$rd read]
        $rd close
    }

    test {Large reply guard releases queued clients when turned off} {
        # 4 KB/s: the debt left by a 1 MB reply would take seconds to repay.
        reset_guard yes 4096 0
        set rd [valkey_deferring_client]
        $rd get big
        $rd ping
        wait_for_condition 50 20 {
            [guard_info throttled_clients] == 1
        } else {
            fail "large reader was not queued"
        }
        set start [clock milliseconds]
        r config set large-reply-guard no
        $rd read
        assert_equal PONG [$rd read]
        assert_lessthan [expr {[clock milliseconds] - $start}] 1000
        assert_equal 0 [guard_info throttled_clients]
        $rd close
    }

    test {Large reply guard dry-run counts but never delays} {
        reset_guard dry-run 4096 0
        set would [guard_info dry_run_would_throttle]
        set throttled [guard_info throttled_commands]
        r get big
        assert_lessthan [elapsed_ms ping] 100
        assert_morethan [guard_info dry_run_would_throttle] $would
        assert_equal $throttled [guard_info throttled_commands]
    }

    test {Large reply guard charges MULTI/EXEC once, at EXEC} {
        reset_guard dry-run 1g 0
        set charged [guard_info charged_commands]
        set bytes [guard_info charged_bytes]
        r multi
        r get big
        r get big
        r exec
        assert_equal [expr {$charged + 1}] [guard_info charged_commands]
        assert_equal [expr {$bytes + 4 + 2 * [bulk_len $big_size]}] [guard_info charged_bytes]
    }

    test {Large reply guard charges EVAL what the script returns} {
        reset_guard dry-run 1g 0
        set charged [guard_info charged_commands]
        r eval {return server.call('get', KEYS[1])} 1 big
        assert_equal [expr {$charged + 1}] [guard_info charged_commands]
        r eval {server.call('get', KEYS[1]); return 1} 1 big
        assert_equal [expr {$charged + 1}] [guard_info charged_commands]
    }

    test {Large reply guard charges but does not delay priority connections} {
        with_config priority-subnets "127.0.0.1/32 ::1/128" {
            set rr [valkey_client]
            reset_guard yes 4096 0
            set charged [guard_info charged_commands]
            $rr get big
            set start [clock milliseconds]
            $rr ping
            set waited [expr {[clock milliseconds] - $start}]
            $rr close
            assert_lessthan $waited 100
            assert_equal [expr {$charged + 1}] [guard_info charged_commands]
        }
    } {} {external:skip}

    proc throttled_errors {} {
        set v [getInfoProperty [r info errorstats] errorstat_THROTTLED]
        if {$v eq ""} { return 0 }
        regexp {count=(\d+)} $v -> n
        return $n
    }

    test {CLIENT CAPA THROTTLE is shown and can be filtered on} {
        set rr [valkey_client]
        $rr client capa throttle
        assert_match "*capa=t*" [$rr client info]
        assert_match "*id=[$rr client id] *" [r client list capa t]
        assert_no_match "*id=[r client id] *" [r client list capa t]
        $rr close
    }

    test {Large reply guard rejects a CLIENT CAPA THROTTLE client instead of delaying it} {
        reset_guard yes 4096 0
        r del counter
        set rr [valkey_client]
        $rr client capa throttle
        set rejected [guard_info rejected_commands]
        set errors [throttled_errors]
        $rr get big
        set start [clock milliseconds]
        catch {$rr incr counter} err
        assert_lessthan [expr {[clock milliseconds] - $start}] 100
        assert_match {THROTTLED large reply budget exhausted, retry in * ms} $err
        # The command did not run.
        assert_equal 0 [r exists counter]
        # The client is still a large reader, so a retry is rejected again.
        assert_error {THROTTLED*} {$rr incr counter}
        assert_equal [expr {$rejected + 2}] [guard_info rejected_commands]
        assert_equal [expr {$errors + 2}] [throttled_errors]
        $rr close
    }

    test {Large reply guard rejects a waiting client after large-reply-guard-max-wait-ms} {
        # 4 KB/s: the debt left by a 1 MB reply would take seconds to repay.
        reset_guard yes 4096 0
        r config set large-reply-guard-max-wait-ms 200
        r del counter
        set rd [valkey_deferring_client]
        set start [clock milliseconds]
        $rd get big
        $rd incr counter
        $rd ping
        assert_equal [string length [$rd read]] $big_size
        assert_error {THROTTLED*} {$rd read}
        set waited [expr {[clock milliseconds] - $start}]
        assert_morethan_equal $waited 150
        assert_lessthan $waited 1000
        assert_equal 0 [r exists counter]
        # The pipelined PING is processed after the rejection. The client is still a
        # large reader, so it waits and is rejected in turn.
        assert_error {THROTTLED*} {$rd read}
        r config set large-reply-guard no
        $rd ping
        assert_equal PONG [$rd read]
        $rd close
    }

    test {Large reply guard never delays or rejects a transaction} {
        # Rejecting MULTI or WATCH would let the rest of a pipelined transaction run
        # outside it. A large reader's transaction runs whole, even past max-wait.
        reset_guard yes 4096 0
        r config set large-reply-guard-max-wait-ms 150
        r del a b
        set rd [valkey_deferring_client]
        $rd get big
        $rd multi
        $rd incr a
        $rd incr b
        $rd exec
        assert_equal [string length [$rd read]] $big_size
        assert_equal OK [$rd read]
        assert_equal QUEUED [$rd read]
        assert_equal QUEUED [$rd read]
        assert_equal {1 1} [$rd read]
        $rd close

        # The same for a client that prefers -THROTTLED, with WATCH.
        set rr [valkey_client]
        $rr client capa throttle
        $rr get big
        assert_equal OK [$rr watch a]
        assert_equal OK [$rr multi]
        assert_equal QUEUED [$rr incr a]
        assert_equal {2} [$rr exec]
        $rr close
    }

    test {Large reply guard charges a blocking command when it is served} {
        reset_guard yes 4096 0
        r del q
        set rd [valkey_deferring_client]
        $rd client capa throttle
        $rd read
        set charged [guard_info charged_commands]
        set bytes [guard_info charged_bytes]
        $rd blpop q 0
        wait_for_blocked_client
        r lpush q [string repeat x $big_size]
        assert_equal $big_size [string length [lindex [$rd read] 1]]
        assert_equal [expr {$charged + 1}] [guard_info charged_commands]
        assert_equal [expr {$bytes + 4 + [bulk_len 1] + [bulk_len $big_size]}] [guard_info charged_bytes]
        # The client is now a large reader and the budget is in debt.
        $rd ping
        assert_error {THROTTLED*} {$rd read}
        $rd close
    }

    test {Large reply guard does not charge pub/sub messages to the next command} {
        reset_guard yes 4096 0
        set rd [valkey_deferring_client]
        $rd subscribe ch
        $rd read
        set charged [guard_info charged_commands]
        set throttled [guard_info throttled_commands]
        assert_equal 1 [r publish ch [string repeat m $big_size]]
        $rd read
        $rd ping
        $rd read
        $rd ping
        $rd read
        assert_equal $charged [guard_info charged_commands]
        assert_equal $throttled [guard_info throttled_commands]
        $rd close
    }

    test {Large reply guard does not queue commands while a script is busy} {
        reset_guard yes 4096 0
        set rr [valkey_client]
        $rr get big
        with_config busy-reply-threshold 50 {
            set rd [valkey_deferring_client]
            $rd eval {while true do end} 0
            wait_for_condition 50 100 {
                [catch {r ping} e] == 1 && [string match {BUSY*} $e]
            } else {
                fail "script did not become busy"
            }
            # The large reader's SCRIPT KILL is answered, not queued until the script ends.
            set start [clock milliseconds]
            assert_equal OK [$rr script kill]
            set waited [expr {[clock milliseconds] - $start}]
            catch {$rd read}
            $rd close
        }
        $rr close
        assert_lessthan $waited 1000
    }

    test {Large reply guard releases queued clients when switched to dry-run} {
        reset_guard yes 4096 0
        set rd [valkey_deferring_client]
        $rd get big
        $rd ping
        wait_for_condition 50 20 {
            [guard_info throttled_clients] == 1
        } else {
            fail "large reader was not queued"
        }
        set start [clock milliseconds]
        r config set large-reply-guard dry-run
        $rd read
        assert_equal PONG [$rd read]
        assert_lessthan [expr {[clock milliseconds] - $start}] 1000
        assert_equal 0 [guard_info throttled_clients]
        $rd close
    }

    test {Large reply guard checks postponed commands again after CLIENT PAUSE} {
        # 1 MB/s with a 1 MB burst: each 1 MB reply takes about 1 s to repay. Three clients
        # each read big twice; their second reads queue. They are released during the
        # pause, postponed, and must be checked again when it ends instead of all running.
        reset_guard yes 1000000 1000000
        set throttled [guard_info throttled_commands]
        set clients {}
        foreach i {1 2 3} {
            set rd [valkey_deferring_client]
            $rd get big
            $rd get big
            lappend clients $rd
        }
        wait_for_condition 50 20 {
            [guard_info throttled_clients] == 3
        } else {
            fail "second reads were not queued"
        }
        r client pause 2000 all
        foreach rd $clients {
            assert_equal $big_size [string length [$rd read]]
            assert_equal $big_size [string length [$rd read]]
            $rd close
        }
        # Three were queued before the pause, and at least two again after it.
        assert_morethan_equal [guard_info throttled_commands] [expr {$throttled + 5}]
    }

    test {Large reply guard does not let the idle timeout disconnect a waiting client} {
        reset_guard yes 4096 0
        with_config timeout 1 {
            set rd [valkey_deferring_client]
            $rd get big
            $rd ping
            wait_for_condition 50 20 {
                [guard_info throttled_clients] == 1
            } else {
                fail "large reader was not queued"
            }
            # Keep the test client active; only the queued client is idle.
            for {set i 0} {$i < 25} {incr i} {
                after 100
                r ping
            }
            set queued [guard_info throttled_clients]
            r config set large-reply-guard no
            $rd read
            set pong [$rd read]
            $rd close
        }
        assert_equal 1 $queued
        assert_equal PONG $pong
    }

    test {Large reply guard clears large-reader marks when turned off} {
        reset_guard yes 4096 0
        set rr [valkey_client]
        $rr client capa throttle
        $rr get big
        r config set large-reply-guard no
        r config set large-reply-guard yes
        # Put the fresh budget in debt from another client.
        set drain [valkey_client]
        $drain get big
        $drain close
        # rr's mark was cleared, so it is not rejected.
        assert_equal PONG [$rr ping]
        $rr close
    }

    test {large-reply-guard-max-wait-ms rejects values that would overflow} {
        assert_error "*argument must be between*" {r config set large-reply-guard-max-wait-ms 18446744073709552}
        r config set large-reply-guard-max-wait-ms 9223372036854775
        r config set large-reply-guard-max-wait-ms 0
    } {OK}

    test {Large reply guard dry-run counts would-be rejections} {
        reset_guard dry-run 4096 0
        set rr [valkey_client]
        $rr client capa throttle
        set would_reject [guard_info dry_run_would_reject]
        set rejected [guard_info rejected_commands]
        $rr get big
        assert_equal PONG [$rr ping]
        assert_morethan [guard_info dry_run_would_reject] $would_reject
        assert_equal $rejected [guard_info rejected_commands]
        $rr close
    }

    r config set large-reply-guard no
}
