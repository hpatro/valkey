set testmodule [file normalize tests/modules/blockedclient.so]

start_server {tags {"modules large-reply-guard"}} {
    r module load $testmodule

    proc guard_info {field} {
        getInfoProperty [r info throttling] large_reply_guard_$field
    }

    test {Large reply guard charges a module reply sent after RM_BlockClient} {
        set big_size 1048576
        r set big [string repeat x $big_size]
        r config set large-reply-guard-threshold 65536
        r config set large-reply-guard-bytes-per-sec 4096
        r config set large-reply-guard yes
        set rr [valkey_client]
        $rr client capa throttle
        set charged [guard_info charged_commands]
        # do_bg_rm_call blocks the client and replies from a background thread.
        assert_equal $big_size [string length [$rr do_bg_rm_call get big]]
        assert_equal [expr {$charged + 1}] [guard_info charged_commands]
        # The client is now a large reader and the budget is in debt.
        assert_error {THROTTLED*} {$rr ping}
        $rr close
        r config set large-reply-guard no
    } {OK}
}
