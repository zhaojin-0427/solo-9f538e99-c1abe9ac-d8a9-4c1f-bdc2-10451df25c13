# GSB solo acceptance check report

- duration: 12.38s
- cases: 125 passed, 0 failed, 0 skipped (total 125)
- result: **PASS**

## Metrics

```json
{
  "loads": [
    {
      "name": "conflict-key writes",
      "count": 350,
      "concurrency": 4,
      "wall_ms": 2014.7,
      "p50_ms": 22.29,
      "p95_ms": 27.76,
      "p99_ms": 28.96,
      "max_ms": 30.06,
      "failures": 0,
      "socket_timeouts": 0,
      "client_deadline_ms": 100.0,
      "driver": "asyncio-single-thread"
    },
    {
      "name": "healthy-key read/write",
      "count": 350,
      "concurrency": 4,
      "wall_ms": 882.6,
      "p50_ms": 9.61,
      "p95_ms": 14.59,
      "p99_ms": 19.44,
      "max_ms": 20.27,
      "failures": 0,
      "socket_timeouts": 0,
      "client_deadline_ms": 100.0,
      "driver": "asyncio-single-thread"
    }
  ],
  "load_profile": {
    "count_per_class": 350,
    "deadline_ms": 100,
    "sla_p99_ms": 100,
    "concurrency": 4,
    "concurrency_source": "auto",
    "cgroup_pids_max": "256",
    "cgroup_cpu_max": "200000 100000",
    "cpu_quota_cpus": 2.0,
    "host_cpus": 12,
    "constrained_cgroup": true
  },
  "initial_504_total": 3,
  "hotfix_call_ms": 2.3,
  "big_store": {
    "count": 64,
    "size_each": 262144,
    "total_bytes": 16777216,
    "seconds": 0.4,
    "sample_entropy_bits_per_byte": 7.9975
  },
  "volume_after_big": {
    "used_bytes": 17055821,
    "used_on_disk_bytes": 17113088,
    "limit_bytes": 25165824,
    "headroom_bytes": 8110003,
    "object_files": 79,
    "key_count": 79
  },
  "stale_lease_id": "f11e513f8a144a45b300b70ec375d053",
  "gateway_rss": {
    "current_bytes": 30269440,
    "peak_bytes": 30294016,
    "peak_mib": 28.89
  },
  "volume_after_load": {
    "used_bytes": 17061538,
    "used_on_disk_bytes": 17195008,
    "limit_bytes": 25165824,
    "headroom_bytes": 8104286,
    "object_files": 98,
    "key_count": 98
  },
  "load": {
    "conflict": {
      "count": 350,
      "p99_ms": 28.96,
      "max_ms": 30.06,
      "failures": 0
    },
    "healthy": {
      "count": 350,
      "p99_ms": 19.44,
      "max_ms": 20.27,
      "failures": 0
    }
  },
  "disk_volume_bytes": 17061538,
  "final": {
    "mode": "fixed",
    "pids": {
      "gateway": 4442,
      "nodes": 4440
    },
    "volume_bytes": 17062012,
    "disk_reads": 94,
    "intercepted": 2,
    "timeouts_504_total": 2,
    "max_rss_bytes": 26411008,
    "responses": {
      "200": 104,
      "409": 1,
      "201": 5,
      "504": 2
    }
  }
}
```

## Cases

| # | result | case | detail |
|---|--------|------|--------|
| 1 | PASS | gateway /health 200 |  |
| 2 | PASS | diagnostics reports gateway PID == spawned PID | diag=4409 proc=4409 |
| 3 | PASS | diagnostics reports node PID == spawned PID | diag=4407 proc=4407 |
| 4 | PASS | diagnostics contains mode | keys=['blocked', 'blocked_keys', 'blocked_node_ids', 'blocked_nodes', 'blocked_requests', 'count_504', 'counters', 'disk_read_count', 'disk_reads', 'gateway_pid |
| 5 | PASS | diagnostics contains volume_bytes | keys=['blocked', 'blocked_keys', 'blocked_node_ids', 'blocked_nodes', 'blocked_requests', 'count_504', 'counters', 'disk_read_count', 'disk_reads', 'gateway_pid |
| 6 | PASS | diagnostics contains disk_reads | keys=['blocked', 'blocked_keys', 'blocked_node_ids', 'blocked_nodes', 'blocked_requests', 'count_504', 'counters', 'disk_read_count', 'disk_reads', 'gateway_pid |
| 7 | PASS | diagnostics contains blocked | keys=['blocked', 'blocked_keys', 'blocked_node_ids', 'blocked_nodes', 'blocked_requests', 'count_504', 'counters', 'disk_read_count', 'disk_reads', 'gateway_pid |
| 8 | PASS | diagnostics contains intercepted | keys=['blocked', 'blocked_keys', 'blocked_node_ids', 'blocked_nodes', 'blocked_requests', 'count_504', 'counters', 'disk_read_count', 'disk_reads', 'gateway_pid |
| 9 | PASS | diagnostics contains timeouts_504 | keys=['blocked', 'blocked_keys', 'blocked_node_ids', 'blocked_nodes', 'blocked_requests', 'count_504', 'counters', 'disk_read_count', 'disk_reads', 'gateway_pid |
| 10 | PASS | PUT object 201 with sha256 | status=201 body=b'{"ok":true,"key":"contract-alpha","version":1,"version_no":1,"sha256":"2127478322047f4e2d83336800bbc788db1aa12539003ef4250515f095a0a41e","size |
| 11 | PASS | GET object bytes + sha headers | status=200 |
| 12 | PASS | 1-byte key accepted | 201 b'{"ok":true,"key":"k","version":1,"version_no":2,"sha256":"ac1109c7f7fbafeea96ac1f50f731798fc579539582f3ab71b58c5fb5c420d5b","size":12,"key_id":"8254c329a9 |
| 13 | PASS | 128-byte key accepted | 201 b'{"ok":true,"key":"KKKKKKKKKKKKKKKKKKKKKKKKKKKKKKKKKKKKKKKKKKKKKKKKKKKKKKKKKKKKKKKKKKKKKKKKKKKKKKKKKKKKKKKKKKKKKKKKKKKKKKKKKKKKKKKKKKKKKKKKKKKKKKKK","versi |
| 14 | PASS | 128-byte key round-trip |  |
| 15 | PASS | 129-byte key -> 422 | status=422 |
| 16 | PASS | empty key -> 422 | status=422 b'{"error":"bad_key","message":"key must be 1..128 UTF-8 bytes, got 0","key_bytes":0,"key_limit":[1,128]}' |
| 17 | PASS | UTF-8 key round-trip write | 201 b'{"ok":true,"key":"\xe9\x94\xae-unicode-01","version":1,"version_no":4,"sha256":"8ebd1d68834cf3551b0380c1f2bb2f7a8d155fb5fd816bc08ff39c58d55228fe","size":1 |
| 18 | PASS | UTF-8 key round-trip read |  |
| 19 | PASS | 1-byte value accepted |  |
| 20 | PASS | 256KiB value accepted | status=201 body=b'{"ok":true,"key":"value-256k","version":1,"version_no":6,"sha256":"97a2fc5541dcc9c06b99b2a84c34961fa0c3af20dba3968df2f96a56c6bc00c9","size":26 |
| 21 | PASS | 256KiB value round-trip + digest |  |
| 22 | PASS | 256KiB+1 value -> 422 | status=422 |
| 23 | PASS | wrong SHA-256 -> 422 digest_mismatch | status=422 b'{"error":"digest_mismatch","message":"supplied SHA-256 does not match object bytes","expected_sha256":"00000000000000000000000000000000000000000000 |
| 24 | PASS | digest-rejected key is absent -> 404 | status=404 |
| 25 | PASS | malformed lease JSON -> 422 | status=422 |
| 26 | PASS | ttl_ms=0 -> 422 | status=422 b'{"error":"bad_ttl","message":"ttl_ms must be in [1,600000]"}' |
| 27 | PASS | bad lease mode -> 422 | status=422 |
| 28 | PASS | missing key GET -> 404 | status=404 |
| 29 | PASS | JSON envelope write 201 | 201 b'{"ok":true,"key":"envelope-1","version":1,"version_no":7,"sha256":"ee9ec72aeba92705a5a30a8c176030613706ec3b5f2252abc6783e94ec3deb65","size":15,"key_id":"9 |
| 30 | PASS | JSON envelope read round-trip | status=200 |
| 31 | PASS | shared-read delegation granted on node 1 | 201 b'{"ok":true,"lease":{"lease_id":"4165a3c3daf5432fae895154b687d4cc","lease_no":1,"mode":"read","delegation":"shared-read","keys":["lease-read-1"],"node_id": |
| 32 | PASS | lease numbers monotonic (lease_no>0, fence present) | lease={'lease_id': '4165a3c3daf5432fae895154b687d4cc', 'lease_no': 1, 'mode': 'read', 'delegation': 'shared-read', 'keys': ['lease-read-1'], 'node_id': 1, 'issu |
| 33 | PASS | read lease grant warms node: exactly one gateway disk read per key | dr0=5 dr1=6 |
| 34 | PASS | delegated read via node 200 + node cache hit | status=200 cache=hit served=node-1-cache err=None |
| 35 | PASS | repeated valid delegated reads add ZERO gateway disk reads | d1=6 d2=6 |
| 36 | PASS | second shared-read delegation on node 3 allowed | 201 b'{"ok":true,"lease":{"lease_id":"bc656679a064428db3a9ad0028dc2007","lease_no":2,"mode":"read","delegation":"shared-read","keys":["lease-read-1"],"node_id": |
| 37 | PASS | node-3 shared cache serves hit | status=200 cache=hit |
| 38 | PASS | exclusive write vs active shared reads -> 409 lease_conflict | status=409 body=b'{"error":"lease_conflict","message":"requested delegation overlaps an active exclusive/conflicting lease","conflicts":[{"lease_id":"4165a3c3da |
| 39 | PASS | fleet cache invalidation evicts jointly-held copies (>=2) | status=200 evicted=2 body=b'{"ok":true,"invalidation":{"ok":true,"evicted":2,"per_node":{"0":0,"1":1,"2":0,"3":1}}}' |
| 40 | PASS | after invalidation delegated read misses node and refills from disk | status=200 cache=miss |
| 41 | PASS | re-warmed delegated reads again add no disk reads | d3=8 d4=8 |
| 42 | PASS | write delegation granted | 201 b'{"ok":true,"lease":{"lease_id":"7afa78e04582440a9270420404af39c4","lease_no":3,"mode":"write","delegation":"exclusive-write","keys":["write-commit-1"],"no |
| 43 | PASS | write delegation stages change at node | 200 b'{"staged":true,"lease_id":"7afa78e04582440a9270420404af39c4","key":"write-commit-1","sha256":"5b2713bbf3fe5efd76ec9d4009e76288d198219954f25a9b5c60bb622c1b |
| 44 | PASS | staged change is NOT committed yet (old version served) | body=b'committed-base-v1' |
| 45 | PASS | healthy writeback/reclaim flushes staged object to disk | status=200 body=b'{"ok":true,"writeback":{"ok":true,"node_id":1,"callback_id":"cb-2bd2825c1452","reason":"client-writeback","flushed":[{"lease_id":"7afa78e04582 |
| 46 | PASS | after healthy reclaim new committed value is served | status=200 ver=2 |
| 47 | PASS | short-TTL write stages | 200 |
| 48 | PASS | lease sweep expires the TTL lease | 200 b'{"swept":[{"lease_id":"c5e7001ca0d74a9f8e5b1ec36b600325","lease_no":4,"mode":"write","delegation":"exclusive-write","keys":["expire-key"],"node_id":2,"iss |
| 49 | PASS | writeback with expired lease -> 409 | status=409 body=b'{"error":"lease_expired","message":"delegation lease has expired; staged changes were not committed","lease":{"lease_id":"c5e7001ca0d74a9f8e5b |
| 50 | PASS | timeout revocation keeps original committed version | body=b'base-expire-version' |
| 51 | PASS | lease revoke 200 | 200 |
| 52 | PASS | writeback with revoked lease -> 409 | status=409 b'{"error":"lease_revoked","message":"delegation lease was revoked","lease":{"lease_id":"50b025d588a040d18a77035eaacbcdd4","lease_no":5,"mode":"write |
| 53 | PASS | revoked staging never reaches disk |  |
| 54 | PASS | node0 multi-key read delegation | 201 b'{"ok":true,"lease":{"lease_id":"1854b78948f543ab807f3b0ece5fec44","lease_no":6,"mode":"read","delegation":"shared-read","keys":["blk-r1","blk-r2"],"node_i |
| 55 | PASS | node0 multi-key write delegation | 201 b'{"ok":true,"lease":{"lease_id":"aa183a8170544c53a1315659baf6b354","lease_no":7,"mode":"write","delegation":"exclusive-write","keys":["blk-w1","blk-w2"],"n |
| 56 | PASS | stage blk-w1 on blocked node | 200 b'{"staged":true,"lease_id":"aa183a8170544c53a1315659baf6b354","key":"blk-w1","sha256":"c6c3829583b57a8c2971beec50a99b06d70da0cf9a118da3f55bfeaffdb8bb25","s |
| 57 | PASS | stage blk-w2 on blocked node | 200 b'{"staged":true,"lease_id":"aa183a8170544c53a1315659baf6b354","key":"blk-w2","sha256":"a65cd42dfa44f0e1f6b87313d735a1eb2d213a697feed75c2a31c4f7c0ac2844","s |
| 58 | PASS | blockage armed (hung reclaim callback on node 0) | 201 b'{"ok":true,"blockage":{"id":"blk-79071cdebd","node_id":0,"keys":["blk-r1","blk-r2","blk-w1","blk-w2"],"lease_ids":["1854b78948f543ab807f3b0ece5fec44","aa1 |
| 59 | PASS | diagnostics shows blocked node 0 and its 4 keys | nodes=[0] keys=['blk-r1', 'blk-r2', 'blk-w1', 'blk-w2'] |
| 60 | PASS | diagnostics reports two PIDs during blockage | pids={'gateway': 4409, 'nodes': 4407} |
| 61 | PASS | diagnostics non-blocking (<1000ms per call) | avg=3.2ms |
| 62 | PASS | initial blockage: missing-read -> 504 | status=504 body=b'{"error":"gateway_stall","message":"storage gateway stalled by a hung node reclaim callback","blockage_id":"blk-79071cdebd","node_id":0,"block |
| 63 | PASS | initial blockage: missing-create -> 504 | status=504 body=b'{"error":"gateway_stall","message":"storage gateway stalled by a hung node reclaim callback","blockage_id":"blk-79071cdebd","node_id":0,"block |
| 64 | PASS | initial blockage: conflict-write -> 504 | status=504 body=b'{"error":"gateway_stall","message":"storage gateway stalled by a hung node reclaim callback","blockage_id":"blk-79071cdebd","node_id":0,"block |
| 65 | PASS | validation (digest) still returns 422 during blockage | status=422 |
| 66 | PASS | 504 counter advanced by the blocked traffic | from 0 to 3 |
| 67 | PASS | interception counter advanced | from 0 to 3 |
| 68 | PASS | in-flight requests are parked at the coordination gate | waiters=10 |
| 69 | PASS | online hotfix 200, mode=fixed | status=200 body=b'{"ok":true,"mode":"fixed","pids":{"gateway":4409,"nodes":4407},"blockage":{"id":"blk-79071cdebd","node_id":0,"keys":["blk-r1","blk-r2","blk-w1 |
| 70 | PASS | 10 in-flight requests completed after hotfix WITHOUT resend | statuses=200,200,200,200,200,200,200,200,200,200 fix_call=2ms |
| 71 | PASS | hung node-0 reclaim completed healthy and flushed 2 staged keys | last_reclaim={"callback_id": "cb-hang-c99f8b3e82", "ok": true, "reason": "initial-mode-hung-callback", "at_ms": 1796947204740, "flushed": [{"lease_id": "aa183a8 |
| 72 | PASS | hotfix reclaim persisted staged value for blk-w1 | status=200 body=b'blk-w1-committed-by-hotfix-reclaim' |
| 73 | PASS | hotfix reclaim persisted staged value for blk-w2 | status=200 body=b'blk-w2-committed-by-hotfix-reclaim' |
| 74 | PASS | blocked read key blk-r1 still served after hotfix |  |
| 75 | PASS | blocked read key blk-r2 still served after hotfix |  |
| 76 | PASS | hotfix keeps both PIDs unchanged | before={'gateway': 4409, 'nodes': 4407} after={'gateway': 4409, 'nodes': 4407} |
| 77 | PASS | system is in fixed mode for the hotfix workload | mode=fixed |
| 78 | PASS | stored 64 x 256KiB high-entropy objects | 0.40s, sample Shannon H=7.997 bits/byte |
| 79 | PASS | all 64 big objects read back with matching SHA-256 | bad=[] verify=0.08s |
| 80 | PASS | gateway volume occupancy <= 24 MiB after 16 MiB of objects | used=17055821 bytes (16.27 MiB), limit=24 MiB |
| 81 | PASS | node2 multi-key READ delegation over 8 healthy keys | 201 b'{"ok":true,"lease":{"lease_id":"1f12ffdfd86441baa8915389a1956d77","lease_no":8,"mode":"read","delegation":"shared-read","keys":["health-00","health-01","h |
| 82 | PASS | node2 multi-key WRITE delegation over 8 conflict keys | 201 b'{"ok":true,"lease":{"lease_id":"f11e513f8a144a45b300b70ec375d053","lease_no":9,"mode":"write","delegation":"exclusive-write","keys":["conflict-00","confli |
| 83 | PASS | node2 write delegation holds staged conflict change | 200 |
| 84 | PASS | shared caches jointly held on node1+node3 | 201/201 |
| 85 | PASS | joint healthy shared caches invalidated first (>=6 entries) | evicted=6 per_node={'0': 0, '1': 3, '2': 0, '3': 3} |
| 86 | PASS | post-invalidation delegated read observes cache miss | status=200 cache=miss |
| 87 | PASS | node 2 suspended | 200 b'{"ok":true,"node":{"node_id":2,"hung":false,"hang_keys":[],"suspended":true,"cache_entries":8,"staged_entries":1,"cache_bytes":140,"leases":[{"lease_id":" |
| 88 | PASS | diagnostics lists suspended node 2 | suspended=[2] |
| 89 | PASS | reads through suspended node fail fast with 503 while gateway stays up | status=503 body=b'{"error":"node_suspended","message":"node 2 is suspended","node_id":2}' |
| 90 | PASS | direct gateway read of healthy key unaffected by suspended node |  |
| 91 | PASS | conflict-key writes: 350 ops (concurrency 4), zero failures (deadline 100ms) | failures=0 sample=[] |
| 92 | PASS | conflict-key writes: p99 latency <= 100ms | p99=28.96 max=30.06 |
| 93 | PASS | healthy-key read/write: 350 ops (concurrency 4), zero failures (deadline 100ms) | failures=0 sample=[] |
| 94 | PASS | healthy-key read/write: p99 latency <= 100ms | p99=19.44 max=20.27 |
| 95 | PASS | all conflict/healthy keys readable with valid digest after load | bad=[] |
| 96 | PASS | gateway peak RSS <= 64 MiB | peak=28.89 MiB current=28.87 MiB |
| 97 | PASS | volume still <= 24 MiB after 700 load ops | used=16.27 MiB |
| 98 | PASS | diagnostics responsive after load |  |
| 99 | PASS | restart spawned fresh gateway PID | pre=4409 post=4442 |
| 100 | PASS | restart spawned fresh node PID | pre=4407 post=4440 |
| 101 | PASS | 64 big objects survive original-volume restart | bad=[] |
| 102 | PASS | 25 tracked key values survive restart | mismatch=[] |
| 103 | PASS | volume meta fence epoch persisted and advanced on reboot | fence_epoch=2 |
| 104 | PASS | volume files on disk: all 64 big objects present by key id | missing=[] |
| 105 | PASS | volume directory on disk <= 24 MiB | bytes=17061538 (16.27 MiB) |
| 106 | PASS | writeback with post-recovery unknown/stale lease -> 409 (fencing) | status=409 body=b'{"error":"unknown_lease","message":"unknown lease f11e513f8a144a45b300b70ec375d053 (recovery/fencing)"}' |
| 107 | PASS | new read delegation after restart works | 201 b'{"ok":true,"lease":{"lease_id":"5ef5cda4ddce40198626cf1ef98069a2","lease_no":12,"mode":"read","delegation":"shared-read","keys":["big-000"],"node_id":1,"i |
| 108 | PASS | post-restart delegated read serves 256KiB object via node | status=200 cache=hit |
| 109 | PASS | diagnostics fence epoch persisted and advanced (>=2) | fence=2 |
| 110 | PASS | rollback scenario: stage on node0 write lease | 200 |
| 111 | PASS | rollback to initial mode 200 and re-arms blockage | 200 b'{"ok":true,"mode":"initial","pids":{"gateway":4442,"nodes":4440},"blockage":{"id":"blk-ddb3f08461","node_id":0,"keys":["rb-conflict","rb-health"],"lease_i |
| 112 | PASS | rollback diagnostics: mode=initial, blocked node0+keys | mode=initial blocked=[{'id': 'blk-ddb3f08461', 'node_id': 0, 'keys': ['rb-conflict', 'rb-health'], 'lease_ids': ['e1a16370a9354dd082e92f9458d6e82a', 'ea19aaa991 |
| 113 | PASS | rollback does NOT change either PID | before={'gateway': 4442, 'nodes': 4440} after={'gateway': 4442, 'nodes': 4440} |
| 114 | PASS | rollback reproduces 504 on missing-key read | status=504 body=b'{"error":"gateway_stall","message":"storage gateway stalled by a hung node reclaim callback","blockage_id":"blk-ddb3f084' |
| 115 | PASS | rollback reproduces 504 on key write | status=504 body=b'{"error":"gateway_stall","message":"storage gateway stalled by a hung node reclaim callback","blockage_id":"blk-ddb3f084' |
| 116 | PASS | 504 counter grows again after rollback | from 0 to 2 |
| 117 | PASS | PIDs still unchanged after reproduced 504s | pids={'gateway': 4442, 'nodes': 4440} |
| 118 | PASS | rollback leaves new rb-conflict value committed on disk | disk file differs |
| 119 | PASS | rollback leaves all 64 big objects on disk | missing=[] |
| 120 | PASS | volume remains within 24 MiB after rollback | 16.27 MiB |
| 121 | PASS | second hotfix after rollback -> fixed | 200 |
| 122 | PASS | second hotfix keeps both PIDs identical | pids={'gateway': 4442, 'nodes': 4440} vs {'gateway': 4442, 'nodes': 4440} |
| 123 | PASS | rollback retained new value; hotfix flush landed staged value | status=200 body=b'rb-conflict-staged-through-rollback-callback' |
| 124 | PASS | rollback retained healthy key value |  |
| 125 | PASS | big object still served after rollback/hotfix cycle |  |
