
from cache_diag import promotion_case,rebalance_case,pool_case,stress,Cluster

def test_original_race_is_reliable():
    r=promotion_case(True); assert r["stale"] and r["observed"]<r["expected"]

def test_fix_blocks_stale_promotion():
    r=promotion_case(False); assert not r["stale"] and r["observed"]==r["expected"]

def test_rebalance_alone_not_stale():
    assert not rebalance_case()["stale"]

def test_dead_pool_not_stale():
    r=pool_case(); assert not r["stale"] and "connection failure" in r["result"]

def test_stress_only_before_fix():
    assert stress(True,100)["stale_reads"]>0
    assert stress(False,100)["stale_reads"]==0

def test_twelve_nodes_minimum():
    assert len(Cluster(12).nodes)>=12

def test_safe_promotion_avoids_lagging_replica():
    c=Cluster(12,buggy=False); c.write("k","v1"); lag=c.replicas["k"][0]
    c.write("k","v2",lag=lag); c.restart_primary("k")
    assert c.primary["k"]!=lag and c.read("k")[1]==2
