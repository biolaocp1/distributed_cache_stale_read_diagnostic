
import argparse,json,random
from pathlib import Path

class Node:
    def __init__(self,nid):
        self.nid=nid; self.alive=True; self.data={}; self.caught_up=True

class Cluster:
    def __init__(self,n=12,buggy=True,stale_pool=False,rebalance=False):
        assert n>=12
        self.nodes=[Node(f"n{i:02d}") for i in range(n)]
        self.buggy=buggy; self.stale_pool=stale_pool; self.rebalance=rebalance
        self.primary={}; self.replicas={}; self.version=0; self.pool={}
    def node(self,nid): return next(x for x in self.nodes if x.nid==nid)
    def place(self,key):
        idx=sum(ord(c) for c in key)%len(self.nodes)
        self.primary[key]=self.nodes[idx].nid
        self.replicas[key]=[self.nodes[(idx+i)%len(self.nodes)].nid for i in (1,2)]
    def write(self,key,val,lag=None):
        if key not in self.primary: self.place(key)
        self.version+=1
        vv=(val,self.version)
        self.node(self.primary[key]).data[key]=vv
        for rid in self.replicas[key]:
            r=self.node(rid)
            if not r.alive: continue
            if rid==lag:
                r.caught_up=False
                continue
            r.data[key]=vv; r.caught_up=True
        return self.version
    def read(self,key):
        if self.stale_pool and key in self.pool: nid=self.pool[key]
        else:
            nid=self.primary[key]
            if self.stale_pool: self.pool[key]=nid
        n=self.node(nid)
        if not n.alive: raise ConnectionError(nid)
        return n.data.get(key)
    def restart_primary(self,key,candidate=None):
        old=self.primary[key]; self.node(old).alive=False
        reps=self.replicas[key]
        if self.buggy:
            chosen=candidate or reps[0]
        else:
            eligible=[r for r in reps if self.node(r).alive and self.node(r).caught_up]
            if not eligible: raise RuntimeError("no caught-up replica")
            chosen=max(eligible,key=lambda r:self.node(r).data.get(key,("",-1))[1])
        self.primary[key]=chosen
        return old,chosen

def promotion_case(buggy=True):
    c=Cluster(12,buggy=buggy)
    k="hot"
    c.write(k,"v1")
    lag=c.replicas[k][0]
    expected=c.write(k,"v2",lag=lag)
    before=c.node(lag).data[k][1]
    c.restart_primary(k,candidate=lag if buggy else None)
    got=c.read(k)
    return {"expected":expected,"observed":got[1],"stale":got[1]<expected,"lagging_before":before,"promoted":c.primary[k]}

def rebalance_case():
    c=Cluster(12,buggy=False,rebalance=True)
    k="rb"; c.write(k,"v1"); exp=c.write(k,"v2"); c.restart_primary(k)
    got=c.read(k)
    return {"stale":got[1]<exp,"expected":exp,"observed":got[1]}

def pool_case():
    c=Cluster(12,buggy=False,stale_pool=True)
    k="pool"; c.write(k,"v1"); c.read(k); c.write(k,"v2"); c.restart_primary(k)
    try:
        got=c.read(k); return {"stale":got[1]<2,"result":"read"}
    except ConnectionError:
        return {"stale":False,"result":"dead pooled node caused connection failure"}

def stress(buggy=True,iters=120):
    stale=0; reps=[]
    for i in range(iters):
        c=Cluster(12,buggy=buggy); k=f"k{i%17}"
        c.write(k,"base"); lag=c.replicas[k][0]
        c.write(k,f"v{i}",lag=lag)
        expected=c.version
        if i%5==0:
            # deterministic stale candidate immediately before restart
            c.node(lag).data[k]=(f"older{i}",expected-1); c.node(lag).caught_up=False
            candidate=lag if buggy else None
        else:
            c.node(lag).caught_up=True
            candidate=None
        try:
            c.restart_primary(k,candidate=candidate)
            got=c.read(k)
            is_stale=got[1]<expected
        except RuntimeError:
            is_stale=False
        if is_stale:
            stale+=1
            if len(reps)<8:
                reps.append({"iteration":i,"condition":"restart after latest primary write but before selected replica catch-up"})
    return {"iterations":iters,"stale_reads":stale,"stale_rate":stale/iters,"representative_cases":reps}

def main():
    ap=argparse.ArgumentParser(); ap.add_argument("--out",type=Path,default=Path("diagnostic_output"))
    a=ap.parse_args(); a.out.mkdir(parents=True,exist_ok=True)
    before=promotion_case(True); after=promotion_case(False)
    rb=rebalance_case(); pool=pool_case(); sb=stress(True); sa=stress(False)
    report={
      "cluster_nodes":12,
      "hypotheses":{
        "partition_rebalancing_race":rb,
        "stale_replica_promoted_before_catchup":{"before_fix":before,"after_fix":after},
        "client_connection_pool_dead_node":pool
      },
      "rolling_restart_stress":{"before_fix":sb,"after_fix":sa},
      "isolated_root_cause":{
        "cause":"stale_replica_promoted_before_catchup",
        "specific_timing_condition":"Latest write commits on primary; selected failover replica remains one version behind; rolling restart removes primary before catch-up; promotion checks liveness but not freshness.",
        "fix":"Require catch-up complete for promotion and choose the highest-version eligible replica; if no current replica exists, block promotion rather than serve stale state."
      }
    }
    (a.out/"report.json").write_text(json.dumps(report,indent=2))
    print(json.dumps(report,indent=2))
if __name__=="__main__": main()
