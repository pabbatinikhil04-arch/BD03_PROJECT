import math
from package6_selector import feature_vector, ridge_fit, ridge_predict, ranks, spearman


def sample(strategy="NO_CHANGE", y=2.0):
    return {
        "strategy":strategy,"estimated_shuffle_bytes_proxy":"1000","estimated_cpu_work_proxy":"100",
        "estimated_broadcast_replication_bytes":"0","estimated_imbalance_proxy":"2",
        "estimated_frequency":"200","estimated_frequency_share":"0.2","dataset_rows":"1000",
        "dataset_hhi":"0.01","dataset_top1_share":"0.3","actual_median_seconds":str(y),
        "dataset":"zipf-1.0","key":"k1"
    }


def test_feature_vector_preexecution_only():
    x,n=feature_vector(sample("SALTING"))
    assert len(x)==len(n) and len(x)==12 and all(math.isfinite(v) for v in x)


def test_strategy_one_hot():
    x,n=feature_vector(sample("BROADCAST"))
    d=dict(zip(n,x))
    assert d["strategy_broadcast"]==1 and d["strategy_salting"]==0


def test_ridge_fit_predict_positive():
    rows=[sample("NO_CHANGE",2),sample("BROADCAST",1),sample("SALTING",3),sample("SPLIT",4),sample("NO_CHANGE",2.2)]
    x=[feature_vector(r)[0] for r in rows]
    y=[math.log(float(r["actual_median_seconds"])) for r in rows]
    p=ridge_predict(ridge_fit(x,y,1.0),x)
    assert len(p)==5 and all(v>0 and math.isfinite(v) for v in p)


def test_rank_ties_are_average():
    assert ranks([1,1,3])==[1.5,1.5,3.0]


def test_spearman_perfect_order():
    assert abs(spearman([1,2,3],[10,20,30])-1.0)<1e-12


def test_spearman_constant_returns_nan():
    assert math.isnan(spearman([1,1,1],[1,2,3]))


if __name__=="__main__":
    tests=[v for k,v in globals().items() if k.startswith("test_")]
    for t in tests: t(); print("PASS",t.__name__)
    print(f"{len(tests)} tests passed")
