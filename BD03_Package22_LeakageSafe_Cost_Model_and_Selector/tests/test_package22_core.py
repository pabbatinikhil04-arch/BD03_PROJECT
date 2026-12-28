import sys, unittest
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
from package22_core import (FEATURES, STRATEGIES, make_features, fit_ridge, predict_ridge,
    spearman, run_loco, selector_metrics, validate_inputs)


def feature(i, cohort):
    return {"workload": f"w{i}", "cohort": cohort, "input_rows": 1000+i*100,
        "estimated_join_rows": 500+i*200, "join_arity": 3+(i%2), "output_groups": 50+i*4,
        "max_to_mean_join_rows": 1.5+i*.2, "group_by_key": "info_type_id" if i%2 else "keyword_id"}


def fixture():
    fs=[]; ss=[]; cs=[]
    cohorts=["LOW_EXPANSION"]*6+["MID_EXPANSION"]*6+["HIGH_EXPANSION"]*6
    for i,c in enumerate(cohorts):
        f=feature(i,c); fs.append(f)
        for j,s in enumerate(STRATEGIES):
            # Deterministic target with strategy-specific offset and feature response.
            t=0.2 + j*.035 + (i+1)*.002 + (i%3)*.004
            ss.append({"workload":f["workload"],"strategy":s,"median_runtime_seconds":str(t)})
            cs.append({"workload":f["workload"],"strategy":s,"correctness":"PASS","mismatched_groups":"0"})
    return fs,ss,cs


class Package22Tests(unittest.TestCase):
    def test_make_features_excludes_runtime_and_telemetry(self):
        f=make_features(feature(0,"LOW_EXPANSION"))
        self.assertEqual(set(f),set(FEATURES))
        self.assertNotIn("median_runtime_seconds",f)

    def test_negative_feature_rejected(self):
        r=feature(0,"LOW_EXPANSION"); r["input_rows"]=-1
        with self.assertRaises(ValueError): make_features(r)

    def test_ridge_fit_predict_positive(self):
        rows=[]
        for i in range(10): rows.append({**make_features(feature(i,"LOW_EXPANSION")),"median_runtime_seconds":0.1+i*.01})
        model=fit_ridge(rows)
        self.assertGreater(predict_ridge(model,make_features(feature(11,"LOW_EXPANSION"))),0)

    def test_ridge_rejects_too_few_rows(self):
        row={**make_features(feature(0,"LOW_EXPANSION")),"median_runtime_seconds":0.2}
        with self.assertRaises(ValueError): fit_ridge([row])

    def test_spearman_perfect(self):
        self.assertAlmostEqual(spearman([1,2,3,4],[2,4,6,8]),1.0)

    def test_spearman_reverse(self):
        self.assertAlmostEqual(spearman([1,2,3],[3,2,1]),-1.0)

    def test_loco_split_and_prediction_counts(self):
        fs,ss,_=fixture(); p,s,f,c=run_loco(fs,ss)
        self.assertEqual(len(p),90); self.assertEqual(len(s),18); self.assertEqual(len(f),3)
        self.assertEqual(len(c),3*5*7)

    def test_loco_fits_exclude_holdout_cohort(self):
        fs,ss,_=fixture(); _,pred,folds,_=run_loco(fs,ss)
        self.assertTrue(all(r["training_workload_count"]==12 for r in folds))
        self.assertEqual({r["held_out_cohort"] for r in pred},{"LOW_EXPANSION","MID_EXPANSION","HIGH_EXPANSION"})

    def test_heldout_target_changes_do_not_change_heldout_predictions(self):
        fs,ss,_=fixture(); pred1,_,_,_=run_loco(fs,ss)
        changed=[dict(r) for r in ss]
        for r in changed:
            if r["workload"].startswith("w00"):
                r["median_runtime_seconds"] = str(float(r["median_runtime_seconds"])*9.0)
        pred2,_,_,_=run_loco(fs,changed)
        def held(pred):
            return {(r["workload"],r["strategy"]):r["predicted_runtime_seconds"] for r in pred if r["held_out_cohort"]=="LOW_EXPANSION"}
        self.assertEqual(held(pred1),held(pred2))

    def test_selector_metrics_regret(self):
        rows=[{"selected_strategy":"A","actual_winner":"A","selected_regret_pct":0.0},
              {"selected_strategy":"B","actual_winner":"A","selected_regret_pct":5.0}]
        m=selector_metrics(rows)
        self.assertEqual(m["exact_winner_accuracy_pct"],50.0)
        self.assertEqual(m["within_10pct_pct"],100.0)
        baseline=[{"training_policy_strategy":"A","actual_winner":"A","training_policy_regret_pct":0.0},
                  {"training_policy_strategy":"B","actual_winner":"A","training_policy_regret_pct":5.0}]
        bm=selector_metrics(baseline,strategy_key="training_policy_strategy",regret_key="training_policy_regret_pct")
        self.assertEqual(bm["exact_winner_accuracy_pct"],50.0)

    def test_constants_have_five_strategies_and_seven_features(self):
        self.assertEqual(len(STRATEGIES),5); self.assertEqual(len(FEATURES),7)

    def test_input_validator_rejects_untrusted_summary(self):
        errors=validate_inputs({"status":"FAIL"},[],[],[],[],[],[])
        self.assertTrue(any("status" in x for x in errors))

if __name__ == "__main__": unittest.main(verbosity=2)
