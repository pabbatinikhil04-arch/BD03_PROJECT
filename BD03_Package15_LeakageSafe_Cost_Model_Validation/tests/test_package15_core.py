import csv, json, math, tempfile, unittest, os, subprocess, sys
from pathlib import Path
from package15_core import (make_features, fit_ridge, predict_ridge, run_loco,
    validate_inputs, build_training_dataset, build_telemetry_quality, build_leakage_audit, policy_metrics, write_csv)

class Package15Tests(unittest.TestCase):
    def setUp(self):
        self.features=[]; self.summaries=[]; self.correctness=[]; self.telemetry=[]; self.mapping=[]; self.validation=[]
        for cohort in ["LOW_EXPANSION","MID_EXPANSION","HIGH_EXPANSION"]:
            for template, arity, key, base in [("3WAY_INFO_TYPE",3,"info_type_id",.18),("3WAY_KEYWORD",3,"keyword_id",.19),("3WAY_COMPANY",3,"company_id",.17),("4WAY_INFO_TYPE",4,"info_type_id",.16),("4WAY_KEYWORD",4,"keyword_id",.17),("4WAY_COMPANY",4,"company_id",.15)]:
                name=f"{template}__{cohort}"
                self.features.append({"workload":name,"cohort":cohort,"join_arity":arity,"group_by_key":key,"input_rows":"1000","estimated_join_rows":str(5000+(cohort=="HIGH_EXPANSION")*10000),"max_to_mean_join_rows":"2.0","output_groups":"12","selected_movie_ids":"8"})
                for i,strategy in enumerate(["DEFAULT","AQE","BROADCAST","REPARTITION","SALTED"]):
                    y=base*(1.0+i*.18) * (1.0+([0,.02,.03,.01,.04][["LOW_EXPANSION","MID_EXPANSION","HIGH_EXPANSION"].index(cohort)]))
                    if strategy=="AQE": y=base*.95
                    self.summaries.append({"workload":name,"cohort":cohort,"strategy":strategy,"measured_runs":"5","median_runtime_seconds":str(y),"all_correct":"True","output_checksum":"abc"})
                    self.correctness.append({"workload":name,"strategy":strategy,"correctness":"PASS","mismatched_groups":"0","candidate_checksum":"abc"})
                    self.telemetry.append({"workload":name,"cohort":cohort,"strategy":strategy,"all_actions_mapped":"True", **{k:"0" for k in ["median_executor_run_time_ms","median_executor_cpu_time_ms","median_jvm_gc_time_ms","median_shuffle_read_bytes","median_shuffle_write_bytes","median_memory_bytes_spilled","median_disk_bytes_spilled","median_input_bytes","median_output_bytes","median_peak_execution_memory_max_bytes","median_task_max_to_median_run_time_ratio","median_shuffle_fetch_wait_time_ms","median_shuffle_write_time_ms"]}})
        for i in range(540): self.mapping.append({"mapping_status":"PASS"})
        for i in range(5): self.validation.append({"passed":"True"})

    def test_preexecution_features_are_finite(self):
        x=make_features(self.features[0]); self.assertEqual(len(x),7); self.assertTrue(all(math.isfinite(v) for v in x.values()))

    def test_ridge_prediction_positive(self):
        train=[]
        for i in range(10):
            f=make_features(self.features[i]); train.append({**f,"median_runtime_seconds":.1+i*.01})
        m=fit_ridge(train); y=predict_ridge(m,make_features(self.features[0])); self.assertGreater(y,0)

    def test_grouped_loco_no_cohort_leak(self):
        p,s,folds,models=run_loco(self.features,self.summaries)
        self.assertEqual(len(p),90); self.assertEqual(len(s),18); self.assertEqual(len(folds),3); self.assertEqual(len(models),15)
        for fold in folds:
            self.assertEqual(fold["training_workloads"],12); self.assertEqual(fold["test_workloads"],6)

    def test_policy_metrics(self):
        m=policy_metrics([{"selected_strategy":"AQE","actual_winner":"AQE","selected_regret_pct":0.0}])
        self.assertEqual(m["exact_winner_accuracy_pct"],100.0); self.assertEqual(m["within_10pct_pct"],100.0)

    def test_input_validation_accepts_complete_data(self):
        self.assertEqual(validate_inputs(self.features,self.summaries,self.correctness,self.telemetry,self.mapping,self.validation),[])

    def test_input_validation_rejects_missing_mapping(self):
        self.assertTrue(validate_inputs(self.features,self.summaries,self.correctness,self.telemetry,self.mapping[:-1],self.validation))

    def test_training_dataset_excludes_postexec(self):
        rows=build_training_dataset(self.features,self.summaries)
        self.assertEqual(len(rows),90)
        self.assertFalse(any("shuffle" in k or "executor" in k or "memory" in k for k in rows[0]))

    def test_leakage_audit_marks_runtime_target(self):
        rows=build_leakage_audit(); runtime=[r for r in rows if r["field"]=="median_runtime_seconds"][0]
        self.assertEqual(runtime["role"],"SUPERVISED_TARGET"); self.assertFalse(runtime["included_in_model"])

    def test_zero_telemetry_marked_for_review(self):
        rows=build_telemetry_quality(self.telemetry)
        self.assertTrue(all(r["variation_status"]=="CONSTANT_OR_ZERO_REVIEW" for r in rows))

    def test_checksum_mismatch_rejected(self):
        bad=[dict(x) for x in self.correctness]; bad[0]["candidate_checksum"]="different"
        self.assertTrue(validate_inputs(self.features,self.summaries,bad,self.telemetry,self.mapping,self.validation))

    def test_end_to_end_pipeline_writes_artifacts(self):
        package_dir = Path(__file__).resolve().parents[1]
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp); inp=root/"p14"; out=root/"out"; inp.mkdir()
            write_csv(inp/"workload_features.csv", self.features)
            write_csv(inp/"multiway_benchmark_summary.csv", self.summaries)
            write_csv(inp/"multiway_correctness_validation.csv", self.correctness)
            write_csv(inp/"strategy_cost_component_profiles.csv", self.telemetry)
            write_csv(inp/"event_metrics_mapping_audit.csv", self.mapping)
            write_csv(inp/"event_metrics_validation.csv", self.validation)
            (inp/"package14_summary.json").write_text(json.dumps({"status":"PASS_PACKAGE14_JOB_OPERATOR_COST_TELEMETRY"}), encoding="utf-8")
            env=os.environ.copy(); env.update({"BD03_PROJECT_ROOT":str(root),"BD03_PACKAGE15_INPUT":str(inp),"BD03_PACKAGE15_OUT":str(out),"PYTHONPATH":str(package_dir/"scripts")})
            proc=subprocess.run([sys.executable,"scripts/package15_pipeline.py"],cwd=package_dir,env=env,text=True,capture_output=True)
            self.assertEqual(proc.returncode,0,msg=proc.stdout+"\n"+proc.stderr)
            for name in ["cost_model_training_dataset.csv","loco_cost_model_predictions.csv","loco_selector_predictions.csv","loco_fold_summary.csv","model_error_by_strategy_and_fold.csv","telemetry_diagnostic_dataset.csv","telemetry_quality_audit.csv","feature_leakage_audit.csv","package15_summary.json","package15_report.txt"]:
                self.assertTrue((out/name).is_file(),name)
            summary=json.loads((out/"package15_summary.json").read_text())
            self.assertEqual(summary["workload_count"],18)
            self.assertEqual(summary["strategy_training_rows"],90)
            self.assertFalse(summary["postexecution_telemetry_used_as_predictor"])

if __name__=="__main__": unittest.main()
