import sys, tempfile, unittest, json, io, contextlib
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'scripts'))
from final_demo import latest_run, load_json, pct, main

class FinalDemoTests(unittest.TestCase):
    def test_latest_run_sorted(self):
        with tempfile.TemporaryDirectory() as td:
            p=Path(td); (p/'x').mkdir(); (p/'x'/'run_20260101').mkdir(); (p/'x'/'run_20261226').mkdir()
            self.assertEqual(latest_run.__globals__['ROOT'], Path.cwd())
            # Exercise the same lexical ordering contract via a temporary project root.
            old=latest_run.__globals__['ROOT']; latest_run.__globals__['ROOT']=p
            try: self.assertEqual(latest_run('x').name, 'run_20261226')
            finally: latest_run.__globals__['ROOT']=old
    def test_missing_path(self):
        self.assertIsNone(latest_run('this_path_does_not_exist_bd03'))
    def test_json_read(self):
        with tempfile.TemporaryDirectory() as td:
            p=Path(td)/'a.json'; p.write_text('{"ok":true}')
            self.assertEqual(load_json(p), {'ok':True})
    def test_bad_json(self):
        with tempfile.TemporaryDirectory() as td:
            p=Path(td)/'a.json'; p.write_text('{bad')
            self.assertIsNone(load_json(p))
    def test_pct(self):
        self.assertEqual(pct(4.5), '4.50%')
        self.assertEqual(pct(None), 'n/a')

    def test_main_reports_all_packages(self):
        with tempfile.TemporaryDirectory() as td:
            root=Path(td)
            fixtures={
                'bpag_fidelity_reproduction_v1': ('package20_summary.json', {'status':'PASS','correctness_rows':16,'correctness_failures':0,'load_conservation_failures':0,'paper_fidelity_status':'NOT_A_FULL_PAPER_REPRODUCTION'}),
                'integrated_strategy_feasibility_v1': ('package21_summary.json', {'status':'PASS','workloads':4,'correctness_checks':16,'correctness_failures':0,'scope':'SYNTHETIC_ONLY'}),
                'package22_cost_model_selector_v1': ('package22_summary.json', {'status':'PASS','loco_model_selector_metrics':{'exact_winner_accuracy_pct':55.56,'within_10pct_pct':66.67,'mean_regret_pct':4.796},'training_only_global_policy_metrics':{'exact_winner_accuracy_pct':77.78,'within_10pct_pct':100,'mean_regret_pct':.788},'evaluator_targets':{'selector':'NOT_MET'}}),
                'package23_catalyst_statistics_v1': ('package23_summary.json', {'status':'PASS','friedman':{'statistic':55.778,'p_value':2.23e-11},'average_strategy_ranks':{'AQE':1.278},'catalyst_status':'PASS_READ_ONLY_HOOK_OBSERVED','catalyst_extension_mode':'READ_ONLY','scale_status':'PASS'}),
            }
            for folder,(filename,summary) in fixtures.items():
                run=root/'results'/folder/'run_20261226_000000'; run.mkdir(parents=True)
                (run/filename).write_text(json.dumps(summary))
            old=main.__globals__['ROOT']; main.__globals__['ROOT']=root
            stream=io.StringIO()
            try:
                with contextlib.redirect_stdout(stream): result=main()
            finally: main.__globals__['ROOT']=old
            self.assertEqual(result,0)
            self.assertIn('FINAL DEMO INVENTORY: PASS', stream.getvalue())
            self.assertIn('55.56', stream.getvalue())

if __name__ == '__main__': unittest.main()
