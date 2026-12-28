# BD-03 Package 24 — Final Report, Presentation and Live Demo

This is the final evidence-based handoff package for BD-03. It assembles the report, 15-minute presentation, speaker notes, live-demo guide and machine-readable evidence/compliance registers.

## Contents
- `report/BD03_Final_Research_Report.docx` — paper-section research report and completion assessment.
- `presentation/BD03_15_Minute_Presentation.pptx` — 12-slide presentation.
- `demo/LIVE_DEMO_GUIDE.md` — exact 15-minute live demo steps and result paths.
- `demo/SPEAKER_NOTES.md` — slide-by-slide presenter notes.
- `scripts/final_demo.py` — read-only inventory of existing Package 20–23 outputs.
- `run_final_demo.sh` — WSL launcher; discovers Python 3 automatically.
- `evidence/*.csv` — summary evidence, evaluator gates, compliance matrix and result folder index.

## Run the demo
From the project root in WSL:
```bash
bash BD03_Package24_Final_Report_Presentation_Demo/run_final_demo.sh
```

## Important scope statements
- Package 21 is a synthetic logical join-pair allocation/feasibility analysis, not a SQL runtime benchmark.
- Package 20 is an adapted BPAG-R audit, not a full paper reproduction or a custom Spark shuffle partitioner.
- Package 22 cost-model MAPE passed, but runtime Spearman, LOCO winner accuracy and regret gates did not.
- Package 23 compiled and observed a read-only Catalyst optimizer rule. It did not rewrite the plan or implement the selector.
- The runs were performed on one local WSL Spark worker, not a multi-node cluster.

## Result preservation
The package does not alter the existing `results/` tree. All timestamped output folders and raw CSVs remain the source of truth. The result folder mapping is in `evidence/package_evidence_register.csv`.

## Validation
Run the included tests:
```bash
python3 -m unittest discover -s BD03_Package24_Final_Report_Presentation_Demo/tests -v
```
The DOCX and PPTX are delivered artifacts. The PPTX is 16:9 and includes 12 slides for a 15-minute talk.
