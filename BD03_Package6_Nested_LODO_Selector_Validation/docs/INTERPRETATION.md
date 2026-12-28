# Interpretation rules

- Outer held-out dataset results are the evaluation results; no alpha is selected using the held-out dataset.
- Alpha selection uses only the two datasets available inside each outer training fold.
- MAPE and Spearman refer to held-out strategy rows; selector accuracy and regret refer to held-out `(dataset, key)` groups.
- Per-query accuracy is computed by choosing one strategy for the entire held-out dataset using the sum of predicted strategy runtimes across keys.
- Fixed baselines and a training-global strategy are reported separately from the nested Ridge selector.
- Package 5 salt measurements are kept as an aggregation-only diagnostic and must not be combined with the isolated-key join benchmark targets.
- The model inputs are pre-execution proxies. They are not observed shuffle bytes, executor CPU time or measured replication traffic.
