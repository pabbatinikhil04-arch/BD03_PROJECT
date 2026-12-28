# Package 23 validation notes

- Python tests cover average ranks, exact signed-rank p-values, Holm adjustment, chi-square tail probability, Friedman rank ordering, Nemenyi CD generation, and complete paired-matrix processing.
- Statistical pipeline was integration-smoke-tested on a generated 18-workload / 5-strategy / 5-repeat fixture. Output generation, 10 pairwise comparisons and summary fields passed.
- Python compilation and both Bash syntax checks passed.
- Spark Scala compilation and Spark 3.5 runtime execution could not be run in the artifact-build environment because Spark distribution jars / scala-compiler are not installed there. The package includes a Spark-version-aware compiler script and WSL runtime probe. The user's WSL Spark 3.5.7 run is required to confirm Scala compilation and extension class loading.
- The Catalyst rule is read-only and the README explicitly does not claim a production strategy selector or skew mitigation.
