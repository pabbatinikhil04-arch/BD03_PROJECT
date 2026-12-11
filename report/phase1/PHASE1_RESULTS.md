
# BD-03 Phase 1: Dataset Validation and Exact Heavy-Key Statistics

## Environment
- OS: Ubuntu 22.04.5 LTS on WSL2
- Java: OpenJDK 17
- Spark: 3.5.7
- Spark mode: Standalone, single-machine WSL2

## Dataset
TPC-DS SF1 with four Zipf-skewed customer-key variants.

## Exact frequency detection
Full scans were performed using Spark groupBy and count operations.
Null customer keys were excluded from the frequency distribution.

## Results
| Dataset | Non-null rows | Distinct keys | Maximum frequency |
|---|---:|---:|---:|
| tpcds-sf1 | 2750652 | 90858 | 139 |
| zipf-0.5 | 2750652 | 100000 | 4423 |
| zipf-1.0 | 2750652 | 97380 | 228269 |
| zipf-1.5 | 2750652 | 21008 | 1055885 |
| zipf-2.0 | 2750652 | 2244 | 1672409 |

## Status
- Spark installation verified.
- Standalone master and worker verified.
- Dataset paths verified.
- Sample SQL query verified.
- Exact key-frequency CSVs generated.
- Skew statistics generated.

## Limitation
The current Spark cluster is a single-machine WSL2 standalone setup.
It is not a multi-machine university cluster.
Performance calibration on the required lab cluster remains pending.
