# BPAG-R Implementation Reference

Base paper:
Yang et al. (2023), A Real-Time Partition Generation
Mechanism for Data Skew Mitigation in Spark Computing Environment.

## Required implementation

1. Algorithm 1: Step-size sampling.
2. Equations 9-11: Adaptive partition granularity.
3. Equation 15: Initial split weight.
4. Equation 16: Average split weight.
5. Equation 17: High-weight split weight update.
6. Algorithm 3: High-weight key repartition number.
7. Equation 18 and 19: Low-weight balance threshold and probing.
8. Algorithm 4: MurmurHash3 and collision handling.
9. Algorithm 5: Final partition routing.

## Important distinction

A high-weight key receives a repartition number in BPAG.
It is not automatically split across multiple partitions.
BPAG-style salting/splitting is a separate mitigation experiment.

## Documentation issue

Algorithm 3 pseudocode and explanatory prose differ
in their eligibility-flag update condition.
This discrepancy must be documented and the chosen
interpretation justified in the final report.

## Validation requirements

- Deterministic partition assignments.
- Every input key receives a valid routing decision.
- Total records are conserved.
- Compare partition loads against Spark HashPartitioner.
- Test balanced and skewed distributions.
- Validate final Spark query results for equality.
