# NL2Pipeline Model Evaluation

## Overall comparison

| Metric              |     Base |   Fine-tuned |   Change |
|:--------------------|---------:|-------------:|---------:|
| Generation success  | 100      |     100      |     0    |
| Syntax accuracy     |  80      |      98      |    18    |
| Ruff pass rate      |   3      |      31      |    28    |
| Metadata accuracy   | nan      |     nan      |   nan    |
| Code Continuity     |  81.4    |      57.4    |   -24    |
| Execution Accuracy  | nan      |     nan      |   nan    |
| Cassandra pass rate | nan      |     nan      |   nan    |
| Median latency (s)  |  53.0578 |       7.2687 |   -45.79 |
| Mean tokens/s       |  14.3142 |      26.9788 |    12.66 |

## Notes

- `Execution Accuracy` is only reported when an execution command is configured.
- `Cassandra pass rate` is only reported when a Cassandra check command is configured.
- Code Continuity is a structural heuristic and should be interpreted alongside actual execution.

## Results by dataset

### amazon

| Model     |   N |   Syntax % |   Ruff % | Execution %   |   Continuity % |
|:----------|----:|-----------:|---------:|:--------------|---------------:|
| base      |  50 |         80 |        4 |               |           81.1 |
| finetuned |  50 |         98 |       12 |               |           44.5 |

### gdelt

| Model     |   N |   Syntax % |   Ruff % | Execution %   |   Continuity % |
|:----------|----:|-----------:|---------:|:--------------|---------------:|
| base      |  50 |         80 |        2 |               |           81.7 |
| finetuned |  50 |         98 |       50 |               |           70.3 |
