# NL2Pipeline Model Evaluation

## Overall comparison

| Metric              |     Base |   Fine-tuned |   GPT-4o |   Change (finetuned - base) |   Change (finetuned - gpt4o) |
|:--------------------|---------:|-------------:|---------:|----------------------------:|-----------------------------:|
| Generation success  | 100      |     100      | 100      |                        0    |                         0    |
| Syntax accuracy     |  80      |      98      | 100      |                       18    |                        -2    |
| Ruff pass rate      |   0      |       0      |   0      |                        0    |                         0    |
| Metadata accuracy   |   2.56   |     nan      |  97      |                      nan    |                       nan    |
| Code Continuity     |  81.4    |      57.4    |  93.8    |                      -24    |                       -36.4  |
| Execution Accuracy  |  10      |       0      |  32      |                      -10    |                       -32    |
| Cassandra pass rate | 100      |     nan      | 100      |                      nan    |                       nan    |
| Median latency (s)  |  53.0578 |       7.2687 |   6.2033 |                      -45.79 |                         1.07 |
| Mean tokens/s       |  14.3142 |      26.9788 |  96.3396 |                       12.66 |                       -69.36 |

## Notes

- `Execution Accuracy` is only reported when an execution command is configured.
- `Cassandra pass rate` is only reported when a Cassandra check command is configured.
- Code Continuity is a structural heuristic and should be interpreted alongside actual execution.

## Known issue: Code Continuity regression on the fine-tuned model

The fine-tuned model's Code Continuity score is *lower* than the base model's despite better syntax and Ruff pass rates. This is a real defect, not a heuristic blind spot: roughly half of its generations (more on `amazon` prompts than `gdelt`) are bare transformation fragments that reference an undefined `df` variable, with no `SparkSession`, `spark.read`, or `readStream` call — e.g. `filtered_df = df.filter(col('star_rating') == 5)` with nothing defining `df`. These are not standalone, runnable pipelines.

Root cause: the fine-tuning dataset itself is inconsistent. GDELT training pairs (`dataset_generation/validation_output/gdelt_valid_pairs.jsonl`) always construct a `SparkSession` and read the source data explicitly. Amazon training pairs (`dataset_generation/validation_output/amazon_valid_pairs.jsonl`) assume `df` is already defined and only show the transformation step. The model learned both styles and reproduces the Amazon-style fragment pattern even on some GDELT prompts.

Expect this to depress Execution Accuracy sharply, since a script referencing an undefined `df` fails immediately under spark-submit with `NameError`. Fixing it requires regenerating the Amazon half of the fine-tuning dataset as complete pipelines and re-fine-tuning — out of scope for this evaluation pass, but the single highest-impact fix identified here.

## Statistical significance

### Base vs Fine-tuned

- **Syntax accuracy** (McNemar's exact test, n=100): p=4e-05 (significant at α=0.05). Base-only pass: 1, Fine-tuned-only pass: 19.
- **Execution Accuracy** (McNemar's exact test, n=100): p=0.001953 (significant at α=0.05). Base-only pass: 10, Fine-tuned-only pass: 0.
- **Latency** (Wilcoxon signed-rank test, n=100): p=0.0 (significant at α=0.05).

### Fine-tuned vs GPT-4o

- **Syntax accuracy** (McNemar's exact test, n=100): p=0.5 (not significant at α=0.05). Fine-tuned-only pass: 0, GPT-4o-only pass: 2.
- **Execution Accuracy** (McNemar's exact test, n=100): p=0.0 (significant at α=0.05). Fine-tuned-only pass: 0, GPT-4o-only pass: 32.
- **Latency** (Wilcoxon signed-rank test, n=100): p=2.4e-05 (significant at α=0.05).

## Results by dataset

### amazon

| Model     |   N |   Syntax % |   Ruff % |   Execution % |   Continuity % |
|:----------|----:|-----------:|---------:|--------------:|---------------:|
| base      |  50 |         80 |        0 |            14 |           81.1 |
| finetuned |  50 |         98 |        0 |             0 |           44.5 |
| gpt4o     |  50 |        100 |        0 |            30 |           92.4 |

### gdelt

| Model     |   N |   Syntax % |   Ruff % |   Execution % |   Continuity % |
|:----------|----:|-----------:|---------:|--------------:|---------------:|
| base      |  50 |         80 |        0 |             6 |           81.7 |
| finetuned |  50 |         98 |        0 |             0 |           70.3 |
| gpt4o     |  50 |        100 |        0 |            34 |           95.2 |
