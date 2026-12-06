# Does Reddit Always Say "Break Up"?
### A Spark Analysis of 42 Million Relationship-Advice Posts and Comments

COMP-SCI 5540 Principles of Big Data Management, UMKC, Fall 2026
Group 7: Ailing Nan

A popular joke says that r/relationship_advice answers every problem with "break up."
This project tests that claim on the complete history of the subreddit with Apache Spark,
and measures how the big data system itself performs.

## Data

| | Rows | Size |
|---|---|---|
| Posts | 3,284,961 | 2.0 GB |
| Comments | 38,937,398 | 8.6 GB |
| Total | 42.2M | 10.6 GB (56 Parquet shards) |

- Source: Pushshift Reddit archive on the Hugging Face Hub
  (HuggingFaceGECLM/REDDIT_submissions and REDDIT_comments, relationship_advice shards),
  June 2009 to January 2023. Not included in this repository because of size.
- All fields are strings, there is no topic column, and 41.5% of posts were later deleted.
- After cleaning: 34.4M comments kept, 17.5M direct (top-level) replies.

## Tools
- PySpark 4 (DataFrame API and Spark SQL) on Google Colab
- PySpark 3.5.1 on the University of Missouri HellBender cluster (Slurm) for E1 and E2
- Parquet storage; Spark ML for E3; matplotlib for figures

## Labels built at scale
The data has no labels, so three were built with regular expressions in Spark and checked on random samples read by hand.

| Label | Source | Coverage | Check |
|---|---|---|---|
| Age and gender, e.g. "(28F)" | titles | 1.10M posts, 2.06M people | tag formats found in samples |
| 32 topics + 8 relationship words | titles | 61.4% of titles | precision 92.8%, recall about 78% |
| Break-up advice ("leave him", "dump her", negations removed) | direct replies | 7.0% flagged | precision 68%, recall about 31% (600 replies checked) |

## Research questions and results

| | Question | Main result |
|---|---|---|
| Q1 | Who appears in the stories? | 39% are 20 to 24, 83% are 15 to 29. Women are the majority up to 24, men from 25 to 49. |
| Q2 | What does each year worry about? | The same six topics lead every year since 2014. Family rose from 4.7% to 8.9% of titles (2012-14 vs 2020-22); dating and break-up topics fell. Distinctive words track the times: facebook, AITA, quarantine, vaccine, situationship. |
| Q3 | Where does the crowd say "break up"? | Rules flag 7.0% of replies. After a 600-reply recall check, the estimated true rate is about 15% (95% CI 12.3 to 18.1%), about 1 reply in 7. Highest for abuse (11.1%) and cheating (10.2%), lowest for in-laws (3.4%). Falls with commitment: boyfriend 11.0%, husband 7.7%. |
| Q4 | Does a couple's age gap change the advice? | Break-up advice rises from 9.4% (same age) to 11.0% (man 10+ years older). The "man 5 to 9 years older" gap stays higher in 18 of 25 topics. Association only. |
| Q5 | Did people who posted UPDATEs break up? | Of 300 UPDATE posts read in full, 140 had a clear outcome and 63.6% of those were break-ups (95% CI 55 to 71%). |

### Recall check (how the 15% is estimated)
- 200 replies the rules flagged: 68% truly advise a break-up.
- 400 replies the rules did not flag: 10.8% still do.
- Weighted by their shares of all replies (7% and 93%):
  7% x 68% + 93% x 10.8% ≈ 15%. The rules catch only about one third.
- A slang rule set suggested in peer review (V4: "red flag", "dtmfa") raised recall by 2 points
  but lowered precision by 4 points, so the original rules (V3) were kept.

## Experiments

### E1: Scalability (HellBender, Spark local mode, median of 3 runs)

| Cores | Labeling 17.5M replies | Speedup | Join 16.7M x 3.1M | Speedup |
|---|---|---|---|---|
| 1 | 955.8 s | 1.0x | 72.4 s | 1.0x |
| 2 | 495.3 s | 1.9x | 39.4 s | 1.8x |
| 4 | 287.6 s | 3.3x | 20.3 s | 3.6x |
| 8 | 153.3 s | 6.2x | 13.3 s | 5.5x |
| 16 | 93.1 s | 10.3x | 8.1 s | 8.9x |

- CPU-bound labeling scales better than the join, which must move data between cores.
- Efficiency falls as cores grow (96% at 2 cores, 64% at 16); larger inputs scale better.
- Run time grows linearly with data size (25%, 50%, 100% subsets).

### E2: Storage layout (HellBender, 8 cores, median of 3 runs)

| Layout | Size | Query time | Data read for 2012 only |
|---|---|---|---|
| CSV | 6.71 GB | 7.7 to 8.0 s | 6,709 MB |
| Parquet (flat) | 3.98 GB | 0.20 to 0.30 s | 0.87 MB |
| Parquet (partitioned by year) | 3.99 GB | 0.14 to 0.24 s | 0.15 MB |

- Columnar Parquet reads only the needed columns: 27 to 38x faster than CSV and 1.7x smaller.
- Year partitions let a one-year query skip other years: 5.6x less data read.
- Cost: writing year partitions took 34 s versus 16 s.

### E3: Hand-written rules vs. a learned classifier (5-fold CV on 600 checked replies)

| Method | Precision | Recall | F1 |
|---|---|---|---|
| Rules (V3) | 67.6% | 30.7% | 0.42 |
| Model (TF-IDF + logistic regression) | 58.5% | 31.8% | 0.41 |
| Rules + model (either says yes) | 57.7% | 46.2% | 0.51 |

- The model alone ties the rules (trained on only 600 examples), but they catch different replies:
  only 3.0% of all replies are flagged by both.
- Corrected true rates from all methods fall between 13.5% and 15.4%, consistent with the 15% estimate.

## Repository contents

```
notebooks/    Colab notebook: ingestion, cleaning, labeling, Q1 to Q5, E3
hellbender/   E1 and E2 benchmark scripts and Slurm job files
results/      result tables used in the report
validation/   hand-checked samples (600-reply recall check, 300 UPDATE posts)
```

## How to run
1. Open the notebook in Google Colab and run the cells in order. The ingestion step downloads
   only the relationship_advice shards from the Hugging Face Hub; cleaned tables are saved to
   Google Drive so later sessions restore them instead of recomputing.
2. For E1 and E2, copy the cleaned Parquet folders to HellBender, then submit the jobs, e.g.
   `sbatch hellbender/e1_join.sbatch` and `sbatch hellbender/e2.sbatch`
   (module `pyspark/v3.5.1`, partition `rss-class`).

## Limitations
- Topic and age labels use titles only, because many post bodies were deleted.
- Q3 and Q4 show associations, not causes.
- Topic comparisons assume the rules miss advice at a similar rate in every topic.
- The E3 model was trained on only 600 labeled replies.

## Use of AI tools
Claude (Anthropic) assisted with planning, PySpark and Slurm code, debugging, first-pass labels
for the validation samples (all reviewed by the author), and drafting figures and text.
