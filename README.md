# Does Reddit Always Say "Break Up"?
COMP-SCI 5540 Principles of Big Data Management, UMKC, Fall 2026. Group 7: Ailing Nan.

PySpark analysis of all r/relationship_advice posts (3.28M) and comments (38.9M), 2009 to 2023.

## Data
Pushshift Reddit archive on the Hugging Face Hub (HuggingFaceGECLM/REDDIT_submissions and REDDIT_comments, relationship_advice shards). Not included here because of size.

## Contents
- notebooks/: Colab notebook for ingestion, cleaning, labeling, Q1 to Q5 and E3 (Spark 4)
- hellbender/: E1 (scalability) and E2 (storage layout) scripts for the HellBender cluster (Spark 3.5.1, Slurm)
- results/: result tables used in the report
- validation/: hand-checked samples (600-reply recall check, 300 UPDATE posts)
