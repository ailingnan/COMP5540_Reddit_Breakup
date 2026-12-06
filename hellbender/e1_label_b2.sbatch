#!/bin/bash
#SBATCH --job-name=e1_label_b2
#SBATCH --partition=rss-class
#SBATCH --nodelist=g003
#SBATCH --nodes=1
#SBATCH --ntasks=1
#SBATCH --cpus-per-task=16
#SBATCH --mem=64G
#SBATCH --time=4:00:00
#SBATCH --output=%x_%j.log
echo "host: $(hostname)"
lscpu | grep -E "Model name|^CPU\\(s\\)"
module load pyspark/v3.5.1
cd ~/ra
python e1_bench.py --job label --cores 1 --out e1_results_label1_g003.csv
