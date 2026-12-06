#!/bin/bash
#SBATCH --job-name=e1_label_b
#SBATCH --partition=rss-class
#SBATCH --nodes=1
#SBATCH --ntasks=1
#SBATCH --cpus-per-task=16
#SBATCH --mem=64G
#SBATCH --time=7:00:00
#SBATCH --output=%x_%j.log
echo "host: $(hostname)"
lscpu | grep -E "Model name|^CPU\(s\)"
module load pyspark/v3.5.1
cd ~/ra
for c in 1; do
  python e1_bench.py --job label --cores $c
done
