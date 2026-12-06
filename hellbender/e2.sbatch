#!/bin/bash
#SBATCH --job-name=e2
#SBATCH --partition=rss-class
#SBATCH --nodes=1
#SBATCH --ntasks=1
#SBATCH --cpus-per-task=8
#SBATCH --mem=48G
#SBATCH --time=5:00:00
#SBATCH --output=%x_%j.log
echo "host: $(hostname)"
lscpu | grep -E "Model name|^CPU\\(s\\)"
module load pyspark/v3.5.1
cd ~/ra
python e2_bench.py
