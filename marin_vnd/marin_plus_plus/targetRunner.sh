#!/bin/bash
# local: /home/italo/R/x86_64-pc-linux-gnu-library/4.4/irace/bin/irace >> irace.log &
# m3labesi: /home/italons/R/x86_64-pc-linux-gnu-library/4.1/irace/bin/irace >> irace.log &
configId=$1
instanceId=$2
instance=$4
boundMax=$5
python_log_file="python_log_${instanceId}_${instance}_${configId}.log"
#nohup python3 /home/italo/Projects/MESTRADO/pesquisa-dissertacao-2025-2/prototype/irace-logs/main.py --configId $configId --instanceId $instanceId --seed $3 --instance $instance ${@:5}>> logs/$python_log_file 2>&1  </dev/null & 
nohup python3 /workspace/pesquisa-dissertacao-2025-2/prototype/irace-logs/main.py --configId $configId --instanceId $instanceId --seed $3 --instance $instance --boundMax $boundMax ${@:6}>> logs/$python_log_file 2>&1  </dev/null & 

process_id=$!

wait $process_id

tag=$( tail -n 1  logs/$python_log_file )

echo $tag $tag
