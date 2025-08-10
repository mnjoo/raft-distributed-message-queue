#!/bin/bash

# Get the absolute path of the script directory
DIR="$(cd "$(dirname "$0")" && pwd)"

python3 "$DIR/generate_config.py" "$1"

# Start the servers in new terminal windows
for i in $(seq 0 $(($1 - 1))); do
    osascript -e "tell application \"Terminal\" to do script \"cd '$DIR'; source ../venv/bin/activate; python3 ../src/node.py ../test/server_config.json $i & echo PID: \$!\""
    sleep 0.5  # Small delay to ensure terminals open correctly
done

# Start the client in a new terminal window
python3 ../src/client.py ../test/server_config.json
