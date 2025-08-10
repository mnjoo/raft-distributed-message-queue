from test_utils import get_free_port
import sys
import json
IP = "127.0.0.1"
def main():
    if len(sys.argv) != 2:
        print ("Usage: python3 generate_config.py <num_nodes>")
        sys.exit(1)
    num_nodes = int(sys.argv[1])
    config = {"addresses": [{"ip": IP, "port": get_free_port(), "internal_port": get_free_port()} for i in range(num_nodes)]}
    with open(f"server_config.json", "w") as f:
        json.dump(config, f)

if __name__ == "__main__":
    main()