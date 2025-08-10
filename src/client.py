import requests
import os
import json
import sys

IP = "127.0.0.1"

def find_leader(addresses):
    for address in addresses:
        try:
            print("Requesting status from", address)
            response = requests.get(address + "/status", timeout=1)  # 1-second timeout
            
            print(f"Response received from {address} with status code {response.status_code}")
            
            if response.ok and response.json().get("role") == "Leader":
                return address

        except requests.exceptions.Timeout:
            print(f"Timeout occurred for {address}")
        except requests.exceptions.RequestException as e:
            print(f"Request failed for {address}: {e}")
    
    return None
def main():
    if len(sys.argv) != 2:
        print ("Usage: python3 client.py <path_to_config>")
        sys.exit(1)
    config_path = sys.argv[1]
    addresses = []
    with open(config_path) as f:
        config = json.load(f)
    addresses = [f"http://{address['ip']}:{address['port']}" for address in config["addresses"]]
    
    while True:
        print("Here are the commands:")
        print("\t1. Create a topic: CREATE_TOPIC <topic>")
        print("\t2. Get all topics: GET_TOPICS")
        print("\t3. Put a message: PUT_MESSAGE <topic> <message>")
        print("\t4. Get a message: GET_MESSAGE <topic>")
        print("\t5. EXIT")
        command = input("Enter a command: ").lower()
        leader_address = find_leader(addresses)
        if leader_address is None:
                print("No leader found")
                continue
        command = command.split()
        if command[0].upper() == "CREATE_TOPIC":
            if len(command) != 2:
                print("Invalid command")
                continue
            try: 
                response = requests.put(leader_address + "/topic", json={"topic": command[1]})
                print(response.json())
            except Exception as e:
                print(f"We got an error: {e}")
        elif command[0].upper() == "GET_TOPICS":
            if len(command) != 1:
                print("Invalid command")
                continue
            try:
                response = requests.get(leader_address + "/topic", timeout=1)
                print(response.json())
            except Exception as e:
                print(f"We got an error: {e}")
        elif command[0].upper() == "PUT_MESSAGE":
            if len(command) < 3:
                print("Invalid command")
                continue
            try:
                response = requests.put(leader_address + "/message", json={"topic": command[1], "message": " ".join(command[2:])})
                print(response.json())
            except Exception as e:
                print(f"We got an error: {e}")
        elif command[0].upper() == "GET_MESSAGE":
            if len(command) != 2:
                print("Invalid command")
                continue
            try:
                response = requests.get(leader_address + "/message/" + command[1])
                print(response.json())
            except Exception as e:
                print(f"We got an error: {e}")
        elif command[0].upper() == "EXIT":
            break
        else:
            print("Invalid command")
    
if __name__ == "__main__":
    main()