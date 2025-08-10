from subprocess import Popen, PIPE, signal
from json import dump

import time
import requests
import socket
import os
import subprocess


MESSAGE = "/message"
TOPIC = "/topic"
STATUS = "/status"

FOLLOWER = "Follower"
LEADER = "Leader"
CANDIDATE = "Candidate"

CONFIG_PATH = "config.json"
IP = "127.0.0.1"
REQUEST_TIMEOUT = 1


class Node:
    def __init__(self,  program_file_path: str, config_path: str, i: int, config: dict, ):
        self.config = config
        self.i = i
        self.address = self.get_address()
        self.program_file_path = program_file_path
        self.config_path = config_path

    def start(self):
        self.startup_sequence = ["python3",
                                 self.program_file_path,
                                 self.config_path,
                                 str(self.i)]
        self.process = Popen(self.startup_sequence)
        self.wait_for_flask_startup()
        self.pid = self.process.pid

    def terminate(self):
        self.process.terminate()

    def kill(self):
        self.process.kill()
        
    def interrupt(self):
        self.process.send_signal(signal.SIGINT)

    def wait(self):
        self.process.wait(5)

    def pause(self):
        self.process.send_signal(signal.SIGSTOP)

    def resume(self):
        self.process.send_signal(signal.SIGCONT)

    def commit_clean(self, sleep=0):
        time.sleep(sleep)
        self.clean(sleep)

    def clean(self, sleep=1e-3):
        self.terminate()
        self.wait()
        self.kill()
        time.sleep(sleep)

    def restart(self):
        self.clean()
        self.start()

    def wait_for_flask_startup(self):
        number_of_tries = 20
        for _ in range(number_of_tries):
            try:
                return requests.get(self.address)
            except requests.exceptions.ConnectionError as e:
                print(e)
                time.sleep(0.1)
        raise Exception('Cannot connect to server')

    def get_address(self):
        address = self.config["addresses"][self.i]
        return "http://" + address["ip"]+":"+str(address["port"])

    def put_message(self, topic: str, message: str):
        data = {"topic": topic, "message": message}
        return requests.put(self.address + MESSAGE, json=data,  timeout=REQUEST_TIMEOUT)

    def get_message(self, topic: str):
        return requests.get(self.address + MESSAGE + '/' + topic,  timeout=REQUEST_TIMEOUT)

    def create_topic(self, topic: str):
        data = {"topic": topic}
        return requests.put(self.address + TOPIC, json=data, timeout=REQUEST_TIMEOUT)

    def get_topics(self):
        return requests.get(self.address + TOPIC, timeout=REQUEST_TIMEOUT)

    def get_status(self):
        return requests.get(self.address + STATUS, timeout=REQUEST_TIMEOUT)

    # ADDED FOR TESTING
    def get_logs(self):
        return requests.get(self.address + "/logs", timeout=REQUEST_TIMEOUT)
    
    def get_commit_index(self):
        return requests.get(self.address + "/commit_index", timeout=REQUEST_TIMEOUT)
    def get_leader(self):
        return requests.get(self.address + "/leader", timeout=REQUEST_TIMEOUT)
    def get_term(self):
        return requests.get(self.address + "/term", timeout=REQUEST_TIMEOUT)

class Swarm:
    def __init__(self, program_file_path: str, num_nodes: int):
        self.num_nodes = num_nodes

        # create the config
        config = self.make_config()
        dump(config, open(CONFIG_PATH, 'w'))

        self.nodes = [Node(program_file_path, CONFIG_PATH, i, config)
                      for i in range(self.num_nodes)]
        # if os.path.exists("state"):
        #     os.system("rm -rf state")
    def start(self, sleep=0):
        for node in self.nodes:
            node.start()
        time.sleep(sleep)

    def terminate(self):
        for node in self.nodes:
            node.terminate()

    def clean(self, sleep=0):
        for node in self.nodes:
            node.clean()
        time.sleep(sleep)

    def restart(self, sleep=0):
        for node in self.nodes:
            node.clean()
            node.start()
        time.sleep(sleep)

    def make_config(self):
        return {"addresses": [{"ip": IP, "port": get_free_port(), "internal_port": get_free_port()} for i in range(self.num_nodes)]}

    def get_status(self):
        statuses = {}
        for node in self.nodes:
            try:
                response = node.get_status()
                if (response.ok):
                    statuses[node.i] = response.json()
            except requests.exceptions.ConnectionError:
                continue
        return statuses

    def get_leader(self):
        for node in self.nodes:
            try:
                response = node.get_status()
                if (response.ok and response.json()["role"] == LEADER):
                    return node
            except requests.exceptions.ConnectionError:
                continue
        time.sleep(0.5)
        return None

    def get_leader_loop(self, times: int):
        for _ in range(times):
            leader = self.get_leader()
            print("LEADER IN LOOP IS", leader)
            if leader:
                return leader
        return None

    def get_leader_loop_pause_tolerant(self, times: int):
        for _ in range(times):
            try: 
                leader = self.get_leader()
                if leader:
                    return leader
            except requests.exceptions.ConnectionError:
                continue
            except requests.exceptions.ReadTimeout:
                continue
        return None
    
    def pause_n_nodes_exclude_leader(self, n, sleep=0):
        cleaned_nodes_indexes = []
        for idx, node in enumerate(self.nodes):
            leader = self.get_leader()
            if node.i != leader.i:
                node.pause()
                cleaned_nodes_indexes.append(idx)
                n -= 1
            if n == 0:
                break
        time.sleep(sleep)
        return cleaned_nodes_indexes
    
    def pause_n_nodes_exclude_node(self, n, exclude_node_i, sleep=0):
        # print("IN PAUSE THE LEADER IS ", leader.i)
        cleaned_nodes_indexes = []
        for idx, node in enumerate(self.nodes):
            leader = self.get_leader()
            # print("THE LEADER IS", leader, leader.i)
            if node is not None and node.i != exclude_node_i and node.i != leader.i:
                print("PAUSING", node.i)
                node.pause()
                cleaned_nodes_indexes.append(idx)
                n -= 1
            if n == 0:
                break
        time.sleep(sleep)
        return cleaned_nodes_indexes

    def pause_node_n(self, n, sleep=0):
        # print("IN PAUSE THE LEADER IS ", leader.i)
        cleaned_nodes_index = None
        for idx, node in enumerate(self.nodes):
            # print("THE LEADER IS", leader, leader.i)
            if node is not None and node.i != n:
                print("PAUSING", node.i)
                node.pause()
                cleaned_nodes_index = node.i
                n -= 1
            if n == 0:
                break
        time.sleep(sleep)
        return cleaned_nodes_index

    def clean_n_nodes_exclude_leader(self, n, sleep=0):
        cleaned_nodes_indexes = []
        leader = self.get_leader()
        for idx, node in enumerate(self.nodes):
            if not leader or node.i != leader.i:
                node.clean()
                cleaned_nodes_indexes.append(node.i)
                n -= 1
            if n == 0:
                break
        time.sleep(sleep)
        return cleaned_nodes_indexes

    def kill_n_nodes(self, n, sleep=0):
        killed_nodes_indexes = []
        for idx, node in enumerate(self.nodes):
            node.kill()
            killed_nodes_indexes.append(idx)
            n -= 1
            if n == 0:
                break
        time.sleep(sleep)
        return killed_nodes_indexes

    def kill_n_nodes_exclude_nodes(self, n, exclude_nodes_indexes, sleep=0):
        killed_nodes_indexes = []
        for idx, node in enumerate(self.nodes):
            if node not in exclude_nodes_indexes:
                node.kill()
                killed_nodes_indexes.append(idx)
                n -= 1
            if n == 0:
                break
        time.sleep(sleep)
        return killed_nodes_indexes

    def kill_n_nodes_exclude_leader(self, n, sleep=0):
        killed_nodes_indexes = []
        leader = self.get_leader()
        for idx, node in enumerate(self.nodes):
            if not leader or node.i != leader.i:
                node.kill()
                killed_nodes_indexes.append(idx)
                n -= 1
            if n == 0:
                break
        time.sleep(sleep)
        return killed_nodes_indexes

    def start_n_nodes(self, indexes):
        print("STARTING NODES", indexes)
        started_nodes = []
        for idx in indexes:
            self.nodes[idx].start()
            started_nodes.append(self.nodes[idx])
        return started_nodes
    
    def restart_n_nodes_exclude_leader(self, n, sleep=0):
        leader = self.get_leader()
        restarted_nodes = []
        for idx, node in enumerate(self.nodes):
            if node != leader:
                node.restart()
                restarted_nodes.append(idx)
                n -= 1
            if n == 0:
                break
        time.sleep(sleep)
        return restarted_nodes
    
    def resume_n_nodes(self, indexes):
        for idx in indexes:
            self.nodes[idx].resume()

    def __getitem__(self, key):
        return self.nodes[key]


def get_free_port():
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    s.bind(('', 0))
    addr = s.getsockname()
    s.close()
    return addr[1]
