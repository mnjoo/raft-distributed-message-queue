from command import Command
from log_entry import LogEntry
from enum import Enum
from collections import deque
from typing import Optional
import random
import time 
from threading import Thread, Condition, Lock
import rpyc 
from rpyc.utils.classic import obtain
from concurrent.futures import as_completed, ThreadPoolExecutor
rpyc.core.protocol.DEFAULT_CONFIG['allow_pickle'] = True
import json
import os


class Role(Enum):
    Leader = 0
    Follower = 1
    Candidate = 2

TIMEOUT_MIN = 150
TIMEOUT_MAX = 300
SLEEP_TIME = 0.01

def get_current_time_ms():
    return int(round(time.time() * 1000))

def wrap_with_index(func, idx, *args):
    return func(*args), idx

def create_timeout_time():
    return get_current_time_ms() + random.randint(TIMEOUT_MIN, TIMEOUT_MAX)
class MessageQueue():
    def __init__(self):
        self.topics = {}
    def create_topic(self, topic: str) -> bool:
        if topic in self.topics:
            return False
        self.topics[topic] = deque()
        return True
    def get_topics(self,) -> list:
        return list(self.topics.keys())
    def push_message(self, topic: str, message: str) -> bool:
        if topic not in self.topics:
            return False
        self.topics[topic].append(message)
        return True
    def pop_message(self, topic: str) -> Optional[str]:
        if topic not in self.topics or len(self.topics[topic]) == 0:
            return None
        return self.topics[topic].popleft()

class MQNode:
    def __init__(self, id, other_node_count):
        # lock info
        self.consensus_cond = Condition()
        self.log_lock = Lock()
        self.other_nodes_lock = Lock() # list 
        self.role_lock = Lock()
        self.timeout_lock = Lock()
        self.term_lock = Lock()
        self.commit_index_lock = Lock()
        self.last_applied_lock = Lock()
        
        # attributes
        self.id = id
        self.term = 0 
        self.voted_for = None
        self.log = [LogEntry(command=Command.GET_TOPICS,term=0, body={})]
        if os.path.exists(f"./state/{id}.json"):
            with open(f"./state/{id}.json", "r") as f:
                state = json.load(f)
                self.term = state["term"]
                self.voted_for = state["voted_for"]
                self.log = [LogEntry.from_dict(entry) for entry in state["logs"]]
        self.commit_index = 0
        self.last_applied = 0 # end of log for this machine
        self.__set_role_safe(Role.Follower)
        self.other_node_count = other_node_count
        self.other_nodes = [None] * other_node_count
        self.queue = MessageQueue()
        self.__set_timeout_safe(create_timeout_time())
        self.leader_id = None
        self.executor = ThreadPoolExecutor()
    
        # leader fields 
        self.next_index = [1] * other_node_count
        self.match_index = [0] * other_node_count
        
        # result field
        self.stored_results = [[]]
        
        
    def __get_role_safe(self):
        with self.role_lock:
            role = self.role
        return role
    def __set_role_safe(self, role):    
        with self.role_lock:
            self.role = role
    def __get_timeout_safe(self):
        with self.timeout_lock:
            timeout = self.timeout
        return timeout
    def __set_timeout_safe(self, timeout):
        with self.timeout_lock:
            self.timeout = timeout
    def __get_term_safe(self):
        with self.term_lock:
            term = self.term
        return term
    def __set_term_safe(self, term):
        with self.term_lock:
            self.term = term
    def __get_commit_index_safe(self):
        with self.commit_index_lock:
            commit_index = self.commit_index
        return commit_index
    def __set_commit_index_safe(self, commit_index):
        with self.commit_index_lock:
            self.commit_index = commit_index
    def __get_last_applied_safe(self):
        with self.last_applied_lock:
            last_applied = self.last_applied
        return last_applied
    def __set_last_applied_safe(self, last_applied):
        with self.last_applied_lock:
            self.last_applied = last_applied
    def __get_log_length_safe(self):
        with self.log_lock:
            log_length = len(self.log)
        return log_length
    def __append_other_nodes_safe(self, new_node):
        with self.other_nodes_lock:
            self.other_nodes.append(new_node)
    def __get_other_nodes_safe(self):
        with self.other_nodes_lock:
            other_nodes = self.other_nodes
        return other_nodes
    def __set_other_nodes_index_safe(self, index, new_value):
        with self.other_nodes_lock:
            self.other_nodes[index] = new_value
    def __set_other_nodes_safe(self, other_nodes):
        with self.other_nodes_lock:
            self.other_nodes = other_nodes
            

    def __check_and_reconnect_connections(self, config, executor):
        while True: 
            time.sleep(SLEEP_TIME)
            for i, node in enumerate(config["addresses"]):
                if i != self.id:
                    if i > self.id:
                        i -= 1
                    other_nodes = self.__get_other_nodes_safe()
                    node_rpc = other_nodes[i]
                    if node_rpc is None:
                        try:
                            future = executor.submit(rpyc.connect, node["ip"], node["internal_port"])
                            node_rpc = future.result(timeout=SLEEP_TIME)
                            self.__set_other_nodes_index_safe(i, node_rpc)
                        except TimeoutError:
                            self.__set_other_nodes_index_safe(i, None)
                        except ConnectionRefusedError:
                            self.__set_other_nodes_index_safe(i, None)
                        except Exception as e:
                            self.__set_other_nodes_index_safe(i, None)
                    else: 
                        try:
                            future = executor.submit(node_rpc.ping)
                            try:
                                future.result(timeout=SLEEP_TIME)
                            except TimeoutError:
                                print(f"[Leader] {self.id} Timeout: Node {i} did not respond in time, skipping.")
                                self.other_nodes[i] = None
                        except:
                            try:
                                node_rpc.close()
                            except:
                                print("not able to close connection")
                            finally:
                                self.__set_other_nodes_index_safe(i, None)
    def start(self, id, config):
        time.sleep(1)
        other_nodes = []
        
        
        for i, node in enumerate(config["addresses"]):
            if i != id:
                try: 
                    other_nodes.append(rpyc.connect(node["ip"], node["internal_port"], config = rpyc.core.protocol.DEFAULT_CONFIG))
                except:
                    other_nodes.append(None)
        with self.executor as executor:
            t = Thread(target=self.__check_and_reconnect_connections, args=(config, executor))
            t.daemon = True
            t.start()
            self.__set_other_nodes_safe(other_nodes)
            while True:
                time.sleep(0.00001) 
                role = self.__get_role_safe()
                if role == Role.Leader:
                    self.run_as_leader(executor)
                elif role == Role.Candidate:
                    self.run_as_candidate(executor)
                elif role == Role.Follower:
                    self.run_as_follower()
                else:
                    raise Exception("Invalid Role") 
            t.join()

    def run_as_leader(self, executor):
        # call append_entries with empty entries on followers or with correct
        futures = []
        other_nodes = self.__get_other_nodes_safe()
        for idx, node in enumerate(self.__get_other_nodes_safe()):
            try:
                entries = []
                next_index_for_node = self.next_index[idx]
                if next_index_for_node <= self.__get_log_length_safe() - 1:
                    with self.log_lock:
                        entries = self.log[next_index_for_node:]
                with self.log_lock:
                    prev_log_term = self.log[next_index_for_node - 1].term if self.log else 0
                future = executor.submit(wrap_with_index, node.root.append_entries, idx, self.__get_term_safe(), 
                                        self.leader_id, next_index_for_node - 1, 
                                        prev_log_term, 
                                        entries, self.__get_commit_index_safe())
                futures.append((future, idx))  
            except Exception as e:
                pass
        for future, idx in futures:
            try:
                is_success, idx = future.result(timeout=SLEEP_TIME)  # Timeout prevents blocking; append entries should return by then
                if is_success:
                    self.next_index[idx] = self.__get_log_length_safe()
                    self.match_index[idx] = self.__get_log_length_safe() - 1
                else:
                    self.next_index[idx] = max(1, self.next_index[idx] - 1)
            except TimeoutError:
                print(f"Timeout: Node {idx} did not respond in time, skipping.")
            except Exception as e:
                print(f"MAJOR ERROR: {e} for node {idx} {self.log} {next_index_for_node}")
        node_count = len(self.__get_other_nodes_safe()) + 1
        for n in range(self.__get_log_length_safe() - 1, self.__get_commit_index_safe(), -1):  
            matches_greater__than_n = 1
            for match_index in self.match_index:
                with self.log_lock:
                    log_term = self.log[n].term
                if match_index >= n and log_term == self.__get_term_safe():
                    matches_greater__than_n += 1
            if matches_greater__than_n > node_count // 2:
                self.__set_commit_index_safe(n)
                break
        last_applied = self.__get_last_applied_safe()
        if self.__get_commit_index_safe() > last_applied:
            self.__set_last_applied_safe(last_applied + 1)
            with self.log_lock:
                log_entry = self.log[last_applied + 1]
            self.__apply_log_to_mq(log_entry)
        self.__set_timeout_safe(create_timeout_time())
        
    def run_as_candidate(self, executor):
        # start election and call request_vote on all other nodes and determine if you are leader   
        self.__set_timeout_safe(create_timeout_time())
        self.leader_id = None
        self.__start_election(executor)
        role = self.__get_role_safe()
        if role == Role.Leader or role == Role.Follower:
            return
        # retry if failed for some reason
        self.run_as_candidate(executor)

    def run_as_follower(self):
        last_applied = self.__get_last_applied_safe()
        if self.__get_commit_index_safe() > last_applied:
            self.__set_last_applied_safe(last_applied + 1)
            with self.log_lock:
                log_entry = self.log[last_applied + 1]
            self.__apply_log_to_mq(log_entry)
        if self.__get_timeout_safe() < get_current_time_ms():
            self.__set_role_safe(Role.Candidate)
    
    # CALLED BY FLASK
    def append_to_log(self, entry: LogEntry) -> int:
        with self.log_lock:
            self.log.append(entry)
            last_entry = len(self.log)
        self.__write_logs_to_disk()   
        return last_entry
    def get_status(self):
        return {"role": self.role, "term": self.__get_term_safe()}
    
    # CALLED BY RPCS
    def append_entries(self, term, leader_id, prev_log_index, prev_log_term, entries, leader_commit):
        self.__set_timeout_safe(create_timeout_time())
        entries = [obtain(entry) for entry in entries]
        if term < self.__get_term_safe():
            return False
        # return false if log doesn’t contain an entry at prevLogIndex whose term matches prevLogTerm 
        if prev_log_index >= self.__get_log_length_safe():
            return False
        # return false if log doesn’t contain an entry at prevLogIndex whose term matches prevLogTerm 
        with self.log_lock:
            my_prev_log_term = self.log[prev_log_index].term
        if my_prev_log_term != prev_log_term:
            return False
        # If an existing entry conflicts with a new one (same index but different terms), delete the existing entry and all that follow it
        if self.__get_log_length_safe() - 1 > prev_log_index:
            # delete all entries after prev_log_index
            with self.log_lock:
                self.log = self.log[:prev_log_index + 1]
        with self.log_lock:
            self.log.extend(entries)
        if entries != []:
            self.__write_logs_to_disk()
            
        if leader_commit > self.__get_commit_index_safe():
            self.__set_commit_index_safe(min(leader_commit, self.__get_log_length_safe() - 1))
        
        if term > self.__get_term_safe():
            self.__set_term_safe(term)
            self.voted_for = None
            self.__set_role_safe(Role.Follower)
        self.leader_id = leader_id
        return True        
    
    def request_vote(self, term, candidate_id, last_log_index, last_log_term):
        self.__set_timeout_safe(create_timeout_time())
        role = self.__get_role_safe()
        if role == Role.Follower:
            return self.__handle_request_vote_follower(term, candidate_id, last_log_index, last_log_term)
        elif role == Role.Candidate:
            return self.__handle_request_vote_candidate(term, candidate_id, last_log_index, last_log_term)
        elif role == Role.Leader:
            return self.__handle_request_vote_leader(term, candidate_id, last_log_index, last_log_term)
    
    def __handle_request_vote_follower(self, term, candidate_id, last_log_index, last_log_term):
        # if term of requestor is less than this nodes term --> reject
        if term < self.__get_term_safe():
            return {"term": self.__get_term_safe(), "vote_granted": False}
        # else if greater, update term and set up for election
        if term > self.__get_term_safe():
            self.__set_term_safe(term)
            self.voted_for = None
            self.__set_role_safe(Role.Follower)
        # if voted for is None or candidate_id, and candidate's log is up to date, grant vote
        if (self.voted_for is None or self.voted_for == candidate_id) and self.__log_up_to_date(last_log_index, last_log_term):
            self.voted_for = candidate_id
            return {"term": self.__get_term_safe(), "vote_granted": True}
        return {"term": self.__get_term_safe(), "vote_granted": False}

    def __handle_request_vote_candidate(self, term, candidate_id, last_log_index, last_log_term):
        # step down if higher term
        if term > self.__get_term_safe():
            self.__set_term_safe(term)
            self.voted_for = None
            self.__set_role_safe(Role.Follower)
            # no longer a candidate
            return self.__handle_request_vote_follower(term, candidate_id, last_log_index, last_log_term)
        
        # if not higher term, just a regular candidate --> doesn't vote for another candidate
        return {"term": self.__get_term_safe(), "vote_granted": False}

    def __handle_request_vote_leader(self, term, candidate_id, last_log_index, last_log_term):
        # lowk same thing as candidate
        # step down if higher term
        if term > self.__get_term_safe():
            self.__set_term_safe(term)
            self.voted_for = None
            self.__set_role_safe(Role.Follower)
            # no longer a candidate
            return self.__handle_request_vote_follower(term, candidate_id, last_log_index, last_log_term)
        
        # if not higher term, just a regular candidate --> doesn't vote for another candidate
        return {"term": self.__get_term_safe(), "vote_granted": False}

    def __log_up_to_date(self, last_log_index, last_log_term):
        if not self.log:
            return True
        with self.log_lock:
            last_entry = self.log[-1]
        return (last_log_term > last_entry.term) or (last_log_term == last_entry.term and last_log_index >= self.__get_log_length_safe() - 1)
        
    def __apply_log_to_mq(self, log):
        command = log.command.name
        body = log.body
        with self.consensus_cond:
            if command == Command.CREATE_TOPIC.name:
                topic = body["topic"]
                self.stored_results.append(self.queue.create_topic(topic))
                self.consensus_cond.notify_all()
            elif command == Command.PUSH_MESSAGE.name:
                topic = body["topic"]
                message = body["message"]
                self.stored_results.append(self.queue.push_message(topic, message))
                self.consensus_cond.notify_all()
            elif command == Command.POP_MESSAGE.name:
                topic = body["topic"]
                self.stored_results.append(self.queue.pop_message(topic))
                self.consensus_cond.notify_all()
            elif command == Command.GET_TOPICS.name:
                self.stored_results.append(self.queue.get_topics())
                self.consensus_cond.notify_all()
            else: 
                raise Exception("Invalid command type")
               
        
    
    def __start_election(self, executor):
        term = self.__get_term_safe() + 1
        self.__set_term_safe(term)
        self.voted_for = self.id # vot for self
        votes_received = 1
        # Submit tasks to the thread pool for each node
        futures = []
        other_nodes = self.__get_other_nodes_safe()
        for idx, _ in enumerate(self.__get_other_nodes_safe()):
            try:
                with self.log_lock:
                    prev_log_term = self.log[-1].term if self.log else 0
                futures.append(executor.submit(self.request_vote_for_node, idx, self.__get_term_safe(), self.id, self.__get_log_length_safe(), prev_log_term))
            except Exception as e:
                print("Error submitting request vote", e)
        # Wait for all tasks to complete and collect results
        time = self.__get_timeout_safe() - get_current_time_ms() - 0.01
        try:
            for future in as_completed(futures, timeout=time):
                if self.__get_role_safe() != Role.Candidate:
                    return 
                votes_received += future.result() if future.result() else 0
                if votes_received > (len(self.__get_other_nodes_safe()) + 1) // 2: # majority
                    self.__set_role_safe(Role.Leader)
                    self.leader_id = self.id
                    self.next_index = [self.__get_log_length_safe()] * len(self.__get_other_nodes_safe())
                    self.match_index = [0] * len(self.__get_other_nodes_safe()) 
                    return
        except TimeoutError:
            print("Timeout: Not all nodes responded in time")
        except Exception as e:
            print(f"MAJOR ERROR: {e}")
        finally:
            # print(f"[CANDIDATE]: Received {votes_received} votes as {self.id}")
            # if I already have a role
            if self.__get_role_safe() != Role.Candidate:
                return 
            if votes_received > (len(self.__get_other_nodes_safe()) + 1) // 2: # majority
                    self.__set_role_safe(Role.Leader)
                    self.leader_id = self.id
                    self.next_index = [self.__get_log_length_safe()] * len(self.__get_other_nodes_safe())
                    self.match_index = [0] * len(self.__get_other_nodes_safe())
                    return 
            self.__set_role_safe(Role.Candidate)
                
    def request_vote_for_node(self, idx, term, node_id, log_length, log_term):
        while self.__get_role_safe() == Role.Candidate:
            try:
                node = self.__get_other_nodes_safe()[idx]
                with self.log_lock:
                    prev_log_term = self.log[-1].term if self.log else 0
                response = node.root.request_vote(self.__get_term_safe(), self.id, self.__get_log_length_safe(), prev_log_term)
                if response["vote_granted"]:
                    return 1
                return 0
            except Exception as e:
                # Weren't able to request vote, connection probably not great
                time.sleep(SLEEP_TIME * 0.1)
    def __write_logs_to_disk(self):
        with self.log_lock:
            logs = [entry for entry in self.log]
        
        os.makedirs("./state", exist_ok=True)
        with open(f"./state/{self.id}.json", "w") as f:
            persistient_data = {
                "logs": [log.to_dict() for log in logs], 
                "term": self.__get_term_safe(),
                "voted_for": self.voted_for,
            }
            s = json.dumps(persistient_data)
            f.write(s)
      