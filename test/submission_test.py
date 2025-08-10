from test_utils import Swarm, Node, LEADER, FOLLOWER, CANDIDATE
import pytest
import time
import requests
import os
from collections import deque
import sys
import shutil
import threading
import random
import time
import json

from threading import Thread, Lock

SINGLE_NODE_ARRAY = [1]
NUM_NODES_ARRAY = [5]
MEDIUM_NUM_NODES_ARRAY = [7]
LARGE_NUM_NODES_ARRAY = [11]
PROGRAM_FILE_PATH = "../src/node.py"
TEST_TOPIC = "test_topic"
TEST_TOPIC_1 = "test_topic_1"

TEST_MESSAGE = "Test Message"
TEST_MESSAGE_1 = "Hello World 1!"
TEST_MESSAGE_2 = "Hello World 2!"
TEST_MESSAGE_3 = "Hello World 3!"
TEST_MESSAGE_4 = "Hello World 4!"
TEST_MESSAGE_5 = "Hello World 5!"
TEST_MESSAGE_6 = "Hello World 6!"
TEST_MESSAGE_7 = "Hello World 7!"
FINAL_MESSAGE = "Final Message"

ELECTION_TIMEOUT = 2.0
NUMBER_OF_LOOP_FOR_SEARCHING_LEADER = 3

BAD_STORAGE = {
    "logs": [
        {
            "command": "GET_TOPICS",
            "term": 0,
            "body": {}
        },
        {
            "command": "CREATE_TOPIC",
            "term": 1,
            "body": {
                "topic": "test_topic"
            }
        },
        {
            "command": "PUSH_MESSAGE",
            "term": 1,
            "body": {
                "topic": "test_topic",
                "message": "hello5"
            }
        },
        {
            "command": "PUSH_MESSAGE",
            "term": 1,
            "body": {
                "topic": "test_topic",
                "message": "hello5"
            }
        },
        {
            "command": "PUSH_MESSAGE",
            "term": 7,
            "body": {
                "topic": "test_topic",
                "message": "hello3"
            }
        },
        {
            "command": "GET_TOPICS",
            "term": 7,
            "body": {}
        }
    ],
    "term": 1,
    "voted_for": 4
}

@pytest.fixture
def swarm(num_nodes):
    if os.path.exists("state"):
        shutil.rmtree("state")
    swarm = Swarm(PROGRAM_FILE_PATH, num_nodes)
    swarm.start(ELECTION_TIMEOUT)
    yield swarm
    swarm.clean()


def wait_for_commit(seconds=1):
    time.sleep(seconds)

@pytest.fixture
def node():
    node = Swarm(PROGRAM_FILE_PATH, 1)[0]
    node.start()
    time.sleep(ELECTION_TIMEOUT)
    yield node
    node.clean()

@pytest.fixture
def node_with_test_topic():
    node = Swarm(PROGRAM_FILE_PATH, 1)[0]
    node.start()
    time.sleep(ELECTION_TIMEOUT)
    assert(node.create_topic(TEST_TOPIC).json() == {"success": True})
    yield node
    node.clean()

# MESSAGE QUEUE TESTS

def put_message_concurrently(node, topic, message, count):
    for i in range(count):
        assert(node.put_message(topic, message + str(i)).json() == {"success": True})

def test_concurrent_message_insertion(node_with_test_topic):
    num_threads = 10  
    messages_per_thread = 100  
    threads = []

    for i in range(num_threads):
        thread = threading.Thread(target=put_message_concurrently, args=(node_with_test_topic, TEST_TOPIC, TEST_MESSAGE, messages_per_thread))
        thread.start()
        threads.append(thread)

    for thread in threads:
        thread.join()

    inserted_set = set()
    expected_set = set([TEST_MESSAGE + str(i) for i in range(messages_per_thread)])

    total_messages = num_threads * messages_per_thread
    for i in range(total_messages):
        inserted_set.add(node_with_test_topic.get_message(TEST_TOPIC).json()["message"])
 
    assert(inserted_set == expected_set)

    assert(node_with_test_topic.get_message(TEST_TOPIC).json() == {"success": False})

def test_large_number_of_topics(node):
    num_topics = 100  
    topics = []

    for i in range(num_topics):
        topic = TEST_TOPIC + str(i)
        assert(node.create_topic(topic).json() == {"success": True})
        topics.append(topic)

    assert(node.get_topics().json() == {"success": True, "topics": topics})

    for topic in topics:
        assert(node.put_message(topic, TEST_MESSAGE).json() == {"success": True})
        assert(node.get_message(topic).json() == {"success": True, "message": TEST_MESSAGE})


NUM_TOPICS = 5
NUM_MESSAGES = 50
MESSAGES_TO_POP = 10
MESSAGES_TO_ADD = 2
TEST_MESSAGE = "Test Message"

def test_random_inserts_and_pops(node):
    topics = []
    for i in range(NUM_TOPICS):
        topic = f"test_topic_{i}"
        print(topic)
        assert(node.create_topic(topic).json() == {"success": True})
        topics.append(topic)
    
    # put messages randomly across the topics
    messages = []
    for i in range(NUM_MESSAGES):
        topic = random.choice(topics)
        message = TEST_MESSAGE + str(i)
        assert(node.put_message(topic, message).json() == {"success": True})
        messages.append((topic, message))
    
    # pop 10 messages and add 5 more, repeat until all messages are popped
    while messages:
        for _ in range(MESSAGES_TO_ADD):
            if len(messages) < NUM_MESSAGES:  
                topic = random.choice(topics)
                message = TEST_MESSAGE + str(random.randint(100, 200))  
                assert(node.put_message(topic, message).json() == {"success": True})
                messages.append((topic, message))
        for _ in range(MESSAGES_TO_POP):
            if not messages:
                break
            topic, message = messages.pop(0)
            assert(node.get_message(topic).json() == {"success": True, "message": message})
        
    # once everything is popped ad some more
    additional_messages = []
    for i in range(10):  
        topic = random.choice(topics)
        message = TEST_MESSAGE + str(random.randint(200, 300))
        assert(node.put_message(topic, message).json() == {"success": True})
        additional_messages.append((topic, message))
    
    # pop everythnig
    for topic, message in additional_messages:
        assert(node.get_message(topic).json() == {"success": True, "message": message})
    
    for topic in topics:
        assert(node.get_message(topic).json() == {"success": False})

    
# NODE FAILURE / RECOVERY TESTS
@pytest.mark.parametrize('num_nodes', NUM_NODES_ARRAY)
def test_is_commited_separate_from_logs(swarm: Swarm, num_nodes: int):
    leader1 = swarm.get_leader_loop(NUMBER_OF_LOOP_FOR_SEARCHING_LEADER)

    assert (leader1 != None)
    assert (leader1.create_topic(TEST_TOPIC).json() == {"success": True})
    assert (leader1.put_message(TEST_TOPIC, TEST_MESSAGE_1).json() == {"success": True})
    assert (leader1.put_message(TEST_TOPIC, TEST_MESSAGE_2).json() == {"success": True})
    assert (leader1.get_message(TEST_TOPIC).json() == {"success": True, "message": TEST_MESSAGE_1})
    assert (leader1.get_topics().json() == {"success": True, "topics": [TEST_TOPIC]})
    
    cleaned_nodes = swarm.clean_n_nodes_exclude_leader(3, ELECTION_TIMEOUT)
    
    alive_node_idx = 0
    for i in range(5):
        if i not in cleaned_nodes and i != leader1.i:
            alive_node_idx = i
            break
    alive_node = swarm[alive_node_idx]
    wait_for_commit(1)
    t1 = Thread(target=leader1.put_message, args=(TEST_TOPIC, TEST_MESSAGE_3))  
    t1.start()
    wait_for_commit(0.1)
    commit_index = alive_node.get_commit_index().json()["commit_index"]
    assert(commit_index <= 4)
    
    CORRECT_LOG_ORDER = ["create_topic", "push_message", "push_message", "pop_message", "get_topics", "push_message"]
    logs = alive_node.get_logs().json()["logs"]
    assert(len(logs) == len(CORRECT_LOG_ORDER))
    for i, correct_log in enumerate(CORRECT_LOG_ORDER):
        assert(logs[i] == correct_log)
    swarm.start_n_nodes(cleaned_nodes)
    t1.join()
    
# @pytest.mark.parametrize('num_nodes', NUM_NODES_ARRAY)
# def test_restart_node_after_half_log_replication(swarm: Swarm, num_nodes: int):
#     leader1 = swarm.get_leader_loop(NUMBER_OF_LOOP_FOR_SEARCHING_LEADER)

#     assert (leader1 != None)
#     assert leader1.create_topic(TEST_TOPIC).json() == {"success": True}
#     assert leader1.put_message(TEST_TOPIC, TEST_MESSAGE_1).json() == {"success": True}
#     assert leader1.put_message(TEST_TOPIC, TEST_MESSAGE_2).json() == {"success": True}
    
#     killed_node = swarm.kill_n_nodes_exclude_leader(1, ELECTION_TIMEOUT)[0]
    
#     t1 = Thread(target=leader1.put_message, args=(TEST_TOPIC, TEST_MESSAGE_3))  
#     t2 = Thread(target=leader1.put_message, args=(TEST_TOPIC, TEST_MESSAGE_4))
#     t3 = Thread(target=leader1.get_message, args=(TEST_TOPIC,))
#     t1.start()
#     t2.start()
#     t3.start()
    
#     swarm.resume_n_nodes([killed_node])
#     t1.join()
#     t2.join()
#     t3.join()
#     wait_for_commit(5)

#     resumed_node = swarm[killed_node]
#     logs = resumed_node.get_logs().json()["logs"]
#     commit_index = resumed_node.get_commit_index().json()["commit_index"]
#     leader_commit_index = leader1.get_commit_index().json()["commit_index"]

#     CORRECT_LOG_ORDER = leader1.get_logs().json()["logs"]

#     assert commit_index == leader_commit_index
#     assert logs == CORRECT_LOG_ORDER

@pytest.mark.parametrize('num_nodes', NUM_NODES_ARRAY)
def test_leader_failure_and_recovery(swarm: Swarm, num_nodes: int):
    leader1 = swarm.get_leader_loop(NUMBER_OF_LOOP_FOR_SEARCHING_LEADER)

    assert (leader1 != None)
    assert leader1.create_topic(TEST_TOPIC).json() == {"success": True}
    assert leader1.put_message(TEST_TOPIC, TEST_MESSAGE_1).json() == {"success": True}
    assert leader1.put_message(TEST_TOPIC, TEST_MESSAGE_2).json() == {"success": True}
    assert leader1.put_message(TEST_TOPIC, TEST_MESSAGE_3).json() == {"success": True}

    leader1_commit_index = leader1.get_commit_index().json()["commit_index"]

    leader1.commit_clean(ELECTION_TIMEOUT)

    new_leader = swarm.get_leader_loop(NUMBER_OF_LOOP_FOR_SEARCHING_LEADER)
    assert new_leader is not None
    assert new_leader.i != leader1.i  # new leader is different

    t1 = Thread(target=new_leader.put_message, args=(TEST_TOPIC, TEST_MESSAGE_3))  
    t2 = Thread(target=new_leader.put_message, args=(TEST_TOPIC, TEST_MESSAGE_4))
    t3 = Thread(target=new_leader.put_message, args=(TEST_TOPIC, TEST_MESSAGE_4))
    t4 = Thread(target=new_leader.get_message, args=(TEST_TOPIC,))
    t1.start()
    t2.start()
    t3.start()
    t4.start()

    leader1.restart()
    # wait_for_commit(5)
    t1.join()
    t2.join()
    t3.join()
    t4.join()
    wait_for_commit(5)

    # restarted_leader = swarm[leader1.i]
    
    # old leader does not immediately become leader
    assert swarm.get_leader_loop(NUMBER_OF_LOOP_FOR_SEARCHING_LEADER).i != leader1.i

    logs = leader1.get_logs().json()["logs"]
    leader1_commit_index = leader1.get_commit_index().json()["commit_index"]
    commit_index = new_leader.get_commit_index().json()["commit_index"]

    CORRECT_LOG_ORDER = new_leader.get_logs().json()["logs"]
    assert commit_index == leader1_commit_index
    assert logs == CORRECT_LOG_ORDER
    
@pytest.mark.parametrize('num_nodes', NUM_NODES_ARRAY)
def test_nodes_stable_after_restart(swarm: Swarm, num_nodes: int):
    leader1 = swarm.get_leader_loop(NUMBER_OF_LOOP_FOR_SEARCHING_LEADER)

    assert (leader1 != None)
    assert (leader1.create_topic(TEST_TOPIC).json() == {"success": True})
    assert (leader1.put_message(TEST_TOPIC, TEST_MESSAGE_1).json() == {"success": True})
    assert (leader1.put_message(TEST_TOPIC, TEST_MESSAGE_2).json() == {"success": True})
    assert (leader1.get_message(TEST_TOPIC).json() == {"success": True, "message": TEST_MESSAGE_1})
    assert (leader1.get_topics().json() == {"success": True, "topics": [TEST_TOPIC]})
    
    restarted_nodes = swarm.restart_n_nodes_exclude_leader(3, ELECTION_TIMEOUT)

    new_leader = swarm.get_leader_loop(NUMBER_OF_LOOP_FOR_SEARCHING_LEADER)

    alive_node_idx = 0
    for i in range(5):
        if i not in restarted_nodes and i != new_leader.i:
            alive_node_idx = i
            break
    alive_node = swarm[alive_node_idx]
    # get a new leader! but why?
    new_leader = swarm.get_leader_loop(NUMBER_OF_LOOP_FOR_SEARCHING_LEADER)
    new_leader.put_message(TEST_TOPIC, TEST_MESSAGE_3)
    wait_for_commit(2)
    commit_index = alive_node.get_commit_index().json()["commit_index"]
    # less than 5 cause not guaranteed to to be the one that committed
    assert(commit_index <= 5)
    logs = alive_node.get_logs().json()["logs"]
    CORRECT_LOG_ORDER = ["create_topic", "push_message", "push_message", "pop_message", "get_topics", "push_message"]
    for i, log in enumerate(logs):
        assert(log == CORRECT_LOG_ORDER[i])
    # wait_for_commit(10)
    same_log_match = 0
    same_commit_match = 0
    new_leader = swarm.get_leader_loop(NUMBER_OF_LOOP_FOR_SEARCHING_LEADER)
    commit_index = new_leader.get_commit_index().json()["commit_index"]
    for node in swarm.nodes:
        logs = node.get_logs().json()["logs"]
        if logs == CORRECT_LOG_ORDER:
            same_log_match += 1
        if node.get_commit_index().json()["commit_index"] == commit_index:
            same_commit_match += 1
            
    # assert majority have correct logs
    assert(same_log_match >= 3)
    # assert majority have correct commit index
    assert(same_commit_match >= 3)

@pytest.mark.parametrize('num_nodes', NUM_NODES_ARRAY)
def test_recovery_after_3_kill_and_start(swarm: Swarm, num_nodes: int):
    leader1 = swarm.get_leader_loop(NUMBER_OF_LOOP_FOR_SEARCHING_LEADER)

    assert (leader1 != None)
    assert (leader1.create_topic(TEST_TOPIC).json() == {"success": True})
    assert (leader1.put_message(TEST_TOPIC, TEST_MESSAGE_1).json() == {"success": True})
    assert (leader1.put_message(TEST_TOPIC, TEST_MESSAGE_2).json() == {"success": True})
    assert (leader1.get_message(TEST_TOPIC).json() == {"success": True, "message": TEST_MESSAGE_1})
    assert (leader1.get_topics().json() == {"success": True, "topics": [TEST_TOPIC]})
    
    assert(leader1.get_status().json()["role"] == LEADER)

    killed_nodes = swarm.kill_n_nodes_exclude_leader(3)

    # new_leader = swarm.get_leader_loop(NUMBER_OF_LOOP_FOR_SEARCHING_LEADER)
    new_leader = swarm.get_leader_loop_pause_tolerant(NUMBER_OF_LOOP_FOR_SEARCHING_LEADER)
    assert(leader1.get_status().json()["role"] == LEADER)
    
    assert(new_leader != None)
    
    alive_node_idx = 0
    for i in range(5):
        if i not in killed_nodes and i != new_leader.i:
            alive_node_idx = i
            break
    alive_node = swarm[alive_node_idx]
    t1 = Thread(target=new_leader.put_message, args=(TEST_TOPIC, TEST_MESSAGE_3))  
    t2 = Thread(target=new_leader.put_message, args=(TEST_TOPIC, TEST_MESSAGE_4))

    t1.start()
    t2.start()

    
    commit_index = alive_node.get_commit_index().json()["commit_index"]

    assert(commit_index <= 4)
    CORRECT_LOG_ORDER = ["create_topic", "push_message", "push_message", "pop_message", "get_topics", "push_message", "push_message",] #"pop_message", "get_topics", "push_message"]
    logs = alive_node.get_logs().json()["logs"]
    leader_logs = new_leader.get_logs().json()["logs"]
    assert(len(leader_logs) <= len(CORRECT_LOG_ORDER))
    assert(set(leader_logs) == set(CORRECT_LOG_ORDER))
    assert(len(logs) <= len(CORRECT_LOG_ORDER))
    assert(set(logs) <= set(leader_logs))
    
    swarm.start_n_nodes(killed_nodes)
    t1.join()
    t2.join()
    
    # # Since leader is not guaranteed to be the same after resume since n / 2 + 1 nodes were paused
    leader2 = swarm.get_leader_loop(NUMBER_OF_LOOP_FOR_SEARCHING_LEADER)
    leader_log = leader2.get_logs().json()["logs"]
    # since 7 logs are appended
    same_log_match = 0
    same_commit_match = 0
    commit_index = 6
    for node in swarm.nodes:
        logs = node.get_logs().json()["logs"]
        if logs == leader_log:
            same_log_match += 1
        if node.get_commit_index().json()["commit_index"] == commit_index:
            same_commit_match += 1

    # assert majority have correct logs
    assert(same_log_match >= 3)
    # assert majority have correct commit index
    assert(same_commit_match >= 3)



# STABLE STORAGE TESTS

def wait_for_commit(seconds=1):
    time.sleep(seconds)

@pytest.mark.parametrize('num_nodes', SINGLE_NODE_ARRAY)
def test_single_state_restored_and_clean(swarm: Swarm, num_nodes: int):
    node = swarm.nodes[0]
    assert node.create_topic(TEST_TOPIC).json() == {"success": True}
    assert node.put_message(TEST_TOPIC, TEST_MESSAGE_1).json() == {"success": True}
    assert node.put_message(TEST_TOPIC, TEST_MESSAGE_2).json() == {"success": True}
    assert node.get_message(TEST_TOPIC).json() == {"success": True, "message": TEST_MESSAGE_1}
    assert node.get_topics().json() == {"success": True, "topics": [TEST_TOPIC]}

    node.kill()
    node.start()
    wait_for_commit(ELECTION_TIMEOUT)
    assert node.get_topics().json() == {"success": True, "topics": [TEST_TOPIC]}
    assert node.get_message(TEST_TOPIC).json() == {"success": True, "message": TEST_MESSAGE_2}

    node.clean()
    node.start()
    wait_for_commit(ELECTION_TIMEOUT)
    assert node.get_topics().json() == {"success": True, "topics": []}
    assert node.get_message(TEST_TOPIC).json() == {"success": False}

@pytest.mark.parametrize('num_nodes', NUM_NODES_ARRAY)
def test_kill_all_nodes_verify_stable_storage(swarm: Swarm, num_nodes: int):
    leader = swarm.get_leader_loop(NUMBER_OF_LOOP_FOR_SEARCHING_LEADER)
    assert leader is not None

    assert leader.create_topic(TEST_TOPIC).json() == {"success": True}
    assert leader.put_message(TEST_TOPIC, TEST_MESSAGE_1).json() == {"success": True}
    assert leader.put_message(TEST_TOPIC, TEST_MESSAGE_2).json() == {"success": True}
    assert leader.get_message(TEST_TOPIC).json() == {"success": True, "message": TEST_MESSAGE_1}

    EXPECTED_LOGS = ["create_topic", "push_message", "push_message", "pop_message"]

    killed_nodes = swarm.kill_n_nodes(num_nodes)

    revived_node = swarm.start_n_nodes([0])[0]
    print(revived_node)
    print(f"revived node: {revived_node.i}")

    wait_for_commit(5) 

    logs = revived_node.get_logs().json()["logs"]
    print("logs on revived node:", logs)

    assert len(logs) == len(EXPECTED_LOGS)
    assert logs == EXPECTED_LOGS

@pytest.mark.parametrize('num_nodes', NUM_NODES_ARRAY)
def test_logs_get_fixed_from_bad_state(swarm: Swarm, num_nodes: int):
    node_with_bad_logs = swarm.get_leader_loop(3)
    assert (node_with_bad_logs != None)
    idx_of_bad_node = node_with_bad_logs.i
    node_with_bad_logs.commit_clean(ELECTION_TIMEOUT)
    
    leader1 = swarm.get_leader_loop(3)
    assert (leader1 != None)
    # add things to leader1
    assert (leader1.create_topic(TEST_TOPIC).json() == {"success": True})
    assert (leader1.put_message(TEST_TOPIC, TEST_MESSAGE_1).json() == {"success": True})
    assert (leader1.put_message(TEST_TOPIC, TEST_MESSAGE_2).json() == {"success": True})
    assert (leader1.get_message(TEST_TOPIC).json() == {"success": True, "message": TEST_MESSAGE_1})
    assert (leader1.get_topics().json() == {"success": True, "topics": [TEST_TOPIC]})
    
    # write bad logs to bad node
    with open(f"state/{idx_of_bad_node}.json", "w") as f:
        f.write(json.dumps(BAD_STORAGE))
    
    # restart bad node
    node_with_bad_logs.start()
    bad_logs = ['create_topic', 'push_message', 'push_message', 'push_message', 'get_topics']
    # verify the bad node's logs
    
    wait_for_commit(ELECTION_TIMEOUT)
    leader2 = swarm.get_leader_loop(3)
    assert (leader2 != None)
    # verify that the bad node's logs are fixed
    
    new_logs = node_with_bad_logs.get_logs().json()
    new_commit_index = node_with_bad_logs.get_commit_index().json()
    leader_logs = leader2.get_logs().json()
    leader_commit_index = leader2.get_commit_index().json()
    assert (leader2.i != node_with_bad_logs.i)
    assert (new_logs == leader_logs)
    assert (new_commit_index == leader_commit_index)
    assert (new_logs != bad_logs)

@pytest.mark.parametrize('num_nodes', NUM_NODES_ARRAY)
def test_logs_get_fixed_from_partial_inconsistient_log(swarm: Swarm, num_nodes: int):
    node_with_partial_inconsistient_state = swarm.get_leader_loop(3)
    assert (node_with_partial_inconsistient_state.create_topic(TEST_TOPIC).json() == {"success": True})
    assert (node_with_partial_inconsistient_state.put_message(TEST_TOPIC, TEST_MESSAGE_1).json() == {"success": True})
    assert (node_with_partial_inconsistient_state.put_message(TEST_TOPIC, TEST_MESSAGE_2).json() == {"success": True})
    assert (node_with_partial_inconsistient_state != None)
    idx_of_bad_node = node_with_partial_inconsistient_state.i
    wait_for_commit(ELECTION_TIMEOUT)
    node_with_partial_inconsistient_state.kill()
    # read the log 
    with open(f"state/{idx_of_bad_node}.json", "r") as f:
        data = json.loads(f.read())
    logs = data['logs']
    # add new logs
    
    term = logs[-1]['term']  
    logs.append({
        "command": "GET_TOPICS",
        "term": term,
        "body": {}
    })  
    logs.append({
        "command": "CREATE_TOPIC",
        "term": term,
        "body": {
            "topic": "test_topic_1"
        }
    })
    logs.append({
        "command": "PUSH_MESSAGE",
        "term": term,
        "body": {
            "topic": "test_topic_1",
            "message": "hello5"
        }
    })
    
    with open(f"state/{idx_of_bad_node}.json", "w") as f:
        f.write(json.dumps(data))
    
    leader1 = swarm.get_leader_loop(3)
    assert (leader1 != None)
    # add things to leader1
    assert (leader1.get_message(TEST_TOPIC).json() == {"success": True, "message": TEST_MESSAGE_1})
    assert (leader1.get_topics().json() == {"success": True, "topics": [TEST_TOPIC]})
    assert (leader1.create_topic(TEST_TOPIC_1).json() == {"success": True})
    
    for node in swarm.nodes:
        if node != node_with_partial_inconsistient_state:
            node.kill()
    # restart bad node
    node_with_partial_inconsistient_state.start()
    bad_logs = [log["command"].lower() for log in logs[1:]]
    # verify the bad node's logs
    assert (node_with_partial_inconsistient_state.get_logs().json()["logs"] == bad_logs)
    
    for node in swarm.nodes:
        if node.i != node_with_partial_inconsistient_state.i:
            node.start()
    wait_for_commit(ELECTION_TIMEOUT * 2)
    leader2 = swarm.get_leader_loop(3)
    assert (leader2 != None)
    # verify that the bad node's logs are fixed
    
    # new_logs = node_with_partial_inconsistient_state.get_logs().json()["logs"]
    new_commit_index = node_with_partial_inconsistient_state.get_commit_index().json()
    new_logs = node_with_partial_inconsistient_state.get_logs().json()["logs"]

    leader_logs = leader2.get_logs().json()["logs"]
    leader_commit_index = leader2.get_commit_index().json()
    assert (leader2.i != node_with_partial_inconsistient_state.i)
    assert (leader_logs == new_logs)
    assert (new_commit_index == leader_commit_index)
    assert (new_logs != bad_logs)


# ELECTION TESTS

@pytest.mark.parametrize('num_nodes', NUM_NODES_ARRAY)
def test_can_recover_after_some_pause(swarm: Swarm, num_nodes: int):
    leader1 = swarm.get_leader_loop(3)
    assert (leader1 != None)
    killed_nodes = swarm.kill_n_nodes_exclude_leader(3)
    leader1 = swarm.get_leader_loop(3)
    leader1.commit_clean(ELECTION_TIMEOUT)

    leader2 = swarm.get_leader_loop_pause_tolerant(3)
    # can't be the same leader
    assert (leader2 == None)
    
    
    swarm.start_n_nodes(killed_nodes)
    time.sleep(ELECTION_TIMEOUT)

    leader2 = swarm.get_leader_loop(3)
    assert (leader2 != None)
    
@pytest.mark.parametrize('num_nodes', NUM_NODES_ARRAY)
def test_can_recover_after_some_die_and_restart(swarm: Swarm, num_nodes: int):
    leader1 = swarm.get_leader_loop(3)
    assert (leader1 != None)
    
    cleaned_nodes = swarm.clean_n_nodes_exclude_leader(2, ELECTION_TIMEOUT)
    leader1 = swarm.get_leader_loop(3)
    leader1.commit_clean(ELECTION_TIMEOUT)
    
    
    leader2 = swarm.get_leader_loop(3)
    assert (leader2 == None)
    
    
    for i in cleaned_nodes:
        swarm[i].start()
    time.sleep(ELECTION_TIMEOUT)
    time.sleep(ELECTION_TIMEOUT)
    leader2 = swarm.get_leader_loop(3)
    assert (leader2 != None)
    
@pytest.mark.parametrize('num_nodes', LARGE_NUM_NODES_ARRAY)
def test_election_stress(swarm: Swarm, num_nodes):
    # Clean 5 nodes, check leader. Clean 1 more verify no leader. No looping here
    previous_leaders = set()
    
    # Clean 1st
    leader = swarm.get_leader_loop(3)
    assert (leader != None)
    assert (leader.i not in previous_leaders)
    previous_leaders.add(leader.i)
    leader.commit_clean(ELECTION_TIMEOUT)
    
    # Clean 2nd
    leader = swarm.get_leader_loop(3)
    assert (leader != None)
    assert (leader.i not in previous_leaders)
    previous_leaders.add(leader.i)
    leader.commit_clean(ELECTION_TIMEOUT * 1.1)
    
    # Clean 3rd
    leader = swarm.get_leader_loop(3)
    assert (leader != None)
    assert (leader.i not in previous_leaders)
    previous_leaders.add(leader.i)
    leader.commit_clean(ELECTION_TIMEOUT * 1.2)
    
    # Clean 4th
    leader = swarm.get_leader_loop(3)
    assert (leader != None)
    assert (leader.i not in previous_leaders)
    previous_leaders.add(leader.i)
    leader.commit_clean(ELECTION_TIMEOUT * 1.3)
    
    # Clean 5th
    leader = swarm.get_leader_loop(3)
    assert (leader != None)
    assert (leader.i not in previous_leaders)
    previous_leaders.add(leader.i)
    leader.commit_clean(ELECTION_TIMEOUT * 1.4)
    
    # Clean 6th
    leader = swarm.get_leader_loop(3)
    assert (leader != None)
    assert (leader.i not in previous_leaders)
    previous_leaders.add(leader.i)
    leader.commit_clean(ELECTION_TIMEOUT * 1.5)
    
    # This is after 6 cleans, so no leader
    leader = swarm.get_leader_loop(3)
    assert (leader == None)

@pytest.mark.parametrize('num_nodes', NUM_NODES_ARRAY)
def test_no_leader_elected_without_majority(swarm: Swarm, num_nodes: int):
    leader1 = swarm.get_leader_loop(NUMBER_OF_LOOP_FOR_SEARCHING_LEADER)
    assert (leader1 != None)
    leader1.commit_clean(ELECTION_TIMEOUT)
    
    leader2 = swarm.get_leader_loop(NUMBER_OF_LOOP_FOR_SEARCHING_LEADER)
    assert (leader2 != None)
    leader2.commit_clean(ELECTION_TIMEOUT)

    leader3 = swarm.get_leader_loop(NUMBER_OF_LOOP_FOR_SEARCHING_LEADER)
    assert (leader3 != None)
    leader3.commit_clean(ELECTION_TIMEOUT)

    leader4 = swarm.get_leader_loop(NUMBER_OF_LOOP_FOR_SEARCHING_LEADER)
    assert (leader4 == None)

@pytest.mark.parametrize('num_nodes', NUM_NODES_ARRAY)
def test_leader_election_stress_with_logs(swarm: Swarm, num_nodes: int):
    leader1 = swarm.get_leader_loop(NUMBER_OF_LOOP_FOR_SEARCHING_LEADER)
    assert (leader1 != None)
    
    assert (leader1.create_topic(TEST_TOPIC).json() == {"success": True})
    assert (leader1.put_message(TEST_TOPIC, TEST_MESSAGE_1).json() == {"success": True})
    assert (leader1.put_message(TEST_TOPIC, TEST_MESSAGE_2).json() == {"success": True})

    logs1 = leader1.get_logs().json() 
    assert len(logs1["logs"]) >= 3  

    leader1.commit_clean(ELECTION_TIMEOUT)
    
    leader2 = swarm.get_leader_loop(NUMBER_OF_LOOP_FOR_SEARCHING_LEADER)
    assert (leader2 != None)

    assert (leader2.put_message(TEST_TOPIC, TEST_MESSAGE_3).json() == {"success": True})
    assert (leader2.get_message(TEST_TOPIC).json() == {"success": True, "message": TEST_MESSAGE_1})
    assert (leader2.get_message(TEST_TOPIC).json() == {"success": True, "message": TEST_MESSAGE_2})
    assert (leader2.get_message(TEST_TOPIC).json() == {"success": True, "message": TEST_MESSAGE_3})

    logs2 = leader2.get_logs().json()
    assert len(logs2["logs"]) > len(logs1["logs"]) 

    leader2.commit_clean(ELECTION_TIMEOUT)
    leader3 = swarm.get_leader_loop(NUMBER_OF_LOOP_FOR_SEARCHING_LEADER)
    assert (leader3 != None)
    
    assert (leader3.put_message(TEST_TOPIC, TEST_MESSAGE_4).json() == {"success": True})
    assert (leader3.get_message(TEST_TOPIC).json() == {"success": True, "message": TEST_MESSAGE_4})

    logs3 = leader3.get_logs().json()
    assert len(logs3["logs"]) > len(logs2["logs"])  
    
    # no majority so no leader
    leader3.commit_clean(ELECTION_TIMEOUT)
    leader4 = swarm.get_leader_loop(NUMBER_OF_LOOP_FOR_SEARCHING_LEADER)
    assert (leader4 == None)

    leader1.start()
    logs1 = leader1.get_logs().json()
    assert(len(logs1["logs"]) <= len(logs3["logs"]))

    leader4 = swarm.get_leader_loop(NUMBER_OF_LOOP_FOR_SEARCHING_LEADER)
    assert (leader4 != None)
    assert (leader4 != leader1)

    assert (leader4.put_message(TEST_TOPIC, TEST_MESSAGE_5).json() == {"success": True})
    assert (leader4.get_message(TEST_TOPIC).json() == {"success": True, "message": TEST_MESSAGE_5})

    logs4 = leader4.get_logs().json()
    assert len(logs4["logs"]) > len(logs3["logs"])  # Ensure that leader4 has new log entries after the election
    
    # # once again no majority
    leader4.commit_clean(ELECTION_TIMEOUT)
    leader5 = swarm.get_leader_loop(NUMBER_OF_LOOP_FOR_SEARCHING_LEADER)
    assert (leader5 == None)

    wait_for_commit(5)
    logs1 = leader1.get_logs().json()
    assert(len(logs1["logs"]) == len(logs4["logs"]))

    
# REPLICATION + ELECTION STRESS TESTS 
@pytest.mark.parametrize('num_nodes', NUM_NODES_ARRAY)
def test_replication_stress_test(swarm: Swarm, num_nodes: int):
    leader1 = swarm.get_leader_loop(NUMBER_OF_LOOP_FOR_SEARCHING_LEADER)

    assert (leader1 != None)
    assert (leader1.create_topic(TEST_TOPIC).json() == {"success": True})
    assert (leader1.put_message(TEST_TOPIC, TEST_MESSAGE_1).json() == {"success": True})
    assert (leader1.put_message(TEST_TOPIC, TEST_MESSAGE_2).json() == {"success": True})
    assert (leader1.get_message(TEST_TOPIC).json() == {"success": True, "message": TEST_MESSAGE_1})
    assert (leader1.get_message(TEST_TOPIC).json() == {"success": True, "message": TEST_MESSAGE_2})
    
    leader1.commit_clean(ELECTION_TIMEOUT)
    
    leader2 = swarm.get_leader_loop(NUMBER_OF_LOOP_FOR_SEARCHING_LEADER)
    assert (leader2 != None)

    assert (leader2.put_message(TEST_TOPIC, TEST_MESSAGE_3).json() == {"success": True})
    assert (leader2.create_topic(TEST_TOPIC_1).json() == {"success": True})
    assert (leader2.put_message(TEST_TOPIC_1, TEST_MESSAGE_4).json() == {"success": True})
    assert (leader2.get_message(TEST_TOPIC).json() == {"success": True, "message": TEST_MESSAGE_3})
    assert (leader2.get_message(TEST_TOPIC).json() == {"success": False})
    assert (leader2.put_message(TEST_TOPIC, TEST_MESSAGE_5).json() == {"success": True})
    
    leader2.commit_clean(ELECTION_TIMEOUT)
    leader3 = swarm.get_leader_loop(NUMBER_OF_LOOP_FOR_SEARCHING_LEADER)
    assert (leader3 != None)
    
    assert (leader3.put_message(TEST_TOPIC_1, TEST_MESSAGE_6).json() == {"success": True})
    assert (leader3.put_message(TEST_TOPIC_1, TEST_MESSAGE_7).json() == {"success": True})
    assert (leader3.get_message(TEST_TOPIC_1).json() == {"success": True, "message": TEST_MESSAGE_4})
    assert (leader3.get_message(TEST_TOPIC_1).json() == {"success": True, "message": TEST_MESSAGE_6})
    assert (leader3.get_message(TEST_TOPIC_1).json() == {"success": True, "message": TEST_MESSAGE_7})
    assert (leader3.get_message(TEST_TOPIC_1).json() == {"success": False})
    assert (leader3.get_message(TEST_TOPIC).json() == {"success": True, "message": TEST_MESSAGE_5})
    assert (leader3.get_topics().json() == {"success": True, "topics": [TEST_TOPIC, TEST_TOPIC_1]})
    

@pytest.mark.parametrize('num_nodes', NUM_NODES_ARRAY)
def test_replication_and_election_stress_test(swarm: Swarm, num_nodes: int):
    queue = deque()
    leader1 = swarm.get_leader_loop(NUMBER_OF_LOOP_FOR_SEARCHING_LEADER)
    assert (leader1.create_topic(TEST_TOPIC).json() == {"success": True})
    assert (leader1.put_message(TEST_TOPIC, TEST_MESSAGE_1).json() == {"success": True})
    queue.append(TEST_MESSAGE_1)
    assert (leader1.put_message(TEST_TOPIC, TEST_MESSAGE_2).json() == {"success": True})
    queue.append(TEST_MESSAGE_2)
    for i in range(10): 
        leader1 = swarm.get_leader_loop(NUMBER_OF_LOOP_FOR_SEARCHING_LEADER)
        assert (leader1 != None)
        killed_nodes = swarm.kill_n_nodes_exclude_nodes(2, [leader1])
        assert (leader1.get_message(TEST_TOPIC).json() == {"success": True, "message": queue.popleft()})
        assert (leader1.get_message(TEST_TOPIC).json() == {"success": True, "message": queue.popleft()})
        assert (leader1.put_message(TEST_TOPIC, f"{TEST_MESSAGE}{i}").json() == {"success": True})
        queue.append(f"{TEST_MESSAGE}{i}")
        assert (leader1.get_message(TEST_TOPIC).json() == {"success": True, "message": queue.popleft()})
        assert (leader1.put_message(TEST_TOPIC, f"{TEST_MESSAGE}{i + 0.1}").json() == {"success": True})
        queue.append(f"{TEST_MESSAGE}{i + 0.1}")
        assert (leader1.get_message(TEST_TOPIC).json() == {"success": True, "message": queue.popleft()})
        assert (leader1.put_message(TEST_TOPIC, f"{TEST_MESSAGE}{i + 0.2}").json() == {"success": True})
        queue.append(f"{TEST_MESSAGE}{i + 0.2}")
        
        wait_for_commit(ELECTION_TIMEOUT)
        assert(leader1.get_status().json()["role"] == LEADER)
        leader1.kill()
        swarm.start_n_nodes(killed_nodes)
        wait_for_commit(ELECTION_TIMEOUT)
        
        leader2 = swarm.get_leader_loop(NUMBER_OF_LOOP_FOR_SEARCHING_LEADER)
        assert (leader2.i not in killed_nodes)
        assert (leader2 != None)
        assert (leader2.get_message(TEST_TOPIC).json() == {"success": True, "message": queue.popleft()})
        assert (leader2.put_message(TEST_TOPIC, f"{TEST_MESSAGE}{i + 0.3}").json() == {"success": True})
        queue.append(f"{TEST_MESSAGE}{i + 0.3}")
        assert (leader2.put_message(TEST_TOPIC, f"{TEST_MESSAGE}{i + 0.4}").json() == {"success": True})
        queue.append(f"{TEST_MESSAGE}{i + 0.4}")
        assert (leader2.put_message(TEST_TOPIC, f"{TEST_MESSAGE}{i + 0.5}").json() == {"success": True})
        queue.append(f"{TEST_MESSAGE}{i + 0.5}")
        assert (leader2.get_message(TEST_TOPIC).json() == {"success": True, "message": queue.popleft()})
        
        leader1.start()
    
    leader1 = swarm.get_leader_loop(NUMBER_OF_LOOP_FOR_SEARCHING_LEADER)
    assert (leader1 != None)
    assert (leader1.get_message(TEST_TOPIC).json() == {"success": True, "message": queue.popleft()})
    assert (leader1.get_message(TEST_TOPIC).json() == {"success": True, "message": queue.popleft()})
    assert (leader1.get_message(TEST_TOPIC).json() == {"success": False})

swarm_lock = Lock()
killed_nodes = set()
def threadable_push_and_pop_from_queue_five_rounds(swarm: Swarm, topic_name: str, thread_errors = []):
    try:
        queue = deque()
        leader1 = swarm.get_leader_loop(NUMBER_OF_LOOP_FOR_SEARCHING_LEADER)
        assert (leader1.create_topic(topic_name).json() == {"success": True})
        assert (leader1.put_message(topic_name, TEST_MESSAGE_1).json() == {"success": True})
        queue.append(TEST_MESSAGE_1)
        assert (leader1.put_message(topic_name, TEST_MESSAGE_2).json() == {"success": True})
        queue.append(TEST_MESSAGE_2)
        for i in range(5): 
            leader1 = swarm.get_leader_loop(NUMBER_OF_LOOP_FOR_SEARCHING_LEADER)
            # with swarm_lock:
            #     killed_nodes.add(swarm.kill_n_nodes_exclude_nodes(1, [leader1])[0])
            assert (leader1 != None)
            assert (leader1.get_message(topic_name).json() == {"success": True, "message": queue.popleft()})
            assert (leader1.get_message(topic_name).json() == {"success": True, "message": queue.popleft()})
            assert (leader1.put_message(topic_name, f"{TEST_MESSAGE}{i}").json() == {"success": True})
            queue.append(f"{TEST_MESSAGE}{i}")
            assert (leader1.get_message(topic_name).json() == {"success": True, "message": queue.popleft()})
            assert (leader1.put_message(topic_name, f"{TEST_MESSAGE}{i + 0.1}").json() == {"success": True})
            queue.append(f"{TEST_MESSAGE}{i + 0.1}")
            assert (leader1.get_message(topic_name).json() == {"success": True, "message": queue.popleft()})
            assert (leader1.put_message(topic_name, f"{TEST_MESSAGE}{i + 0.2}").json() == {"success": True})
            queue.append(f"{TEST_MESSAGE}{i + 0.2}")

            leader2 = swarm.get_leader_loop(NUMBER_OF_LOOP_FOR_SEARCHING_LEADER)
            assert (leader2 != None)
            assert (leader2.get_message(topic_name).json() == {"success": True, "message": queue.popleft()})
            assert (leader2.put_message(topic_name, f"{TEST_MESSAGE}{i + 0.3}").json() == {"success": True})
            queue.append(f"{TEST_MESSAGE}{i + 0.3}")
            assert (leader2.put_message(topic_name, f"{TEST_MESSAGE}{i + 0.4}").json() == {"success": True})
            queue.append(f"{TEST_MESSAGE}{i + 0.4}")
            assert (leader2.put_message(topic_name, f"{TEST_MESSAGE}{i + 0.5}").json() == {"success": True})
            queue.append(f"{TEST_MESSAGE}{i + 0.5}")
            assert (leader2.get_message(topic_name).json() == {"success": True, "message": queue.popleft()})
            

        leader1 = swarm.get_leader_loop(NUMBER_OF_LOOP_FOR_SEARCHING_LEADER)
        assert (leader1 != None)
        assert (leader1.get_message(topic_name).json() == {"success": True, "message": queue.popleft()})
        assert (leader1.get_message(topic_name).json() == {"success": True, "message": queue.popleft()})
        assert (leader1.put_message(topic_name, FINAL_MESSAGE).json() == {"success": True})
    except Exception as e:
        with swarm_lock:
            thread_errors.append(e)
        
@pytest.mark.parametrize('num_nodes', NUM_NODES_ARRAY)
def test_concurrent_replication_and_election_stress_test(swarm: Swarm, num_nodes: int):
    thread_errors = []
    t1 = Thread(target=threadable_push_and_pop_from_queue_five_rounds, args=(swarm, TEST_TOPIC, thread_errors))
    t2 = Thread(target=threadable_push_and_pop_from_queue_five_rounds, args=(swarm, TEST_TOPIC_1, thread_errors))
    t1.start()
    t2.start()
    t1.join()
    t2.join()
    leader1 = swarm.get_leader_loop(NUMBER_OF_LOOP_FOR_SEARCHING_LEADER)
    
    assert (thread_errors == [])
    assert (leader1 != None)
    assert (set(leader1.get_topics().json()["topics"])== set([TEST_TOPIC, TEST_TOPIC_1]))
    assert (leader1.get_message(TEST_TOPIC).json() == {"success": True, "message": FINAL_MESSAGE})
    assert (leader1.get_message(TEST_TOPIC_1).json() == {"success": True, "message": FINAL_MESSAGE})
    swarm.clean()

