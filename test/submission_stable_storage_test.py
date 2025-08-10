from test_utils import Swarm, Node, LEADER, FOLLOWER, CANDIDATE
import pytest
import time
import requests
import os
import json

NUM_NODES_ARRAY = [5]
SINGLE_NODE_ARRAY = [1]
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
        os.system("rm -rf state")
    swarm = Swarm(PROGRAM_FILE_PATH, num_nodes)
    swarm.start(ELECTION_TIMEOUT)
    yield swarm
    swarm.clean()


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
        if node != node_with_partial_inconsistient_state:
            node.start()
    wait_for_commit(ELECTION_TIMEOUT * 2)
    leader2 = swarm.get_leader_loop(3)
    assert (leader2 != None)
    # verify that the bad node's logs are fixed
    
    new_logs = node_with_partial_inconsistient_state.get_logs().json()["logs"]
    new_commit_index = node_with_partial_inconsistient_state.get_commit_index().json()
    leader_logs = leader2.get_logs().json()["logs"]
    leader_commit_index = leader2.get_commit_index().json()
    assert (leader2.i != node_with_partial_inconsistient_state.i)
    assert (leader_logs == new_logs)
    assert (new_commit_index == leader_commit_index)
    assert (new_logs != bad_logs)
