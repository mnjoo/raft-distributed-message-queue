from test_utils import Swarm, Node, LEADER, FOLLOWER, CANDIDATE
import pytest
import time
import requests
import os

from threading import Thread

NUM_NODES_ARRAY = [5]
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

ELECTION_TIMEOUT = 2.0
NUMBER_OF_LOOP_FOR_SEARCHING_LEADER = 3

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

@pytest.mark.parametrize('num_nodes', NUM_NODES_ARRAY)
def test_can_recover_after_some_pause(swarm: Swarm, num_nodes: int):
    leader1 = swarm.get_leader_loop(3)
    assert (leader1 != None)
    paused_nodes = swarm.pause_n_nodes_exclude_leader(3)
    leader1 = swarm.get_leader_loop(3)
    leader1.commit_clean(ELECTION_TIMEOUT)

    leader2 = swarm.get_leader_loop_pause_tolerant(3)
    # can't be the same leader
    assert (leader2 == None)
    
    
    swarm.resume_n_nodes(paused_nodes)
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

    
