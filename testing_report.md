# Testing 

## Message Queue API
To test the functionality of the message queue, we first created a client script to interact with our single server. Through this, we were able to verify initial accuracy of getting and setting topics and messages in the message queue. An example workflow would be creating two topics, creating a same topic and making sure it cannot be created, putting messages into those topics, and retrieving messages until there are no more messages left. 
Then, for more rigorous testing, we made several tests under the pytest framework (under # MESSAGE QUEUE TESTS in submission_test.py). These tested putting many messages concurrently and sequentially into the queue, then ensuring that each message (no more than the initial amount put) was able to be popped from the queue with accuracy.
- `test_concurrent_message_insertion`
    - Essentially justs inserts a lot of messages in our queue and verifies that all messages were added.
- `
## Election 
We tested the leader election process with several test cases.

1) regular election tests: a leader is elected in a cluster of varying sizes

2) election after failure: after a leader dies, a new leader is elected if and only if there are enough nodes alive to form a majority vote (no leader otherwise). we tested this on both a smaller and larger scale (i.e. forcing leaders to die in succession until no leader can be elected for a large # of nodes)

3) leader uniqueness: we ensure that no two leaders are elected simultaneously. This was verified through the included testing suite.

What each of our specific tests verifies:
- `test_can_recover_after_some_pause`: 
    - 1, 2 (for node paused)
- `test_can_recover_after_some_die_and_restart`: 
    - This tests that after a majority of nodes disconnect and the leader also disconnects, a new leader cannot be elected until a majority of nodes come back into the system.
    - 1, 2 (for node cleaned)
- `test_election_stress`:
    - This also tests that after a majority of nodes disconnect and the leader also disconnects, a new leader cannot be elected, while ensuring a leader is elected every time before that. This uses a larger system of nodes to test scale.
    - 1, 2 on a larger scale
- `test_leader_election_stress_with_logs`: 
    - Same as above, but verifies log replication accuracy as well.

Shortcomings:
- sometimes elections take multiple terms, which depends on the timeout
- This made it such that when identifying a leader, it was unclear if the leader was not found due to multiple failed elections or because of our implementation




## Fault Tolerance
We tested fault tolerance with several base test cases, and combinations of these test cases:

1. Leader failure: killing the leader and verifying a new leader is elected.

2. Node failures/restarts: killing and restarting nodes to make sure they correctly join the system and update their states/logs

3. Log consistency: followers correctly replicate logs from leader (contents, commit index), even after a failure (failed follower and failed leader)

4. stable storage: for all of the above, ensuring that information gets persisted in disk and used accurately on startup

We created the following tests to verify these issues:
- test_replication_stress_test

- test_replication_and_election_stress_test

- `test_is_commited_separate_from_logs`
    - This test verifies that when there are not enough nodes to commit a log, the log is not committed. This done by creating a swarm of nodes, sending a few requests, waiting for commit, and then killing a few nodes. We then send another request (threaded) and verify that the log is not committed but that it does exist in the logs.
    - This is used to test [2, 3]. 
- `test_leader_failure_and_recovery`
    - This test sends a few requests to a leader, cleans it, and then verifies that a new leader is elected. We then launch a few requests using threads, and then restart the leader, veriying it has the correct logs.
    - This is used to test [1, 2, 3].
- `test_nodes_stable_after_restart`
    - This test sends a few requests to a leader, then restarts 3 nodes. We then add new request and then verifies that the logs are consistent and that the nodes are stable.
    - This is used to test [2, 3]
- `test_recovery_after_3_kill_and_resume` [TODO]
    - This test sends a few requests to a leader, then pauses 3 nodes. We then add new requests and then verifies that the logs are consistent between the leader and the remaining alive node. We then start the paused nodes and verify that they are able to catch up on the logs. 
    - This is used to test [2, 3]
- `test_single_state_restored_and_clean`
    - This test sends a few requests to a leader, then kills the leader. It then comes back up and verifies that the state is restored. It then cleans the state and verifies that the state is clean.
    - This is used to test [1, 2, 4]
- `test_kill_all_nodes_verify_stable_storage` 
    - This test sends a few requests to a leader and then kills all nodes. It then starts a node and verifies that the state is restored and that it has the correct logs.
    - This is used to test [1, 2, 4]
- `test_logs_get_fixed_from_bad_state` 
    - This test takes a leader and kills it. It then sends a few requestions to a new leader, and then creates a faulty state file for the old leader with a bad log. It then restarts the old leader and verifies that the logs are fixed and match with the new leader. 
    - This is used to test [2, 3, 4]
- `test_logs_get_fixed_from_partial_inconsistient_log`
    - This test behaves as above, accept the old leader first receives a few requests and then is killed. A new leader then gets a few requests and we take the existing old leader's log and add faulty entries to it. We then restart the old leader and verify that the bad logs are fixed and match the new leader.
    - This is used to test [1, 2, 3, 4]
shortcomings
- In a testing environment, it was difficult to predict the time it would take for nodes to catch up on their logs. We mitigated this by making our test wait ELECTION_TIMEOUT number of seconds for the node to catch up before verifying its logs.
## Stress Testing



