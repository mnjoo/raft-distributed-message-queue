# Design and Implementation
At a high level, we chose to implement Raft utilizing rpyc for RPC communication between nodes. We defined a new `MQNode` class which acts as our raft nodes. It contains all the necessary logic for the raft algorithm, handling timeouts, elections, application to the state machine, heartbeats, and more.

The RPC server lives outside of the `MQNode` class and is responsible for handling incoming requests from other nodes. It essentially acts as a wrapper around the `MQNode` class, making calls to `append_entries` and `request_vote` as necessary.

## Message Queue API
### The `MessageQueue` Class
Our `MessageQueue` class is defined in `mq_node.py`. This is essentially the "state machine" that Raft is supposed to replicate. 
It has the following methods that go hand and hand with the endpoints specified in the API:
- `create_message(topic: str, message: str) -> None`
- `get_message(topic: str) -> str`
- `get_topics(self,) -> list`
- `push_message(self, topic: str, message: str) -> bool`
- `pop_message(self, topic: str) -> Optional[str]`

Under the hood, it is a dictionary the maps topics to `deque` objects. Each `deque` object is a (double-ended) queue of messages for that topic.

### The API Endpoints
- In terms of the API itself, we implemented flask endpoints that meet the specifications outlined by the project guidelines. When a request is made by the API that is not a leader, the request is denied and returns a 403 status code, signifying that the requested node is not the leader. Each flask endpoint interacts with the `MQNode` class to handle the request -- this is where the raft algorithm comes into play to ensure that consensus is reached before any changes are made to the state machine and we can give a response to the client.
    - In practice, this looks like waiting for a condition variable to be signaled by the `MQNode` class, which signifies that the log entry has been committed to the state machine and that our result is available to return to the client in `stored_results`.

### Reaching Consensus
- When our node starts running, in `node.py` we start a thread that runs the `start` method of the `MQNode` class. This method essentially runs the node as their current role. 
- If the node is a leader it will: 
    -  Attempt to send a heartbeat to all the followers in the network.
        - This is done through `append_entries` method for each other node in our system using their rpyc connection (concurrently).
        - If this fails (either the follower is down or we timeout) we will attempt to reconnect to the follower in the background and the message will send again in the next heartbeat.
        - If we succeed in making the request, depending on what is returned we will update the `next_index` and `match_index` for that follower as necessary.
    - Once we make the request to all followers, we will check if we have a majority of followers that have replicated the log entry. If we do, we will commit the entry to the state machine.    
- If the node is a candidate it will:
    - Start an election by incrementing the term, voting for itself, and sending a `request_vote` request to all other nodes in the network (concurrently).
    - If we receive a majority of votes, we will change our role to leader and start sending heartbeats to all followers in the network.
- If the node is a follower it will:
    - It will apply and commit any entries if the commit index is greater than the last applied index.
    - It will also verify that we have not timeout and if we have, we will change our role to candidate and start an election.
    - It receives the heartbeat through the `append_entries` method and will respond to the leader with the appropriate information as defined in the Raft algorithm.
### Committing to the State Machine
- We commit to our state machine (the `MessageQueue` class) when we have a majority of nodes that have replicated the log entry. This is done in the `__apply_log_to_mq` method of the `MQNode` class. 
- This essentially just calls the appropriate method on the `MessageQueue` class to apply the log entry to the state machine. 
- We also store our result in `stored_results`, which is a list that stores the result of the action we took on the state machine. This is used to respond to the client that made the request, as we then use the condition variable `self.__response_cv` to notify the client that we have successfully committed the entry to the state machine. 
### Shortcomings
- Our implementation is limited in its multi-threaded capabilities due to the nature of Flask itself, and thus would not be suited for high-concurrency environments.
- Using a condition variable to notify clients means that requests might be blocked longer than necessary, leading to increased response times under high loads.
- Many of an MQNode's resources can be accessed and altered simultaneously. We mitigate this using locks (e.g. log_lock, term_lock) for safety. However, the use of locks could introduce additional contention and synchronization overhead, slowing down performance.

## Election
### Communication through RPC
- When we want to start an election, we use `rpyc` to send a `request_vote` request to all other nodes in the network.
- This is done concurrently through a threadpool executor, where we send the request to each node in the network.
- We then wait for all the responses to come back, and if we have a majority of votes we will change our role to leader and start sending heartbeats to all followers in the network.
### Creating timeouts
- Our timeouts are created utilizing `time.time()`. Essentially we have function called `create_timeout_time` that determine the absolute time that the timeout should occur. 
- From there as mentioned above, in our candidate and follower functions, we continuously check if the current time is greater than the timeout time. If it is, we will then change the role of the node to candidate and start an election.
### Handling elections
- When a node becomes a candidate, it will thread the function `__start_election`.
- This will increment the term of the node, vote for itself, and then send a `request_vote` request to all other nodes in the network (concurrently). 
- Once we receive a response from all the nodes (or a timeout occurs), we will check if we have a majority of votes. If we do, we will change our role to leader, initialize the `next_index` and `match_index` for all followers, and start sending heartbeats to all followers in the network.
- If we do not receive a majority of votes we start a new election by calling `__start_election` again.

### Shortcomings
- Because RPC connection is necessarily synchronous, to deal with the presence of many nodes and threads operating at once, we spawned a thread that attempts to check and recheck connection to the other nodes as a preventative measure so that we don't end up calling and waiting on an RPC method on a node that is no longer connected.

## Fault Tolerance
### Storing Persistent State
- As specified, we store `term`, `voted_for`, and `log` as our persistent state with the folder path `./state/{node_id}.json`. 
- This is done when our method `__write_logs_to_disk` is called in the `MQNode` class -- either when a follower receives an `append_entries` request or when a leader receives a request from a client. 
- When a node is wrongly terminated (SIGINT or SIGKILL) our state files persist and we can recover the state of the node when it is restarted. Our `init` method in the `MQNode` attempts to read from the state file and recover the state of the node for when the node is restarted, enabling us to have persistent state across node restarts.

### Reconnecting to the network and dealing with nodes that are down 
- When a node `x` is disconnected from the network (either killed/terminated/sleeping), it will not be able to respond to any requests from the network. Our algorithm utilizes future timeouts to handle this case. When a node takes too long to respond to a request (heartbeat, vote request, etc.), the node that sent the request will mark that the node is down and attempt to reconnect to it. 
- This is done through a method `__check_and_reconnect_connections(self,  config, executor)`. This method runs in a thread and periodically pings nodes in the network to verify that the connection is still alive. If it is not, we set the socket connection to `None`. For all socket connections that we have set to `None`, we attempt to reconnect to the node utilizing the information given in the configuration file through `rpyc.connect`.
- This thread is launched in the `start` method of the `MQNode` class. This also enables it so that not all nodes need to start immediately, but rather they can start at different times and still be able to connect to the network as they will constantly be attempting to connect to the other nodes in the network.

### Shortcomings
- When the leader sends an RPC to all nodes (e.g., in run_as_leader), it must wait for each node to respond or time out. If a node is unresponsive, we detect this by setting a timeout; if no result is received within the specified period, we assume the node is paused. However, in practice, this timeout may vary depending on factors such as network delays or long RPC processing times.


# References
- https://realpython.com/python-thread-lock/
    - How to use locks in Python
- https://stackoverflow.com/questions/18499497/how-to-process-sigterm-signal-gracefully
    - Dealing with SIGTERM in Python
- https://docs.python.org/3/library/concurrent.futures.html
    - Understanding futures and threadpool executor in python
- https://medium.com/@shashikantrbl123/understanding-condition-variables-in-python-for-thread-synchronization-329a166dfc9e
    - Condition variables in python 
- https://rpyc.readthedocs.io/en/latest/api/core_protocol.html
    - Using RPC in python, specifically ping, close, and connect
- https://raft.github.io/raft.pdf
    - Raft paper to understand algorithm and behavior
- https://raft.github.io
    - Raft simulations
- https://docs.python.org/3/library/dataclasses.html
    - Data classes in python
- https://www.geeksforgeeks.org/create-a-directory-in-python/
    - Making diretories in python
- https://stackoverflow.com/questions/6996603/how-can-i-delete-a-file-or-folder-in-python
    - deleting files and directories in python