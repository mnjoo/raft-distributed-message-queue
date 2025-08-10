

# Queue Requirements
- Must use flask for this
- The queue organized by topics.
    - Each topic has a queue of messages
## Required enpoints 
### PUT /topic 
- Create a new topic
- Request body: 
```json
{
    "topic": "topic_name"
}
```

### GET /topic
- Get all topics
- Response body: 
```json
{
    "topics": ["topic1", "topic2"]
}
```

### PUT /message 
- Create a new message
- Request body: 
```json
{
    "topic": "topic_name",
    "message": "message"
}
```

### GET /message/<topic_name>
- Get next message from topic and pop it
- Response body: 
```json
{
    "message": "message"
}
```

### Get /status
- Get status of the node
- Response body: 
```json
{
    "status": "STATUS_TYPE"
}
```

## Roles of a Node
```python
LEADER = 0
CANDIDATE = 1
FOLLOWER = 2
```

# Node Requirements
- Protocol for communication between nodes is not specified
    - Use RPC?
- Only leaders handle requests, if not a leader, forward request to leader.
    - In practice this looks like rejecting the request and giving info about the leader.
- A node needs to store the following:
    - Current term
    - Log 
    - Role
    - The queue
    - voted_for (NULLABLE)
    - On all servers:
        - commit_index (Might be advantageous to structure log for this)
            - Last committed index in the log
        - last_applied 
            - Last applied index in the log. (Is this the same as commit_index?)
    - On the leader:
        - next_index 
            - The next index of the next log entry. 
        - match_index
            - The highest index that the leader knows is replicated on all the followers 
- It also needs to have to functions:
## append_entries(term, lead_id, prev_log_index, prev_log_term, entries, leader_commit) -> (term, success)
- Basically a leader's heartbeat, used by the leader to send log entries to followers
- Needs to be called for each node, multithreaded.
## request_vote(term, candidate_id, last_log_index, last_log_term) -> (term, vote_granted)
- Used by candidates to request votes from followers
- Needs to contact all the other nodes
- Thread to trigger reset of election timeout
    - If thread reaches end, node becomes candidate
- 



# Log
```python
class Log():
    def __init__():
        // store operation
        // store term
        // store index
        // store commit_index
```
