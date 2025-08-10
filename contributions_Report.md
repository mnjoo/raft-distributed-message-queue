Minjoo Song: mnjoo@uchicago.edu
Nicholas Lee: nicholaslee@uchicago.edu

Overall both partners did an equal amount of work on the project, where most coding was pair programmed. We also communicated asynchronously through text to divide work and debug issues.
Our first meeting we implemented the Message Queue API and designed our Raft implementation, creating the MessageQueue class, the flask endpoints for the API, the RPC server, and the interface of the MQNode class.
We then asynchronously handled the inital implementation of the Raft algorithm.
1. Minjoo implemented the election logic through the request_vote method and implemented timeouts.
2. Nicholas implemented the heartbeat logic and the append_entries logic.
We then met again to integrate our work and debug the Raft implementation adding __check_and_reconnect_connections method to handle nodes disconnecting from the network.
We then divided some more work asynchronously, specifically writing tests for the Raft implementation. Nicholas focused on stress tests and election tests, while Minjoo focused on replication tests. Both also worked on stable storage tests.
We spent Friday, Saturday, and Sunday of 9th debugging tests, writing more tests, and verifying that our implementation was correct.