from flask import Flask, request, jsonify
import json
import sys 
import rpyc 
import time
from rpyc.utils.server import ThreadedServer
from threading import Thread
from mq_node import MQNode, Role
from log_entry import LogEntry
from command import Command
rpyc.core.protocol.DEFAULT_CONFIG['allow_pickle'] = True
import signal
import os

app = Flask(__name__)

class RPC_Node(rpyc.Service):
    def __init__(self):
        pass 
    def exposed_append_entries(self, term, leader_id, prev_log_index, prev_log_term, entries, leader_commit):
        return node.append_entries(term, leader_id, prev_log_index, prev_log_term, entries, leader_commit)
    def exposed_request_vote(self, term, candidate_id, last_log_index, last_log_term):
        return node.request_vote(term, candidate_id, last_log_index, last_log_term)
        
@app.route('/topic', methods=['PUT'])
def create_topic():
    global node
    if node.role != Role.Leader:
        return jsonify({'success': False, 'error': 'Not Leader'}), 403
    success = False
    data = request.get_json()
    if "topic" not in data:
        return jsonify({'success': success}), 400
    
    
    topic = data['topic']
    log_entry = LogEntry(command=Command.CREATE_TOPIC, term=node.term, body={'topic': topic})
    result_length = node.append_to_log(log_entry)
    
    with node.consensus_cond:
        while len(node.stored_results) < result_length:
            node.consensus_cond.wait()
            
    success = node.stored_results[result_length - 1]
    
    return jsonify({'success': success}), 200

@app.route('/topic', methods=['GET'])
def get_topics():
    global node
    if node.role != Role.Leader:
        return jsonify({'success': False, 'error': 'Not Leader'}), 403
    
    log_entry = LogEntry(command=Command.GET_TOPICS, term=node.term, body={})
    result_length = node.append_to_log(log_entry) 
    
    with node.consensus_cond:
        while len(node.stored_results) < result_length:
            node.consensus_cond.wait()

    topics = node.stored_results[result_length - 1]
    return jsonify({'success': True, 'topics': topics}), 200
    

@app.route('/message/<topic>', methods=['GET'])
def get_message(topic: str):
    global node
    if node.role != Role.Leader:
        return jsonify({'success': False, 'error': 'Not Leader'}), 403
    
    log_entry = LogEntry(command=Command.POP_MESSAGE, term=node.term, body={"topic": topic})
    result_length = node.append_to_log(log_entry)

    with node.consensus_cond:
        while len(node.stored_results) < result_length:
            node.consensus_cond.wait()

    message = node.stored_results[result_length - 1]
    if message is not None:
        return jsonify({'success': True, "message": message}), 200
    else:
        return jsonify({'success': False}), 200
    

@app.route('/message', methods=['PUT'])
def push_message():
    global node
    if node.role != Role.Leader:
        return jsonify({'success': False, 'error': 'Not Leader'}), 403
    success = False
    
    data = request.get_json()   
    if "topic" not in data or "message" not in data:
        return jsonify({'success': success}), 400
    
    topic = data['topic']
    message = data['message']
    log_entry = LogEntry(command=Command.PUSH_MESSAGE, term=node.term, body={'topic': topic, 'message': message})
    result_length = node.append_to_log(log_entry)
    with node.consensus_cond:
        while len(node.stored_results) < result_length:
            node.consensus_cond.wait()
            

    success = node.stored_results[result_length - 1]
    
    return jsonify({'success': success}), 200

@app.route('/status', methods=['GET'])
def get_status():
    return jsonify({'role': node.role.name, 'term': node.term}), 200

# TEST ENDPOINTS
@app.route('/logs', methods=['GET'])
def get_logs():
    logs = []
    for entry in node.log[1:]:
        logs.append(entry.command.name.lower())
    return jsonify({'logs': logs}), 200

@app.route('/commit_index', methods=['GET'])
def get_commit_index():
    return jsonify({'commit_index': node.commit_index - 1}), 200

@app.route('/leader', methods=['GET'])
def get_leader():
    global node
    return jsonify({'leader_id': node.leader_id}), 200

@app.route('/term', methods=['GET'])
def get_term():
    # TODO REMOVE?
    global node
    return jsonify({'term': node.term}), 200
   
   
# handle when to termiante gracefully
def handle_sigterm(sig, frame):
    global node
    # remove state file
    if os.path.exists(f"./state/{node.id}.json"):
        os.remove(f"./state/{node.id}.json")
    os._exit(0)
   
def handle_sigint(sig, frame):
    global node, server
    # keep state file
    server.close()
    os._exit(0)
    
signal.signal(signal.SIGTERM, handle_sigterm) 
signal.signal(signal.SIGINT, handle_sigint)
if __name__ == '__main__':
    global node, server
    if len(sys.argv) != 3:
        print ("Usage: python3 node.py <path_to_config> <index>")
        sys.exit(1)
    config_path = sys.argv[1]
    index = int(sys.argv[2])
    with open(config_path) as f:
        config = json.load(f)
    node = MQNode(index, len(config["addresses"]))
    address = config["addresses"][index]
    server = ThreadedServer(RPC_Node, port=address["internal_port"],  protocol_config = rpyc.core.protocol.DEFAULT_CONFIG)
    rpc_server_thread = Thread(target=server.start)
    node_thread = Thread(target=lambda id, config: node.start(id, config),  args=(index, config))
    
    rpc_server_thread.start()
    node_thread.start()
    
    # add_other_nodes.start()
    app.run(host=address["ip"], port=address["port"], threaded=True)
    node_thread.join()
    rpc_server_thread.join()