# raft_simulation.py

import time
from raft_node import RaftNode, State

class RaftSimulation:
    """
    Simulates the cluster environment, managing node communication and the main loop.
    """
    
    def __init__(self, node_count):
        self.node_ids = [f'N{i+1}' for i in range(node_count)]
        self.nodes = {}
        self.message_queue = [] # Simple queue for simulated RPC calls
        self.simulation_time = 0.0

        for node_id in self.node_ids:
            self.nodes[node_id] = RaftNode(node_id, self.node_ids)
            RaftNode.cluster = self # Link the static cluster reference

        print(f"--- Raft Cluster Initialized with Nodes: {self.node_ids} ---")

    def send_rpc(self, sender_id, receiver_id, rpc_type, **kwargs):
        """Simulates an RPC call by adding a message to the queue."""
        self.message_queue.append({
            'sender': sender_id,
            'receiver': receiver_id,
            'type': rpc_type,
            'payload': kwargs
        })

    def process_messages(self):
        """Processes all messages in the queue."""
        messages_to_process = self.message_queue
        self.message_queue = [] # Clear the queue for the next step

        for msg in messages_to_process:
            receiver = self.nodes[msg['receiver']]
            payload = msg['payload']
            
            # Simulated network partitioning handling (Task 4)
            # You can manually trigger partitioning by checking node_id here
            
            if msg['type'] == 'RequestVote':
                receiver.handle_request_vote(msg['sender'], **payload)
            elif msg['type'] == 'RequestVoteResponse':
                receiver.handle_request_vote_response(msg['sender'], **payload)
            elif msg['type'] == 'AppendEntries':
                receiver.handle_append_entries(msg['sender'], **payload)
            elif msg['type'] == 'AppendEntriesResponse':
                receiver.handle_append_entries_response(msg['sender'], **payload)

    def run_simulation(self, duration_steps, client_commands=[]):
        """
        Main simulation loop.
        
        :param duration_steps: The number of discrete time steps to run.
        :param client_commands: A list of (step, command) tuples for client input.
        """
        log_trace = []
        commands_to_process = dict(client_commands)
        
        print("\n--- Starting Simulation ---")

        for step in range(1, duration_steps + 1):
            # 1. Node step: Check timers, initiate RPCs
            for node in self.nodes.values():
                node.step()

            # 2. Process all pending RPCs
            self.process_messages()
            
            # 3. Handle client input
            if step in commands_to_process:
                command = commands_to_process[step]
                # Find the current leader and send the command to it
                leader = next((n for n in self.nodes.values() if n.state == State.LEADER), None)
                if leader:
                    leader.receive_client_command(command)
                else:
                    print(f"[Step {step}] No leader available to process command: '{command}'")
            
            # 4. Record log trace for the deliverable
            if step == 1 or step == 5 or step == 50 or step in commands_to_process:
                # Log state after initial election and after major replication events
                log_trace.append(f"======== Step {step} ========")
                for node in self.nodes.values():
                    # Only show log of committed entries for simplicity in the trace
                    log_trace.append(node.get_log_trace(max_entries=node.commit_index + 2)) 
                log_trace.append("")


            time.sleep(0.01) # Small delay to simulate time progression for timeouts

        print("--- Simulation Finished ---")
        return "\n".join(log_trace)


if __name__ == "__main__":
    
    # 3-node cluster simulation
    cluster = RaftSimulation(node_count=3)
    
    # Task 5: Demonstrate successful log entry replication
    client_commands = [
        (10, "SET x = 10"), # Command 1: After initial election
        (20, "ADD y = 5"),  # Command 2
        (30, "DEL z")       # Command 3: Replication across the cluster
    ]

    log_trace_output = cluster.run_simulation(
        duration_steps=60, 
        client_commands=client_commands
    )
    
    # Deliverable 3: Output the log trace
    print("\n--- Deliverable 3: Text-based Log Trace ---")
    print(log_trace_output)
    
    # Save the log trace to a file
    with open("log_trace.txt", "w") as f:
        f.write(log_trace_output)
    print("\nLog trace saved to 'log_trace.txt'")
# Save the log trace to a file
    with open("log_trace.txt", "w") as f:
        f.write(log_trace_output)
    print("\nLog trace saved to 'log_trace.txt'")
