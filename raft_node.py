# raft_node.py

import random
import time
from enum import Enum, auto

# --- Enums and Constants ---

class State(Enum):
    """Possible states for a Raft node."""
    FOLLOWER = auto()
    CANDIDATE = auto()
    LEADER = auto()

class RaftNode:
    """
    Implements a single Raft node.

    This class simulates the persistent state, volatile state, and 
    RPC handlers of a Raft server.
    """
    
    # Static variable to hold the reference to the entire cluster simulation
    cluster = None

    def __init__(self, node_id, node_ids):
        self.node_id = node_id
        self.node_ids = node_ids
        self.state = State.FOLLOWER

        # Persistent state on all servers (stored locally)
        self.current_term = 0
        self.voted_for = None  # Candidate ID that received vote in current term
        self.log = [
            {'term': 0, 'command': 'NO_OP'}
        ]  # Log entries: index 0 is a dummy entry

        # Volatile state on all servers
        self.commit_index = 0  # Index of highest log entry known to be committed
        self.last_applied = 0  # Index of highest log entry applied to state machine

        # Volatile state on Leaders (reinitialized after election)
        # next_index[peer] = index of the next log entry to send to that server
        self.next_index = {pid: len(self.log) for pid in node_ids if pid != self.node_id}
        # match_index[peer] = index of the highest log entry known to be replicated
        self.match_index = {pid: 0 for pid in node_ids if pid != self.node_id}

        # Timer states
        self.election_timeout_ms = self._get_new_election_timeout()
        self.last_heartbeat_time = time.time() * 1000 # In milliseconds
        self.leader_id = None
        
        # Candidate state
        self.votes_received = 0

    def _get_new_election_timeout(self):
        """Returns a randomized election timeout (e.g., 150-300ms)."""
        # Timeouts are critical; use small values for fast simulation
        return random.randrange(150, 300)

    def _reset_election_timer(self):
        """Resets the last_heartbeat_time to the current time."""
        self.last_heartbeat_time = time.time() * 1000
        self.election_timeout_ms = self._get_new_election_timeout()

    # --- Core State Transition Logic ---
    
    def step(self):
        """Performs a single simulation step based on the current state."""
        current_time = time.time() * 1000
        elapsed_time = current_time - self.last_heartbeat_time

        if self.state == State.FOLLOWER:
            # Task 1: Follower state logic (timeout triggers election)
            if elapsed_time > self.election_timeout_ms:
                print(f"[{self.node_id} T={self.current_term}] Election timeout. Starting election.")
                self._transition_to_candidate()
            
        elif self.state == State.CANDIDATE:
            # Task 1: Candidate state logic
            if elapsed_time > self.election_timeout_ms:
                # Timed out waiting for votes, start new election
                print(f"[{self.node_id} T={self.current_term}] Election timeout (failed). Starting new election.")
                self._transition_to_candidate()
            else:
                # Check for election victory
                majority = len(self.node_ids) // 2 + 1
                if self.votes_received >= majority:
                    print(f"[{self.node_id} T={self.current_term}] Election won with {self.votes_received} votes. Transitioning to LEADER.")
                    self._transition_to_leader()

        elif self.state == State.LEADER:
            # Task 1: Leader state logic (send heartbeats)
            # Leader sends heartbeats much faster than the election timeout
            if elapsed_time > 50: # Leader heartbeat interval (e.g., 50ms)
                self._send_heartbeats()
                self._reset_election_timer() # Reset to keep it from timing out and starting an election

            # Task 4/5: Log replication and commit
            self._commit_log_entries()

    # --- State Transitions ---

    def _transition_to_follower(self, term, leader_id=None):
        self.state = State.FOLLOWER
        self.current_term = term
        self.voted_for = None
        self.leader_id = leader_id
        self._reset_election_timer()
        print(f"[{self.node_id} T={self.current_term}] Transitioned to FOLLOWER.")

    def _transition_to_candidate(self):
        # Task 3: Implement randomized election timeout and Candidate logic
        self.current_term += 1
        self.state = State.CANDIDATE
        self.voted_for = self.node_id
        self.votes_received = 1 # Vote for self
        self.leader_id = None
        self._reset_election_timer()

        print(f"[{self.node_id} T={self.current_term}] Starting election as CANDIDATE. Requesting votes...")
        self._request_votes()

    def _transition_to_leader(self):
        self.state = State.LEADER
        self.leader_id = self.node_id
        
        # Task 1: Initialize Leader volatile state
        # Reinitialize next_index and match_index upon becoming leader
        last_log_index = len(self.log) - 1
        self.next_index = {pid: last_log_index + 1 for pid in self.node_ids if pid != self.node_id}
        self.match_index = {pid: 0 for pid in self.node_ids if pid != self.node_id}

        # Send initial empty AppendEntries RPCs (heartbeats) to establish authority
        self._send_heartbeats()


    # --- Raft RPCs (RequestVote) ---

    def _request_votes(self):
        """Sends RequestVote RPC to all other nodes."""
        last_log_index = len(self.log) - 1
        last_log_term = self.log[last_log_index]['term']

        for peer_id in self.node_ids:
            if peer_id != self.node_id:
                # Simulate RPC call using a direct function call
                self.cluster.send_rpc(
                    sender_id=self.node_id,
                    receiver_id=peer_id,
                    rpc_type='RequestVote',
                    term=self.current_term,
                    last_log_index=last_log_index,
                    last_log_term=last_log_term
                )

    # Task 2: Develop the RPC handlers for RequestVote
    def handle_request_vote(self, sender_id, term, last_log_index, last_log_term):
        """Handles an incoming RequestVote RPC from a Candidate."""
        vote_granted = False
        
        # 1. Reply false if term < currentTerm
        if term < self.current_term:
            vote_granted = False
        else:
            # If RPC term > current term, update term and transition to Follower
            if term > self.current_term:
                self._transition_to_follower(term)
            
            # Check vote criteria:
            # 2. If votedFor is null or candidateId, AND
            can_vote = (self.voted_for is None) or (self.voted_for == sender_id)
            
            # 3. Raft log completeness check: candidate's log must be at least as up-to-date
            my_last_log_index = len(self.log) - 1
            my_last_log_term = self.log[my_last_log_index]['term']
            
            log_ok = (last_log_term > my_last_log_term) or \
                     (last_log_term == my_last_log_term and last_log_index >= my_last_log_index)
            
            if can_vote and log_ok:
                vote_granted = True
                self.voted_for = sender_id
                self._reset_election_timer() # Granting a vote resets the timer
        
        # Respond back
        self.cluster.send_rpc(
            sender_id=self.node_id,
            receiver_id=sender_id,
            rpc_type='RequestVoteResponse',
            term=self.current_term,
            vote_granted=vote_granted
        )
        
        return vote_granted

    def handle_request_vote_response(self, sender_id, term, vote_granted):
        """Handles an incoming response to a RequestVote RPC."""
        
        # If response term > current term, update term and transition to Follower
        if term > self.current_term:
            self._transition_to_follower(term)
            return

        # Only process responses if we are still a candidate and term matches
        if self.state == State.CANDIDATE and term == self.current_term:
            if vote_granted:
                self.votes_received += 1


    # --- Raft RPCs (AppendEntries/Heartbeat) ---

    def _send_heartbeats(self, is_heartbeat=True):
        """Sends AppendEntries RPC to all other nodes (for heartbeats or log replication)."""
        for peer_id in self.node_ids:
            if peer_id != self.node_id:
                # Task 4: Simulate persistent log storage and replication
                
                prev_log_index = self.next_index[peer_id] - 1
                
                # If next_index is 1, prev_log_index is 0 (the dummy entry)
                if prev_log_index < 0: 
                    prev_log_index = 0

                prev_log_term = self.log[prev_log_index]['term']
                
                # Entries to send: starting from next_index
                entries = self.log[self.next_index[peer_id]:]
                
                if not is_heartbeat and not entries:
                    # Don't send unnecessary RPCs if there are no new logs
                    continue
                
                self.cluster.send_rpc(
                    sender_id=self.node_id,
                    receiver_id=peer_id,
                    rpc_type='AppendEntries',
                    term=self.current_term,
                    prev_log_index=prev_log_index,
                    prev_log_term=prev_log_term,
                    entries=entries,
                    leader_commit=self.commit_index
                )

    # Task 2 & 4: Develop the RPC handlers for AppendEntries
    def handle_append_entries(self, sender_id, term, prev_log_index, prev_log_term, entries, leader_commit):
        """Handles an incoming AppendEntries RPC (for heartbeats or log entries)."""
        success = False
        
        # 1. Reply false if term < currentTerm
        if term < self.current_term:
            success = False
        else:
            # If RPC term >= current term, update term and transition to Follower
            if term >= self.current_term:
                # Step down if term is higher, or if term is equal (only happens if it's the current Leader sending)
                self._transition_to_follower(term, leader_id=sender_id)
            
            # 2. Reply false if log doesn't contain an entry at prev_log_index whose term matches prev_log_term
            if prev_log_index > len(self.log) - 1:
                # Log is too short
                success = False
            elif self.log[prev_log_index]['term'] != prev_log_term:
                # Term mismatch (Task 4: log inconsistency handling)
                # Raft requires the Follower to delete conflicting entries and reply false
                
                # Truncate log from the conflicting entry onwards
                self.log = self.log[:prev_log_index]
                
                success = False
            else:
                # Log matching condition met
                success = True
                
                # 3. If existing entry conflicts with a new one, delete existing and all that follow it
                # The logic for step 2 already truncates the log if a term mismatch occurs. 
                # Now, we check for a mismatch on the first new entry.
                new_entries_to_append = []
                for i, entry in enumerate(entries):
                    log_index = prev_log_index + 1 + i
                    if log_index < len(self.log):
                        # Entry exists, check for conflict
                        if self.log[log_index]['term'] != entry['term']:
                            # Conflict found: delete existing entry and all that follow
                            self.log = self.log[:log_index]
                            new_entries_to_append.append(entry)
                    else:
                        # Log entry doesn't exist yet, append it
                        new_entries_to_append.append(entry)

                # 4. Append any new entries not already in the log
                self.log.extend(new_entries_to_append)

                # 5. If leaderCommit > commitIndex, set commitIndex = min(leaderCommit, index of last new entry)
                if leader_commit > self.commit_index:
                    last_new_index = len(self.log) - 1
                    self.commit_index = min(leader_commit, last_new_index)
        
        # Respond back
        self.cluster.send_rpc(
            sender_id=self.node_id,
            receiver_id=sender_id,
            rpc_type='AppendEntriesResponse',
            term=self.current_term,
            success=success,
            match_index=len(self.log) - 1 # The index of the last entry successfully replicated
        )
        
        return success

    def handle_append_entries_response(self, sender_id, term, success, match_index):
        """Handles an incoming response to an AppendEntries RPC."""
        
        # If response term > current term, update term and transition to Follower
        if term > self.current_term:
            self._transition_to_follower(term)
            return

        # Only process responses if we are still the Leader and term matches
        if self.state == State.LEADER and term == self.current_term:
            if success:
                # Task 4: Successful log matching/replication
                self.match_index[sender_id] = match_index
                self.next_index[sender_id] = match_index + 1
            else:
                # Task 4: Log inconsistency - decrement next_index and retry
                # This is the mechanism for forcing log matching
                self.next_index[sender_id] = max(1, self.next_index[sender_id] - 1)
                
                # Immediately retry the AppendEntries call with the new prev_log_index
                self._send_heartbeats(is_heartbeat=False)

    # --- Leader Commit Logic ---

    def _commit_log_entries(self):
        """Task 4: Logic for a Leader to advance its commit_index."""
        
        # Find N such that a majority of match_index[i] >= N and log[N].term == currentTerm
        majority = len(self.node_ids) // 2 + 1
        
        # We only consider committing entries from the current term
        for N in range(len(self.log) - 1, self.commit_index, -1):
            if self.log[N]['term'] != self.current_term:
                # Raft cannot commit entries from previous terms based *only* on the match_index
                # check; this prevents violating the term rule.
                continue

            replicated_count = 1 # Leader itself has the entry
            for peer_id in self.node_ids:
                if peer_id != self.node_id:
                    if self.match_index[peer_id] >= N:
                        replicated_count += 1
            
            if replicated_count >= majority:
                self.commit_index = N
                print(f"[{self.node_id} T={self.current_term} LDR] Committed log entry at index {N}. Commit Index: {self.commit_index}")
                break # Commit the highest possible index

    # --- Client/Simulation Interaction ---

    def receive_client_command(self, command):
        """Task 5: Simulate receiving a client command (must be handled by the Leader)."""
        if self.state != State.LEADER:
            print(f"[{self.node_id}] Denied client command: I am not the Leader.")
            return False
            
        new_entry = {'term': self.current_term, 'command': command}
        self.log.append(new_entry)
        
        # Immediately attempt to replicate the new entry
        self._send_heartbeats(is_heartbeat=False)
        print(f"[{self.node_id} T={self.current_term} LDR] Received command: '{command}'. Log size: {len(self.log)-1}")
        return True

    def get_log_trace(self, max_entries=5):
        """Returns a string representation of the log for tracing."""
        trace = f"Node {self.node_id} Log (T={self.current_term}, State={self.state.name}):\n"
        for i, entry in enumerate(self.log):
            if i > max_entries:
                trace += f"  ... (omitting {len(self.log) - i} entries)\n"
                break
            trace += f"  [{i}]: Term {entry['term']}, Cmd '{entry['command']}' {'**COMMITTED**' if i <= self.commit_index else ''}\n"
        return trace
