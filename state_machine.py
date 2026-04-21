import asyncio
import random
import time
import logging
from typing import List, Dict, Any, Optional
from grpc_client import RaftGrpcClient

# Basic logger setup
logging.basicConfig(level=logging.INFO, format='%(asctime)s - Node %(port)s - %(message)s')

class RaftNode:
    """
    Core non-blocking state machine for a Raft node using asyncio.
    """
    def __init__(self, port: int, peers: List[str]):
        self.port = port
        self.peers = peers
        self.logger = logging.getLogger(f"RaftNode-{port}")
        self.logger = logging.LoggerAdapter(self.logger, {"port": port})
        
        # Persistent state
        self.current_term = 0
        self.voted_for: Optional[int] = None
        self.log: List[Dict[str, Any]] = []
        
        # Volatile state
        self.state = "follower"  # follower, candidate, leader
        self.commit_index = 0
        self.last_applied = 0
        
        # Leader volatile state
        self.next_index: Dict[str, int] = {}
        self.match_index: Dict[str, int] = {}
        
        # Asyncio tasks and events
        self.election_timer_task: Optional[asyncio.Task] = None
        self.heartbeat_timer_task: Optional[asyncio.Task] = None
        self.is_alive = True
        
        # We can store callbacks here to notify the FastAPI server of state changes
        self.on_state_change_callback = None
        
        # gRPC Client
        self.grpc_client = RaftGrpcClient(self.peers)

    def set_state_change_callback(self, callback):
        """Callback to trigger WebSocket updates to the frontend."""
        self.on_state_change_callback = callback

    async def _notify_state_change(self, message: str):
        """Helper to invoke the callback when state changes."""
        self.logger.info(message)
        if self.on_state_change_callback:
            # We await the callback if it's async, or call it directly.
            # Assuming an async callback that pushes to WebSockets.
            event = {
                "timestamp": time.time(),
                "node": self.port,
                "message": message,
                "state": self.state,
                "term": self.current_term
            }
            await self.on_state_change_callback(event)

    def get_election_timeout(self) -> float:
        """Returns a randomized election timeout between 1.5 and 3.0 seconds."""
        # Standard Raft uses 150-300ms, but for a visual simulator 1.5-3s is often better.
        return random.uniform(1.5, 3.0)

    def reset_election_timer(self):
        """Cancels the existing timer and starts a new one."""
        if self.election_timer_task and not self.election_timer_task.done():
            self.election_timer_task.cancel()
        
        if self.is_alive and self.state != "leader":
            self.election_timer_task = asyncio.create_task(self._election_timeout_coroutine())

    async def _election_timeout_coroutine(self):
        """Coroutine that waits for the election timeout and then triggers an election."""
        try:
            timeout = self.get_election_timeout()
            await asyncio.sleep(timeout)
            
            # Spawn the election in a separate task so cancelling the timer doesn't abort the election
            asyncio.create_task(self.start_election())
        except asyncio.CancelledError:
            # Normal behavior when the timer is reset.
            pass

    async def start_election(self):
        """Transitions to candidate and requests votes."""
        if not self.is_alive:
            return
            
        self.state = "candidate"
        self.current_term += 1
        self.voted_for = self.port
        await self._notify_state_change(f"Timeout reached. Became Candidate for term {self.current_term}")
        
        # Reset election timer for this new election
        self.reset_election_timer()
        
        # Send RequestVote RPCs to all peers concurrently
        my_last_log_index = len(self.log) - 1
        my_last_log_term = self.log[-1]["term"] if self.log else 0
        
        tasks = []
        for peer in self.peers:
            tasks.append(
                self.grpc_client.request_vote(
                    peer=peer,
                    term=self.current_term,
                    candidate_id=self.port,
                    last_log_index=my_last_log_index,
                    last_log_term=my_last_log_term
                )
            )
            
        self.logger.info(f"Sending RequestVote to {self.peers}")
        try:
            results = await asyncio.wait_for(asyncio.gather(*tasks), timeout=2.0)
            self.logger.info(f"Election results: {results}")
        except Exception as e:
            self.logger.error(f"Election gather failed: {type(e).__name__} - {str(e)}")
            results = []
        
        votes_received = 1  # Self vote
        for res in results:
            if res.get("term", 0) > self.current_term:
                self.current_term = res["term"]
                self.state = "follower"
                self.voted_for = None
                await self._notify_state_change(f"Election failed. Received higher term {res['term']}")
                return
            if res.get("vote_granted"):
                votes_received += 1
                
        if self.state == "candidate" and votes_received > len(self.peers) // 2:
            await self.become_leader()

    async def become_leader(self):
        """Transitions to leader and starts sending heartbeats."""
        self.state = "leader"
        await self._notify_state_change(f"Elected LEADER for term {self.current_term}")
        
        # Cancel election timer
        if self.election_timer_task and not self.election_timer_task.done():
            self.election_timer_task.cancel()
            
        # Initialize next_index and match_index
        for peer in self.peers:
            self.next_index[peer] = len(self.log)
            self.match_index[peer] = 0
            
        # Start heartbeat task
        self.heartbeat_timer_task = asyncio.create_task(self._heartbeat_loop())

    async def _heartbeat_loop(self):
        """Regularly sends AppendEntries (heartbeats) to all peers."""
        while self.is_alive and self.state == "leader":
            tasks = []
            for peer in self.peers:
                prev_log_index = self.next_index.get(peer, len(self.log)) - 1
                prev_log_term = self.log[prev_log_index]["term"] if prev_log_index >= 0 else 0
                entries = self.log[prev_log_index + 1:]
                
                tasks.append(self._send_append_entries_to_peer(peer, prev_log_index, prev_log_term, entries))
                
            await asyncio.gather(*tasks)
            await asyncio.sleep(0.5)  # Heartbeat interval
            
    async def _send_append_entries_to_peer(self, peer: str, prev_log_index: int, prev_log_term: int, entries: List[Dict[str, Any]]):
        res = await self.grpc_client.append_entries(
            peer=peer,
            term=self.current_term,
            leader_id=self.port,
            prev_log_index=prev_log_index,
            prev_log_term=prev_log_term,
            entries=entries,
            leader_commit=self.commit_index
        )
        
        if res.get("term", 0) > self.current_term:
            self.current_term = res["term"]
            self.state = "follower"
            self.voted_for = None
            await self._notify_state_change(f"Stepping down. Received higher term {res['term']} from peer {peer}")
            return
            
        if self.state != "leader":
            return
            
        if res.get("success"):
            self.match_index[peer] = prev_log_index + len(entries)
            self.next_index[peer] = self.match_index[peer] + 1
            # Check if we can commit
            await self._update_commit_index()
        elif res.get("error") is None:
            # Failed due to log inconsistency
            self.next_index[peer] = max(0, self.next_index[peer] - 1)

    async def _update_commit_index(self):
        for n in range(len(self.log), self.commit_index, -1):
            if self.log[n-1]["term"] != self.current_term:
                continue
            match_count = 1  # Self
            for peer in self.peers:
                if self.match_index.get(peer, 0) >= n:
                    match_count += 1
            if match_count > len(self.peers) // 2:
                self.commit_index = n
                # Apply entries to state machine (placeholder for now)
                while self.last_applied < self.commit_index:
                    self.last_applied += 1
                    entry = self.log[self.last_applied - 1]
                    await self._notify_state_change(f"Applied entry: {entry['command']}")
                break

    async def handle_request_vote(self, term: int, candidate_id: int, last_log_index: int, last_log_term: int) -> bool:
        """
        Processes an incoming RequestVote RPC.
        Returns True if vote granted, False otherwise.
        """
        if term > self.current_term:
            self.current_term = term
            self.state = "follower"
            self.voted_for = None
            await self._notify_state_change(f"Received higher term {term} from Node {candidate_id}")
            
        if term < self.current_term:
            return False
            
        # Check if we can grant the vote
        if (self.voted_for is None or self.voted_for == candidate_id):
            my_last_log_index = len(self.log) - 1
            my_last_log_term = self.log[-1]["term"] if self.log else 0
            
            # Log is up-to-date check
            if last_log_term > my_last_log_term or (last_log_term == my_last_log_term and last_log_index >= my_last_log_index):
                self.voted_for = candidate_id
                self.reset_election_timer()  # Granting vote resets timer
                await self._notify_state_change(f"Granted vote to Node {candidate_id}")
                return True
                
        return False

    async def handle_append_entries(self, term: int, leader_id: int, prev_log_index: int, prev_log_term: int, entries: List[Any], leader_commit: int) -> bool:
        """
        Processes an incoming AppendEntries RPC.
        Returns True if successful, False otherwise.
        """
        if term < self.current_term:
            return False
            
        if term > self.current_term:
            self.current_term = term
            self.voted_for = None
            await self._notify_state_change(f"Received higher term {term} from Leader {leader_id}")

        self.state = "follower"
        self.reset_election_timer() # Any valid AppendEntries resets timer
        
        # Log matching and appending logic
        if prev_log_index == -1 or (prev_log_index < len(self.log) and self.log[prev_log_index]["term"] == prev_log_term):
            self.log = self.log[:prev_log_index + 1]
            self.log.extend(entries)
            await self._notify_state_change(f"Replicated {len(entries)} entries")
        else:
            return False
        
        if leader_commit > self.commit_index:
            self.commit_index = min(leader_commit, len(self.log))
            
            while self.last_applied < self.commit_index:
                self.last_applied += 1
                entry = self.log[self.last_applied - 1]
                await self._notify_state_change(f"Applied entry: {entry['command']}")
            
        return True

    def start(self):
        """Initializes the node's asyncio tasks."""
        self.is_alive = True
        self.reset_election_timer()
        asyncio.create_task(self._notify_state_change("Node started"))

    def stop(self):
        """Stops the node (simulating failure)."""
        self.is_alive = False
        if self.election_timer_task:
            self.election_timer_task.cancel()
        if self.heartbeat_timer_task:
            self.heartbeat_timer_task.cancel()
        asyncio.create_task(self._notify_state_change("Node stopped (simulated crash)"))
