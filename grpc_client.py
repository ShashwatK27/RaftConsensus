import grpc
import asyncio
import raft_pb2
import raft_pb2_grpc
from typing import List, Dict, Any

class RaftGrpcClient:
    def __init__(self, peers: List[str]):
        self.peers = peers
        self.channels = {}
        self.stubs = {}
        
        for peer_addr in peers:
            # We expect peer_addr format like 'localhost:5002' or 'raft-node2:5002'
            host, port_str = peer_addr.split(":")
            grpc_port = int(port_str) + 1000 
            channel = grpc.aio.insecure_channel(f'{host}:{grpc_port}')
            self.channels[peer_addr] = channel
            self.stubs[peer_addr] = raft_pb2_grpc.RaftStub(channel)

    async def request_vote(self, peer: str, term: int, candidate_id: int, last_log_index: int, last_log_term: int) -> dict:
        stub = self.stubs.get(peer)
        if not stub:
            return {"term": 0, "vote_granted": False, "error": "No stub"}
            
        req = raft_pb2.RequestVoteArgs(
            term=term,
            candidate_id=candidate_id,
            last_log_index=last_log_index,
            last_log_term=last_log_term
        )
        try:
            # timeout added so we don't hang if node is dead
            res = await stub.RequestVote(req, timeout=1.0)
            return {"term": res.term, "vote_granted": res.vote_granted, "error": None}
        except grpc.aio.AioRpcError as e:
            print(f"RequestVote RPC Error to {peer}: {e.code()} - {e.details()}", flush=True)
            return {"term": 0, "vote_granted": False, "error": str(e.code())}
        except Exception as e:
            print(f"RequestVote Unexpected Error to {peer}: {e}", flush=True)
            return {"term": 0, "vote_granted": False, "error": str(e)}

    async def append_entries(self, peer: str, term: int, leader_id: int, prev_log_index: int, prev_log_term: int, entries: List[Dict[str, Any]], leader_commit: int) -> dict:
        stub = self.stubs.get(peer)
        if not stub:
            return {"term": 0, "success": False, "error": "No stub"}
            
        pb_entries = []
        for e in entries:
            pb_entries.append(raft_pb2.LogEntry(
                term=e.get("term", 0),
                command=e.get("command", ""),
                timestamp=e.get("timestamp", "")
            ))
            
        req = raft_pb2.AppendEntriesArgs(
            term=term,
            leader_id=leader_id,
            prev_log_index=prev_log_index,
            prev_log_term=prev_log_term,
            entries=pb_entries,
            leader_commit=leader_commit
        )
        try:
            res = await stub.AppendEntries(req, timeout=1.0)
            return {"term": res.term, "success": res.success, "error": None}
        except grpc.aio.AioRpcError as e:
            print(f"AppendEntries RPC Error to {peer}: {e.code()} - {e.details()}", flush=True)
            return {"term": 0, "success": False, "error": str(e.code())}
        except Exception as e:
            print(f"AppendEntries Unexpected Error to {peer}: {e}", flush=True)
            return {"term": 0, "success": False, "error": str(e)}

    async def close(self):
        """Closes all active gRPC channels"""
        for ch in self.channels.values():
            await ch.close()
