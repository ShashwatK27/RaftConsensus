import grpc
import asyncio
import raft_pb2
import raft_pb2_grpc

class RaftGrpcServer(raft_pb2_grpc.RaftServicer):
    """
    gRPC Server that routes incoming RPCs to the RaftNode asyncio state machine.
    """
    def __init__(self, raft_node):
        self.node = raft_node

    async def RequestVote(self, request, context):
        if not self.node.is_alive:
            await context.abort(grpc.StatusCode.UNAVAILABLE, "Node is dead")
            
        vote_granted = await self.node.handle_request_vote(
            term=request.term,
            candidate_id=request.candidate_id,
            last_log_index=request.last_log_index,
            last_log_term=request.last_log_term
        )
        return raft_pb2.RequestVoteReply(
            term=self.node.current_term,
            vote_granted=vote_granted
        )

    async def AppendEntries(self, request, context):
        if not self.node.is_alive:
            await context.abort(grpc.StatusCode.UNAVAILABLE, "Node is dead")
            
        entries = []
        for e in request.entries:
            entries.append({
                "term": e.term,
                "command": e.command,
                "timestamp": e.timestamp
            })
            
        success = await self.node.handle_append_entries(
            term=request.term,
            leader_id=request.leader_id,
            prev_log_index=request.prev_log_index,
            prev_log_term=request.prev_log_term,
            entries=entries,
            leader_commit=request.leader_commit
        )
        return raft_pb2.AppendEntriesReply(
            term=self.node.current_term,
            success=success
        )

async def serve_grpc(node, port: int):
    """Starts the gRPC server locally"""
    server = grpc.aio.server()
    raft_pb2_grpc.add_RaftServicer_to_server(RaftGrpcServer(node), server)
    
    # We map grpc port to base_port + 1000
    grpc_port = port + 1000 
    server.add_insecure_port(f'0.0.0.0:{grpc_port}')
    
    await server.start()
    node.logger.info(f"gRPC server started on port {grpc_port}")
    await server.wait_for_termination()
