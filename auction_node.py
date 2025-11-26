"""
Distributed Auction System - Replicated Node
Implements a single auction node that participates in a replicated auction system.
"""

import socket
import json
import threading
import time
import sys
from datetime import datetime, timedelta
from typing import Dict, Tuple, Optional, List
import logging

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - Node%(node_id)s - %(levelname)s - %(message)s'
)

class AuctionState:
    """Thread-safe auction state"""
    def __init__(self):
        self.highest_bid = 0
        self.highest_bidder = None
        self.bidders = {}  # bidder_id -> current_bid
        self.lock = threading.RLock()
        self.state_version = 0
    
    def to_dict(self) -> Dict:
        """Convert state to dict for serialization"""
        with self.lock:
            return {
                'highest_bid': self.highest_bid,
                'highest_bidder': self.highest_bidder,
                'bidders': self.bidders.copy(),
                'state_version': self.state_version
            }
    
    def from_dict(self, state_dict: Dict) -> None:
        """Load state from dict"""
        with self.lock:
            self.highest_bid = state_dict['highest_bid']
            self.highest_bidder = state_dict['highest_bidder']
            self.bidders = state_dict['bidders'].copy()
            self.state_version = state_dict['state_version']
    
    def get_highest_bid(self) -> int:
        """Get current highest bid"""
        with self.lock:
            return self.highest_bid
    
    def get_highest_bidder(self) -> Optional[str]:
        """Get current highest bidder"""
        with self.lock:
            return self.highest_bidder


class AuctionNode:
    """
    A single auction node in the distributed system.
    Manages local auction state and replicates with other nodes.
    """
    
    def __init__(self, node_id: int, port: int, replica_ports: List[int], 
                 auction_duration: int = 100):
        """
        Initialize an auction node.
        
        Args:
            node_id: Unique identifier for this node
            port: Port to listen on
            replica_ports: Ports of replica nodes (excluding self)
            auction_duration: Duration of auction in seconds
        """
        self.node_id = node_id
        self.port = port
        self.replica_ports = replica_ports
        # If True, replicate synchronously (wait for majority acks) before
        # returning success for write operations. This is used in test mode
        # to make behavior deterministic.
        self.sync_replication = False
        self.auction_duration = auction_duration
        self.logger = logging.getLogger()
        self.logger = logging.LoggerAdapter(self.logger, {'node_id': node_id})
        
        # Auction state
        self.state = AuctionState()
        self.start_time = None
        self.auction_ended = False
        
        # Networking
        self.server_socket = None
        self.running = False
        self.replica_connections = {}
        
        # Message queue for async replication
        self.replication_queue = []
        self.queue_lock = threading.Lock()
    
    def start(self) -> None:
        """Start the auction node"""
        self.logger.info(f"Starting node on port {self.port}")
        self.start_time = time.time()
        self.running = True
        
        # Start server thread
        server_thread = threading.Thread(target=self._run_server, daemon=True)
        server_thread.start()
        
        # Start replication thread
        replication_thread = threading.Thread(target=self._run_replication, daemon=True)
        replication_thread.start()
        
        # Start auction timer thread
        timer_thread = threading.Thread(target=self._auction_timer, daemon=True)
        timer_thread.start()
        
        self.logger.info("Node started successfully")
    
    def _run_server(self) -> None:
        """Run the TCP server to handle client requests"""
        try:
            self.server_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            self.server_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            self.server_socket.bind(('localhost', self.port))
            self.server_socket.listen(5)
            self.logger.info(f"Server listening on port {self.port}")
            
            while self.running:
                try:
                    self.server_socket.settimeout(1.0)
                    client_socket, client_addr = self.server_socket.accept()
                    # Handle client in separate thread
                    client_thread = threading.Thread(
                        target=self._handle_client,
                        args=(client_socket, client_addr),
                        daemon=True
                    )
                    client_thread.start()
                except socket.timeout:
                    continue
        except Exception as e:
            self.logger.error(f"Server error: {e}")
        finally:
            if self.server_socket:
                self.server_socket.close()
    
    def _handle_client(self, client_socket: socket.socket, client_addr: Tuple) -> None:
        """Handle a single client request"""
        try:
            data = client_socket.recv(1024).decode('utf-8')
            if not data:
                return
            
            request = json.loads(data)

            # If this is a replication/state update message, handle it specially
            if request.get('type') == 'state_update':
                # apply incoming state if newer
                self.receive_state_update(request)
                # acknowledge
                ack = {'status': 'ok'}
                client_socket.send(json.dumps(ack).encode('utf-8'))
                return

            # Force reset messages apply unconditionally
            if request.get('type') == 'force_reset':
                try:
                    incoming_state = request['state']
                    with self.state.lock:
                        # less noisy: debug-level message for frequent resets
                        self.logger.debug("Applying forced reset from node %s", request.get('node_id'))
                        self.state.from_dict(incoming_state)
                        # reset timer/state as well
                        self.start_time = time.time()
                        self.auction_ended = False
                    client_socket.send(json.dumps({'status': 'ok'}).encode('utf-8'))
                except Exception as e:
                    self.logger.error(f"Error applying force_reset: {e}")
                    client_socket.send(json.dumps({'status': 'error', 'message': str(e)}).encode('utf-8'))
                return

            # Otherwise treat as a client RPC
            response = self._process_request(request)

            # Send response
            client_socket.send(json.dumps(response).encode('utf-8'))
        except Exception as e:
            self.logger.error(f"Error handling client: {e}")
        finally:
            client_socket.close()
    
    def _process_request(self, request: Dict) -> Dict:
        """
        Process a client request.
        
        Requests:
        - {'method': 'bid', 'bidder_id': str, 'amount': int}
        - {'method': 'result'}
        """
        method = request.get('method')
        
        if method == 'bid':
            return self._handle_bid(request.get('bidder_id'), request.get('amount'))
        elif method == 'result':
            return self._handle_result()
        elif method == 'reset':
            # Administrative: reset local auction state (used by tests)
            with self.state.lock:
                self.state.highest_bid = 0
                self.state.highest_bidder = None
                self.state.bidders = {}
                self.state.state_version = 0
            # Reset auction timer/state
            self.start_time = time.time()
            self.auction_ended = False
            # Replicate reset state to replicas so all nodes are cleared.
            # Use a force-reset message so replicas apply the reset even if
            # their state_version is higher than the reset state.
            try:
                reset_msg = {
                    'type': 'force_reset',
                    'node_id': self.node_id,
                    'state': self.state.to_dict()
                }
                self._broadcast_message(reset_msg)
            except Exception:
                pass
            return {'status': 'ok', 'message': 'state reset'}
        else:
            return {'status': 'error', 'message': 'Unknown method'}
    
    def _handle_bid(self, bidder_id: str, amount: int) -> Dict:
        """Handle a bid request"""
        if self.auction_ended:
            return {'status': 'fail', 'message': 'Auction has ended'}
        
        if amount <= 0:
            return {'status': 'fail', 'message': 'Bid amount must be positive'}
        
        with self.state.lock:
            # Check if this is a first bid (new bidder) or a subsequent bid
            if bidder_id not in self.state.bidders:
                # New bidder
                self.state.bidders[bidder_id] = amount
                if amount > self.state.highest_bid:
                    self.state.highest_bid = amount
                    self.state.highest_bidder = bidder_id
                self.state.state_version += 1
                
                # Replicate the new state
                self._replicate_state()
                
                return {
                    'status': 'success',
                    'message': f'Bid accepted for {bidder_id}: {amount}',
                    'highest_bid': self.state.highest_bid
                }
            else:
                # Existing bidder - must bid higher
                if amount <= self.state.bidders[bidder_id]:
                    return {
                        'status': 'fail',
                        'message': f'Bid must be higher than previous bid: {self.state.bidders[bidder_id]}',
                        'highest_bid': self.state.highest_bid
                    }
                
                self.state.bidders[bidder_id] = amount
                if amount > self.state.highest_bid:
                    self.state.highest_bid = amount
                    self.state.highest_bidder = bidder_id
                self.state.state_version += 1
                
                # Replicate the new state
                self._replicate_state()
                
                return {
                    'status': 'success',
                    'message': f'Bid updated for {bidder_id}: {amount}',
                    'highest_bid': self.state.highest_bid
                }
    
    def _handle_result(self) -> Dict:
        """Handle a result query"""
        with self.state.lock:
            if self.auction_ended:
                return {
                    'status': 'auction_ended',
                    'winner': self.state.highest_bidder,
                    'winning_bid': self.state.highest_bid,
                    'all_bids': self.state.bidders.copy()
                }
            else:
                elapsed = time.time() - self.start_time
                remaining = max(0, self.auction_duration - elapsed)
                return {
                    'status': 'auction_ongoing',
                    'highest_bid': self.state.highest_bid,
                    'highest_bidder': self.state.highest_bidder,
                    'time_remaining': remaining
                }
    
    def _auction_timer(self) -> None:
        """Timer to end auction after duration. Checks elapsed time so resets work."""
        while self.running:
            if self.start_time is None:
                time.sleep(0.1)
                continue

            elapsed = time.time() - self.start_time
            if elapsed >= self.auction_duration:
                if not self.auction_ended:
                    self.auction_ended = True
                    self.logger.info("Auction ended!")
            else:
                # If a reset happened and auction_ended was True, clear it
                if self.auction_ended:
                    self.auction_ended = False

            # Sleep a short while and re-check
            time.sleep(0.1)
    
    def _replicate_state(self) -> None:
        """Queue state replication to replicas"""
        # If sync replication is enabled, send and wait for acks from replicas
        state_msg = {
            'type': 'state_update',
            'node_id': self.node_id,
            'state': self.state.to_dict()
        }

        if not self.sync_replication:
            with self.queue_lock:
                self.replication_queue.append(state_msg)
            return True

        # Synchronous replication: wait for majority acks (including self)
        total_nodes = 1 + len(self.replica_ports)
        required_acks = total_nodes // 2 + 1
        ack_counter = {'count': 1}  # count local ack
        ack_lock = threading.Lock()
        threads = []

        def send_and_wait(port: int):
            try:
                sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
                sock.settimeout(0.6)
                sock.connect(('localhost', port))
                sock.send(json.dumps(state_msg).encode('utf-8'))
                # wait for ack
                data = sock.recv(1024).decode('utf-8')
                sock.close()
                resp = json.loads(data) if data else None
                if resp and resp.get('status') == 'ok':
                    with ack_lock:
                        ack_counter['count'] += 1
            except Exception:
                return

        for p in self.replica_ports:
            t = threading.Thread(target=send_and_wait, args=(p,), daemon=True)
            threads.append(t)
            t.start()

        # wait until required acks or timeout
        deadline = time.time() + 1.0
        while time.time() < deadline:
            with ack_lock:
                if ack_counter['count'] >= required_acks:
                    return True
            time.sleep(0.01)

        # timed out
        return False
    
    def _run_replication(self) -> None:
        """Send queued state updates to replica nodes"""
        while self.running:
            try:
                with self.queue_lock:
                    if self.replication_queue:
                        msg = self.replication_queue.pop(0)
                    else:
                        msg = None
                
                if msg:
                    self._broadcast_message(msg)
                else:
                    time.sleep(0.01)
            except Exception as e:
                self.logger.error(f"Replication error: {e}")
    
    def _broadcast_message(self, message: Dict) -> None:
        """Broadcast message to all replica nodes"""
        for replica_port in self.replica_ports:
            try:
                sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
                sock.settimeout(1.0)
                sock.connect(('localhost', replica_port))
                sock.send(json.dumps(message).encode('utf-8'))
                # For async broadcast we don't wait for a response; for sync
                # mode the caller will explicitly open sockets and wait.
                sock.close()
            except Exception as e:
                # Replica might be down - this is expected for fault tolerance
                self.logger.debug(f"Could not reach replica on port {replica_port}: {e}")
    
    def receive_state_update(self, message: Dict) -> None:
        """
        Receive state update from another node.
        Update local state if it's newer.
        """
        try:
            incoming_state = message['state']
            with self.state.lock:
                if incoming_state['state_version'] > self.state.state_version:
                    # replication updates can be frequent; use debug to avoid log spam
                    self.logger.debug(f"Updating state from version {self.state.state_version} to {incoming_state['state_version']}")
                    self.state.from_dict(incoming_state)
        except Exception as e:
            self.logger.error(f"Error processing state update: {e}")
    
    def stop(self) -> None:
        """Stop the node"""
        self.logger.info("Stopping node")
        self.running = False
        if self.server_socket:
            self.server_socket.close()


def run_node(node_id: int, port: int, replica_ports: List[int], 
             auction_duration: int = 100) -> AuctionNode:
    """Helper function to run a node"""
    node = AuctionNode(node_id, port, replica_ports, auction_duration)
    node.start()
    return node


if __name__ == '__main__':
    if len(sys.argv) < 3:
        print("Usage: python auction_node.py <node_id> <port> <replica_ports...> [--duration <seconds>]")
        print("Example: python auction_node.py 0 5000 5001 5002 --duration 100")
        sys.exit(1)

    node_id = int(sys.argv[1])
    port = int(sys.argv[2])

    # Parse optional replica ports and optional --duration flag
    raw_args = sys.argv[3:]
    auction_duration = 100
    replica_ports_list: List[int] = []

    i = 0
    while i < len(raw_args):
        if raw_args[i] == '--duration' and i + 1 < len(raw_args):
            try:
                auction_duration = int(raw_args[i+1])
                i += 2
                continue
            except ValueError:
                # treat as a normal port if parsing fails
                pass
        if raw_args[i] == '--sync':
            # enable synchronous replication (test mode)
            sync_flag = True
            i += 1
            continue
        # otherwise treat as replica port
        try:
            replica_ports_list.append(int(raw_args[i]))
        except ValueError:
            pass
        i += 1

    node = run_node(node_id, port, replica_ports_list, auction_duration)
    # If sync flag was passed, enable sync replication on the running node
    try:
        if 'sync_flag' in locals() and sync_flag:
            node.sync_replication = True
    except Exception:
        pass
    
    try:
        # Keep the node running
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        node.stop()
