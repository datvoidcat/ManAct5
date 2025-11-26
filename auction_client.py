"""
Distributed Auction System - Client
Provides a client interface for bidding and querying auction state.
"""

import socket
import json
from typing import Dict, List, Optional, Tuple
import time


class AuctionClient:
    """Client for interacting with auction nodes"""
    
    def __init__(self, node_addresses: List[Tuple[str, int]]):
        """
        Initialize client with list of known nodes.
        
        Args:
            node_addresses: List of (host, port) tuples for auction nodes
        """
        self.node_addresses = node_addresses
        self.current_node_index = 0
    
    def _send_request(self, request: Dict, timeout: float = 5.0) -> Optional[Dict]:
        """
        Send a request to an auction node, trying multiple nodes if necessary.
        
        Args:
            request: Request dictionary
            timeout: Socket timeout in seconds
        
        Returns:
            Response from node or None if all nodes fail
        """
        for attempt in range(len(self.node_addresses)):
            host, port = self.node_addresses[self.current_node_index]
            try:
                sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
                sock.settimeout(timeout)
                sock.connect((host, port))
                sock.send(json.dumps(request).encode('utf-8'))
                response = sock.recv(4096).decode('utf-8')
                sock.close()
                return json.loads(response)
            except Exception as e:
                # Try next node
                self.current_node_index = (self.current_node_index + 1) % len(self.node_addresses)
                if attempt == len(self.node_addresses) - 1:
                    print(f"Error: Could not reach any auction node: {e}")
                    return None
    
    def bid(self, bidder_id: str, amount: int) -> Dict:
        """
        Place a bid in the auction.
        
        Args:
            bidder_id: Unique identifier for the bidder
            amount: Bid amount (must be positive integer)
        
        Returns:
            Response with status and details
        """
        request = {
            'method': 'bid',
            'bidder_id': bidder_id,
            'amount': amount
        }
        return self._send_request(request)
    
    def result(self) -> Dict:
        """
        Query the auction result/status.
        
        Returns:
            Response with auction status
        """
        request = {'method': 'result'}
        return self._send_request(request)

    def reset(self) -> Optional[Dict]:
        """
        Administrative: reset the auction state on a node (used by tests).
        """
        request = {'method': 'reset'}
        return self._send_request(request)


def interactive_client(node_addresses: List[Tuple[str, int]]) -> None:
    """Run an interactive client session"""
    client = AuctionClient(node_addresses)
    bidder_id = None
    
    print("=" * 60)
    print("Distributed Auction System - Client")
    print("=" * 60)
    print(f"Connected to nodes: {node_addresses}")
    print()
    
    while True:
        print("Commands:")
        print("  1. bid <amount>    - Place a bid (auto-registers on first bid)")
        print("  2. result          - Check auction status")
        print("  3. exit            - Exit client")
        print()
        
        cmd = input("Enter command: ").strip()
        
        if cmd == "exit":
            break
        
        parts = cmd.split()
        
        if not parts:
            continue
        
        if parts[0] == "bid":
            if len(parts) < 2:
                print("Error: bid requires an amount")
                continue
            
            if bidder_id is None:
                bidder_id = input("Enter your bidder ID (for registration): ").strip()
            
            try:
                amount = int(parts[1])
                response = client.bid(bidder_id, amount)
                print(f"Response: {response}")
                print()
            except ValueError:
                print("Error: Amount must be an integer")
        
        elif parts[0] == "result":
            response = client.result()
            if response:
                if response['status'] == 'auction_ended':
                    print(f"Auction Ended!")
                    print(f"  Winner: {response['winner']}")
                    print(f"  Winning bid: {response['winning_bid']}")
                    print(f"  All bids: {response['all_bids']}")
                else:
                    print(f"Auction Ongoing")
                    print(f"  Highest bid: {response['highest_bid']}")
                    print(f"  Highest bidder: {response['highest_bidder']}")
                    print(f"  Time remaining: {response['time_remaining']:.1f}s")
                print()
        
        else:
            print("Unknown command")
            print()


if __name__ == '__main__':
    import sys
    
    if len(sys.argv) > 1:
        # Command-line mode: python auction_client.py <node1_port> <node2_port> ...
        node_addresses = [('localhost', int(port)) for port in sys.argv[1:]]
    else:
        # Default: connect to 3 nodes on ports 5000, 5001, 5002
        node_addresses = [('localhost', 5000), ('localhost', 5001), ('localhost', 5002)]
    
    interactive_client(node_addresses)
