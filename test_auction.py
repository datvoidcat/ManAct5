"""
Distributed Auction System - Automated Test Suite
Tests the auction system with various scenarios including crash resilience.
"""

import subprocess
import time
import sys
import os
import json
import socket
from typing import List, Tuple, Optional
from auction_client import AuctionClient


def wait_for_nodes(node_addresses: List[Tuple[str, int]], timeout: float = 5.0) -> bool:
    """Wait for all nodes to be ready"""
    start_time = time.time()
    while time.time() - start_time < timeout:
        all_ready = True
        for host, port in node_addresses:
            try:
                sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
                sock.settimeout(0.5)
                sock.connect((host, port))
                sock.close()
            except:
                all_ready = False
                break
        if all_ready:
            return True
        time.sleep(0.1)
    return False


def test_basic_bidding():
    """Test basic bidding functionality"""
    print("\n" + "="*60)
    print("TEST 1: Basic Bidding")
    print("="*60)
    
    client = AuctionClient([('localhost', 5000)])
    
    # First bid from Alice
    print("Alice bids 100...")
    resp = client.bid('alice', 100)
    assert resp['status'] == 'success', f"Expected success, got {resp}"
    print(f"✓ Alice's bid accepted: {resp['message']}")
    
    # First bid from Bob
    print("Bob bids 150...")
    resp = client.bid('bob', 150)
    assert resp['status'] == 'success', f"Expected success, got {resp}"
    print(f"✓ Bob's bid accepted: {resp['message']}")
    
    # Check result
    print("Checking result...")
    resp = client.result()
    assert resp['highest_bidder'] == 'bob', "Bob should be highest bidder"
    assert resp['highest_bid'] == 150, "Highest bid should be 150"
    print(f"✓ Highest bidder: {resp['highest_bidder']}, bid: {resp['highest_bid']}")


def test_invalid_bids():
    """Test invalid bid scenarios"""
    print("\n" + "="*60)
    print("TEST 2: Invalid Bids")
    print("="*60)
    
    client = AuctionClient([('localhost', 5000)])
    
    # First valid bid
    print("Charlie bids 200...")
    resp = client.bid('charlie', 200)
    assert resp['status'] == 'success'
    print(f"✓ Charlie's bid accepted")
    
    # Charlie tries to bid lower - should fail
    print("Charlie tries to bid 180 (lower than 200)...")
    resp = client.bid('charlie', 180)
    assert resp['status'] == 'fail', "Lower bid should fail"
    print(f"✓ Lower bid rejected: {resp['message']}")
    
    # Charlie bids higher - should succeed
    print("Charlie bids 250 (higher)...")
    resp = client.bid('charlie', 250)
    assert resp['status'] == 'success', "Higher bid should succeed"
    print(f"✓ Higher bid accepted")


def test_replication():
    """Test state replication across nodes"""
    print("\n" + "="*60)
    print("TEST 3: State Replication")
    print("="*60)
    
    # Connect to different nodes
    client1 = AuctionClient([('localhost', 5000)])
    client2 = AuctionClient([('localhost', 5001)])
    client3 = AuctionClient([('localhost', 5002)])
    
    print("Client1 (Node 0) bids with Dave: 500")
    resp = client1.bid('dave', 500)
    assert resp['status'] == 'success'
    print(f"✓ Bid accepted on Node 0")
    
    # Wait for replication to appear on other nodes (poll for up to 3s)
    deadline = time.time() + 3.0
    seen_on_1 = False
    seen_on_2 = False
    while time.time() < deadline and (not seen_on_1 or not seen_on_2):
        r1 = client2.result()
        r2 = client3.result()
        if r1 and r1.get('highest_bidder') == 'dave' and r1.get('highest_bid') == 500:
            seen_on_1 = True
        if r2 and r2.get('highest_bidder') == 'dave' and r2.get('highest_bid') == 500:
            seen_on_2 = True
        if not (seen_on_1 and seen_on_2):
            time.sleep(0.1)

    assert seen_on_1, f"Expected dave to replicate to Node 1, last seen: {r1}"
    assert seen_on_2, f"Expected dave to replicate to Node 2, last seen: {r2}"
    print(f"✓ Node 1 and Node 2 see replicated state: dave bid 500")


def test_crash_resilience():
    """Test resilience to single node crash"""
    print("\n" + "="*60)
    print("TEST 4: Crash Resilience (Killing one node)")
    print("="*60)
    
    # Get initial state from all nodes
    client0 = AuctionClient([('localhost', 5000)])
    client1 = AuctionClient([('localhost', 5001)])
    client2 = AuctionClient([('localhost', 5002)])
    
    print("Eve bids 300 through Node 0...")
    resp = client0.bid('eve', 300)
    assert resp['status'] == 'success'
    print(f"✓ Bid placed on Node 0")
    
    # Give time for replication
    time.sleep(0.5)
    
    print("Verifying all nodes have the state...")
    resp = client2.result()
    assert resp['highest_bidder'] == 'eve'
    print(f"✓ Node 2 has replicated state")
    
    # Kill node 1
    print("\n⚠️  Killing Node 1 (PID will crash)...")
    os.system("pkill -f 'python auction_node.py 1' 2>/dev/null")
    time.sleep(1)
    print("✓ Node 1 killed")
    
    # Try to connect to killed node - should fail
    print("Attempting to connect to killed Node 1...")
    try:
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.settimeout(1.0)
        sock.connect(('localhost', 5001))
        print("✗ Node 1 still responding (kill failed)")
        sock.close()
    except:
        print("✓ Node 1 is down")
    
    # System should still work via other nodes
    print("\nFrank bids 350 through Node 0 (Node 1 is down)...")
    resp = client0.bid('frank', 350)
    assert resp['status'] == 'success'
    print(f"✓ Bid accepted despite Node 1 crash")
    
    time.sleep(0.5)
    
    print("Checking result from Node 2...")
    resp = client2.result()
    assert resp['highest_bidder'] == 'frank'
    assert resp['highest_bid'] == 350
    print(f"✓ Node 2 has latest state: {resp['highest_bidder']} bid {resp['highest_bid']}")
    print(f"✓ SYSTEM RESILIENT TO 1 CRASH")


def run_all_tests():
    """Run all tests"""
    print("\n" + "="*70)
    print(" DISTRIBUTED AUCTION SYSTEM - TEST SUITE")
    print("="*70)
    
    node_addresses = [
        ('localhost', 5000),
        ('localhost', 5001),
        ('localhost', 5002)
    ]
    
    print("\nWaiting for nodes to be ready...")
    if not wait_for_nodes(node_addresses):
        print("ERROR: Not all nodes are ready. Make sure to run start_system.sh first!")
        sys.exit(1)
    
    print("✓ All nodes are ready\n")
    # Ensure auction starts in clean state
    admin_client = AuctionClient([('localhost', 5000)])
    admin_client.reset()
    
    try:
        # Run each test with a clean auction state to keep tests independent
        admin_client.reset()
        time.sleep(0.5)
        test_basic_bidding()

        admin_client.reset()
        time.sleep(0.5)
        test_invalid_bids()

        admin_client.reset()
        time.sleep(0.5)
        test_replication()

        admin_client.reset()
        time.sleep(0.5)
        test_crash_resilience()
        
        print("\n" + "="*70)
        print(" ✓ ALL TESTS PASSED")
        print("="*70 + "\n")
        
    except AssertionError as e:
        print(f"\n✗ TEST FAILED: {e}\n")
        sys.exit(1)
    except Exception as e:
        print(f"\n✗ ERROR: {e}\n")
        sys.exit(1)


if __name__ == '__main__':
    run_all_tests()
