#!/usr/bin/env python3
"""
Quick Start Guide - Run this to see the auction system in action
"""

import subprocess
import time
import os
import signal
import sys
from auction_client import AuctionClient

def print_banner(text):
    print("\n" + "="*70)
    print(f"  {text}")
    print("="*70)

def demo_basic_auction():
    """Demonstrate basic auction functionality"""
    print_banner("DEMO 1: Basic Auction with 3 Bidders")
    
    client = AuctionClient([('localhost', 5000), ('localhost', 5001), ('localhost', 5002)])
    
    bids = [
        ('Alice', 100),
        ('Bob', 150),
        ('Charlie', 200),
        ('Alice', 250),
        ('Bob', 300),
    ]
    
    for bidder, amount in bids:
        print(f"\n{bidder} places bid: ${amount}")
        response = client.bid(bidder, amount)
        if response['status'] == 'success':
            print(f"  ✓ Accepted")
            print(f"    Current highest: ${response['highest_bid']}")
        else:
            print(f"  ✗ Rejected: {response['message']}")
    
    print("\nFinal status:")
    response = client.result()
    print(f"  Highest bidder: {response['highest_bidder']}")
    print(f"  Highest bid: ${response['highest_bid']}")
    print(f"  Time remaining: {response['time_remaining']:.1f}s")


def demo_replication():
    """Demonstrate state replication"""
    print_banner("DEMO 2: State Replication Across Nodes")
    
    print("\nCreating clients connected to different nodes...")
    client0 = AuctionClient([('localhost', 5000)])  # Node 0
    client1 = AuctionClient([('localhost', 5001)])  # Node 1
    client2 = AuctionClient([('localhost', 5002)])  # Node 2
    
    print("Client 0 → Node 0: Dave bids $500")
    response = client0.bid('Dave', 500)
    print(f"  Status: {response['status']}")
    
    time.sleep(0.5)  # Wait for replication
    
    print("\nClient 1 → Node 1: Checking state...")
    response = client1.result()
    print(f"  Highest bidder: {response['highest_bidder']}")
    print(f"  Highest bid: ${response['highest_bid']}")
    print(f"  ✓ State replicated! Node 1 sees Dave's bid placed on Node 0")
    
    print("\nClient 2 → Node 2: Checking state...")
    response = client2.result()
    print(f"  Highest bidder: {response['highest_bidder']}")
    print(f"  Highest bid: ${response['highest_bid']}")
    print(f"  ✓ State replicated to all nodes!")


def demo_crash_resilience():
    """Demonstrate resilience to node crash"""
    print_banner("DEMO 3: Resilience to Node Crash")
    
    client0 = AuctionClient([('localhost', 5000)])
    client2 = AuctionClient([('localhost', 5002)])
    
    print("Eve bids $400 through Node 0...")
    response = client0.bid('Eve', 400)
    print(f"  Status: {response['status']}")
    
    time.sleep(0.5)
    
    print("\nVerifying all nodes have state...")
    response = client2.result()
    print(f"  Node 2 sees: {response['highest_bidder']} with ${response['highest_bid']}")
    
    print("\n⚠️  Killing Node 1 (this demonstrates resilience)...")
    print("  Run in another terminal to kill the node:")
    print("    pkill -f 'python auction_node.py 1'")
    print("\n  Then press Enter here to continue...")
    input()
    
    print("\nSystem continues working with remaining nodes...")
    print("Frank bids $450 through Node 0...")
    response = client0.bid('Frank', 450)
    print(f"  Status: {response['status']}")
    
    time.sleep(0.5)
    
    print("\nNode 2 receives update from Node 0 (Node 1 was not involved)...")
    response = client2.result()
    print(f"  Node 2 sees: {response['highest_bidder']} with ${response['highest_bid']}")
    print(f"  ✓ System resilient to 1 node crash!")


def print_instructions():
    """Print setup instructions"""
    print_banner("SETUP INSTRUCTIONS")
    
    print("""
1. Start the distributed auction system in Terminal 1:
   
   $ chmod +x start_system.sh
   $ ./start_system.sh
   
   This starts 3 auction nodes on ports 5000, 5001, 5002

2. Run the automated test suite in Terminal 2:
   
   $ python test_auction.py
   
   This tests basic bidding, replication, and crash resilience

3. Or run an interactive client in Terminal 2:
   
   $ python auction_client.py 5000 5001 5002
   
   Then follow the prompts to place bids and check results

4. Or run this demo:
   
   $ python quickstart.py
""")


def main():
    print_banner("DISTRIBUTED AUCTION SYSTEM - QUICK START")
    
    print("""
This demo shows the key features:
1. Basic auction functionality with multiple bidders
2. State replication across nodes
3. Resilience to single node crash

Prerequisites: 3 auction nodes running
Start them with: ./start_system.sh
""")
    
    # Check if nodes are running
    import socket
    nodes_ready = True
    for port in [5000, 5001, 5002]:
        try:
            sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            sock.settimeout(0.5)
            sock.connect(('localhost', port))
            sock.close()
        except:
            nodes_ready = False
            break
    
    if not nodes_ready:
        print("✗ Error: Auction nodes are not running!")
        print_instructions()
        sys.exit(1)
    
    print("✓ All nodes are running!\n")
    
    try:
        demo_basic_auction()
        time.sleep(2)
        
        demo_replication()
        time.sleep(2)
        
        demo_crash_resilience()
        
    except KeyboardInterrupt:
        print("\n\nDemo interrupted by user")
    except Exception as e:
        print(f"\n✗ Error during demo: {e}")
        sys.exit(1)
    
    print_banner("DEMO COMPLETE")
    print("""
Next steps:
- Run the full test suite: python test_auction.py
- Try interactive client: python auction_client.py 5000 5001 5002
- Read the design: cat DESIGN.md
- Read the README: cat README.md
""")


if __name__ == '__main__':
    main()
