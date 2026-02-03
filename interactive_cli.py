import sys
import threading
import time
from warehouse_node import WarehouseNode


class InteractiveCLI:
    
    def __init__(self, node: WarehouseNode):
        self.node = node
        self.running = True
    
    def start(self):
        self.print_banner()
        self.print_help()
        
        while self.running:
            try:
                command = input("\nwarehouse> ").strip().lower()
                self.handle_command(command)
            except KeyboardInterrupt:
                print("\nUse 'quit' to exit.")
            except EOFError:
                break
    
    def print_banner(self):
        print("""
╔══════════════════════════════════════════════════════════════╗
║  Distributed Warehouse Inventory System                     ║
║  Interactive Management Console                              ║
╚══════════════════════════════════════════════════════════════╝
        """)
        print(f"Node ID: {self.node.node_id}")
        print(f"Warehouse: {self.node.warehouse_id}")
        print()
    
    def print_help(self):
        print("Available Commands:")
        print("  status              - Show node status")
        print("  inventory           - Show current inventory")
        print("  nodes               - List active nodes")
        print("  add <product> <qty> - Add stock (e.g., add PROD_A 50)")
        print("  remove <product> <qty> - Remove stock")
        print("  set <product> <qty> - Set stock to specific value")
        print("  query <product>     - Query stock for a product")
        print("  sync                - Synchronize inventory with other nodes")
        print("  vote <message>      - Initiate a vote")
        print("  history             - Show transaction history")
        print("  help                - Show this help message")
        print("  quit                - Exit the CLI")
    
    def handle_command(self, command: str):
        if not command:
            return
        
        parts = command.split()
        cmd = parts[0]
        
        if cmd == "help":
            self.print_help()
        
        elif cmd == "quit" or cmd == "exit":
            self.running = False
            print("Shutting down...")
            self.node.stop()
        
        elif cmd == "status":
            self.show_status()
        
        elif cmd == "inventory":
            self.show_inventory()
        
        elif cmd == "nodes":
            self.show_nodes()
        
        elif cmd == "add" and len(parts) == 3:
            product_id = parts[1].upper()
            try:
                quantity = int(parts[2])
                if quantity > 0:
                    self.node.update_inventory(product_id, quantity)
                    print(f"Added {quantity} units of {product_id}")
                else:
                    print("Quantity must be positive")
            except ValueError:
                print("Invalid quantity")
        
        elif cmd == "remove" and len(parts) == 3:
            product_id = parts[1].upper()
            try:
                quantity = int(parts[2])
                if quantity > 0:
                    self.node.update_inventory(product_id, -quantity)
                    print(f"Removed {quantity} units of {product_id}")
                else:
                    print("Quantity must be positive")
            except ValueError:
                print("Invalid quantity")
        
        elif cmd == "set" and len(parts) == 3:
            product_id = parts[1].upper()
            try:
                quantity = int(parts[2])
                with self.node.inventory_lock:
                    self.node.inventory[product_id] = quantity
                print(f"Set {product_id} stock to {quantity}")
            except ValueError:
                print("Invalid quantity")
        
        elif cmd == "query" and len(parts) == 2:
            product_id = parts[1].upper()
            stock = self.node.query_inventory(product_id)
            print(f"{product_id}: {stock} units")
        
        elif cmd == "sync":
            self.node.synchronize_inventory()
            print("Inventory synchronization requested")
        
        elif cmd == "vote" and len(parts) >= 2:
            message = " ".join(parts[1:])
            proposal = {"message": message, "timestamp": time.time()}
            vote_id = self.node.initiate_vote(proposal)
            print(f"Vote initiated: {vote_id}")
        
        elif cmd == "history":
            self.show_history()
        
        else:
            print(f"Unknown command: {command}")
            print("Type 'help' for available commands")
    
    def show_status(self):
        status = self.node.get_status()
        print("\n" + "="*60)
        print("Node Status")
        print("="*60)
        print(f"Node ID:        {status['node_id']}")
        print(f"Warehouse:      {status['warehouse_id']}")
        print(f"Active Nodes:   {status['active_nodes']}")
        print(f"Total Nodes:    {status['total_nodes']}")
        print(f"Vector Clock:   {status['vector_clock']}")
        print(f"\nInventory Status:")
        print(f"  Total Products: {status['inventory']['total_products']}")
        print(f"  Total Stock:    {status['inventory']['total_stock']}")
        print(f"  Transactions:   {status['inventory']['transactions']}")
        print(f"\nMulticast Status:")
        print(f"  Next Seq #:     {status['multicast']['next_sequence_number']}")
        print(f"  Next Deliver:   {status['multicast']['next_to_deliver']}")
        print(f"  Buffer Size:    {status['multicast']['buffer_size']}")
        print("="*60)
    
    def show_inventory(self):
        inventory = self.node.get_full_inventory()
        print("\n" + "="*60)
        print("Current Inventory")
        print("="*60)
        if inventory:
            for product_id, quantity in sorted(inventory.items()):
                print(f"  {product_id:20s} {quantity:6d} units")
            print("="*60)
            print(f"Total Stock: {sum(inventory.values())} units across {len(inventory)} products")
        else:
            print("  No inventory data")
        print("="*60)
    
    def show_nodes(self):
        with self.node.nodes_lock:
            all_nodes = self.node.known_nodes | {self.node.node_id}
            failed_nodes = self.node.failed_nodes.copy()
        
        active_nodes = all_nodes - failed_nodes
        
        print("\n" + "="*60)
        print("Network Nodes")
        print("="*60)
        print(f"Total Known: {len(all_nodes)}")
        print(f"Active:      {len(active_nodes)}")
        print(f"Failed:      {len(failed_nodes)}")
        print("\nActive Nodes:")
        for node_id in sorted(active_nodes):
            print(f"  ✓ {node_id}")
        if failed_nodes:
            print("\nFailed Nodes:")
            for node_id in sorted(failed_nodes):
                print(f"  ✗ {node_id}")
        print("="*60)
    
    def show_history(self):
        with self.node.inventory_lock:
            history = self.node.transaction_history[-20:]  
        
        print("\n" + "="*60)
        print("Recent Transactions (last 20)")
        print("="*60)
        if history:
            for txn in reversed(history):  
                print(f"Product: {txn['product_id']}")
                print(f"  Change:  {txn['quantity_change']:+d}")
                print(f"  Stock:   {txn['old_stock']} → {txn['new_stock']}")
                print(f"  Source:  {txn['source_node']}")
                print(f"  Txn ID:  {txn['transaction_id'][:8]}...")
                print()
        else:
            print("  No transaction history")
        print("="*60)


def main():
    print("Starting interactive warehouse management console...")
    
    if len(sys.argv) < 2:
        print("\nUsage: python3 interactive_cli.py <port> [bootstrap_host] [bootstrap_port]")
        print("  port:           Port for this node (e.g., 5000)")
        print("  bootstrap_host: Optional bootstrap node host (default: 127.0.0.1)")
        print("  bootstrap_port: Optional bootstrap node port")
        print("\nExamples:")
        print("  python3 interactive_cli.py 5000                    # Bootstrap node")
        print("  python3 interactive_cli.py 5001 127.0.0.1 5000     # Join existing cluster")
        sys.exit(1)
    
    port = int(sys.argv[1])
    host = "127.0.0.1"
    warehouse_id = f"WAREHOUSE_{port}"
    
    bootstrap_host = None
    bootstrap_port = None
    
    if len(sys.argv) >= 4:
        bootstrap_host = sys.argv[2]
        bootstrap_port = int(sys.argv[3])
    
    node = WarehouseNode(host, port, warehouse_id)
    node.start(bootstrap_host, bootstrap_port)
    
    time.sleep(2)
    
    cli = InteractiveCLI(node)
    cli.start()


if __name__ == "__main__":
    main()
