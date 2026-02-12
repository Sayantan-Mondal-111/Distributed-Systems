import sys
import time
import socket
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
                if quantity < 0:
                    print("Quantity must be zero or positive")
                    return
                self.node.set_stock(product_id, quantity, reason="cli_set")
                print(f"Set {product_id} stock to {quantity} (cluster-wide)")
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
    
    def print_usage_and_exit():
        print("\nUsage:")
        print("  python3 interactive_cli.py <port> [bootstrap_host] [bootstrap_port]")
        print("  python3 interactive_cli.py <bind_host> <port> [bootstrap_host] [bootstrap_port] [advertise_host]")
        print("\nExamples:")
        print("  python3 interactive_cli.py 5000")
        print("  python3 interactive_cli.py 5001 127.0.0.1 5000")
        print("  python3 interactive_cli.py 0.0.0.0 5000")
        print("  python3 interactive_cli.py 0.0.0.0 5001 10.0.0.5 5000 10.0.0.7")
        sys.exit(1)

    def resolve_advertise_host(bind_host: str, bootstrap_host: str, explicit: str):
        if explicit:
            return explicit
        if bind_host not in {"0.0.0.0", "::"}:
            return bind_host

        target = bootstrap_host or "8.8.8.8"
        try:
            probe = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
            probe.connect((target, 80))
            detected = probe.getsockname()[0]
            probe.close()
            if detected and detected != "0.0.0.0":
                return detected
        except Exception:
            pass
        return "127.0.0.1"

    args = sys.argv[1:]
    if not args:
        print_usage_and_exit()

    bind_host = "127.0.0.1"
    arg_idx = 0
    if args[0].isdigit():
        try:
            port = int(args[0])
        except ValueError:
            print_usage_and_exit()
        arg_idx = 1
    else:
        if len(args) < 2:
            print_usage_and_exit()
        bind_host = args[0]
        try:
            port = int(args[1])
        except ValueError:
            print_usage_and_exit()
        arg_idx = 2

    warehouse_id = f"WAREHOUSE_{port}"
    
    bootstrap_host = None
    bootstrap_port = None
    advertise_host_arg = None

    remaining = args[arg_idx:]
    if len(remaining) in (2, 3):
        bootstrap_host = remaining[0]
        try:
            bootstrap_port = int(remaining[1])
        except ValueError:
            print_usage_and_exit()
        if len(remaining) == 3:
            advertise_host_arg = remaining[2]
    elif len(remaining) == 1:
        advertise_host_arg = remaining[0]
    elif len(remaining) != 0:
        print_usage_and_exit()

    advertise_host = resolve_advertise_host(bind_host, bootstrap_host, advertise_host_arg)

    print(f"Binding to {bind_host}:{port}")
    print(f"Advertising node as {advertise_host}:{port}")

    node = WarehouseNode(bind_host, port, warehouse_id, advertise_host=advertise_host)
    node.start(bootstrap_host, bootstrap_port)
    
    time.sleep(2)
    
    cli = InteractiveCLI(node)
    cli.start()


if __name__ == "__main__":
    main()
