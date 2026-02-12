import socket
import json
import threading
import time
import uuid
from typing import Optional, Set, Dict, Any


class WarehouseNode:
    BUFFER_SIZE = 65536
    HEARTBEAT_INTERVAL = 2.0
    HEARTBEAT_TIMEOUT = 10.0
    VOTE_TIMEOUT = 5.0
    MAX_BUFFERED_MESSAGES = 1000
    DELIVERY_GAP_TIMEOUT = 1.5
    GAP_SYNC_COOLDOWN = 3.0
    MAX_TRANSACTION_HISTORY = 10000

    def __init__(self, host: str, port: int, warehouse_id: str, advertise_host: Optional[str] = None):
        self.host = host
        self.advertise_host = advertise_host or host
        self.port = port
        self.node_id = f"{self.advertise_host}:{port}"
        self.warehouse_id = warehouse_id
        
        self.socket = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.socket.bind((host, port))
        self.socket.settimeout(0.1)
        
        self.vector_clock: Dict[str, int] = {self.node_id: 0}
        self.clock_lock = threading.Lock()
        
        self.known_nodes: Set[str] = set()
        self.last_heartbeat: Dict[str, float] = {}
        self.failed_nodes: Set[str] = set()
        self.nodes_lock = threading.Lock()
        
        self.inventory: Dict[str, int] = {}
        self.transaction_history: list = []
        self.inventory_lock = threading.Lock()
        
        self.next_sequence_number = 1
        self.sequence_lock = threading.Lock()
        self.message_buffer: Dict[str, Dict[int, Dict[str, Any]]] = {}
        self.next_to_deliver_by_sender: Dict[str, int] = {}
        self.highest_sequence_seen: Dict[str, int] = {}
        self.sequence_wait_start: Dict[str, float] = {}
        self.delivered_sequences: Set[str] = set()
        self.last_gap_sync_time = 0.0
        self.buffer_lock = threading.Lock()
        
        self.active_votes: Dict[str, Dict[str, Any]] = {}
        self.participated_votes: Set[str] = set()
        self.votes_lock = threading.Lock()
        
        self.running = False
        self.threads = []
        
    
    def start(self, bootstrap_host: Optional[str] = None, bootstrap_port: Optional[int] = None):

        self.running = True
        
        receiver_thread = threading.Thread(target=self._socket_receive_loop, daemon=True)
        receiver_thread.start()
        self.threads.append(receiver_thread)
        
        heartbeat_thread = threading.Thread(target=self._heartbeat_loop, daemon=True)
        heartbeat_thread.start()
        self.threads.append(heartbeat_thread)
        
        failure_thread = threading.Thread(target=self._failure_detection_loop, daemon=True)
        failure_thread.start()
        self.threads.append(failure_thread)
        
        delivery_thread = threading.Thread(target=self._delivery_loop, daemon=True)
        delivery_thread.start()
        self.threads.append(delivery_thread)
        
        print(f"[{self.node_id}] All threads started (socket, heartbeat, failure detection, delivery)")
        
        if bootstrap_host and bootstrap_port:
            self._send_discovery_request(bootstrap_host, bootstrap_port)
            print(f"[{self.node_id}] Sent discovery request to {bootstrap_host}:{bootstrap_port}")
    
    def stop(self):
        """Stop all threads and close socket."""
        print(f"[{self.node_id}] Stopping node...")
        self.running = False
        
        for thread in self.threads:
            thread.join(timeout=2.0)
        
        self.socket.close()
        print(f"[{self.node_id}] Node stopped")
    
    
    def _send_raw_message(self, message: dict, dest_host: str, dest_port: int) -> bool:
        try:
            data = json.dumps(message).encode('utf-8')
            self.socket.sendto(data, (dest_host, dest_port))
            return True
        except Exception as e:
            print(f"[{self.node_id}] Send error to {dest_host}:{dest_port}: {e}")
            return False
    
    def _socket_receive_loop(self):

        print(f"[{self.node_id}] Socket receive loop started")
        
        while self.running:
            try:
                data, sender_addr = self.socket.recvfrom(self.BUFFER_SIZE)
                
                message = json.loads(data.decode('utf-8'))
                
                sender_host, sender_port = sender_addr
                
                threading.Thread(
                    target=self._process_message,
                    args=(message, sender_host, sender_port),
                    daemon=True
                ).start()
                
            except socket.timeout:
                continue
            except Exception as e:
                if self.running:
                    print(f"[{self.node_id}] Receive error: {e}")
        
        print(f"[{self.node_id}] Socket receive loop stopped")
    
    
    def _increment_clock(self):
        with self.clock_lock:
            self.vector_clock[self.node_id] += 1
    
    def _update_clock(self, other_clock: Dict[str, int]):
        with self.clock_lock:
            for node_id in other_clock:
                if node_id not in self.vector_clock:
                    self.vector_clock[node_id] = 0
            
            for node_id in self.vector_clock:
                if node_id in other_clock:
                    self.vector_clock[node_id] = max(
                        self.vector_clock[node_id],
                        other_clock[node_id]
                    )
            
            self.vector_clock[self.node_id] += 1
    
    def _get_clock_copy(self) -> Dict[str, int]:
        with self.clock_lock:
            return self.vector_clock.copy()
    
    
    def _send_discovery_request(self, bootstrap_host: str, bootstrap_port: int):
        message = {
            'type': 'DISCOVERY_REQUEST',
            'sender_id': self.node_id,
            'timestamp': time.time()
        }
        self._send_raw_message(message, bootstrap_host, bootstrap_port)
    
    def _handle_discovery_request(self, sender_id: str, sender_host: str, sender_port: int):
        with self.nodes_lock:
            if sender_id not in self.known_nodes and sender_id != self.node_id:
                self.known_nodes.add(sender_id)
                self.last_heartbeat[sender_id] = time.time()
                print(f"[{self.node_id}] Discovered node: {sender_id}")
            
            known_list = list(self.known_nodes | {self.node_id})
        
        message = {
            'type': 'DISCOVERY_RESPONSE',
            'sender_id': self.node_id,
            'known_nodes': known_list,
            'timestamp': time.time()
        }
        self._send_raw_message(message, sender_host, sender_port)
    
    def _handle_discovery_response(self, known_nodes: list):
        with self.nodes_lock:
            for node_id in known_nodes:
                if node_id != self.node_id and node_id not in self.known_nodes:
                    self.known_nodes.add(node_id)
                    self.last_heartbeat[node_id] = time.time()
                    print(f"[{self.node_id}] Learned about node: {node_id}")
    
    def _heartbeat_loop(self):
        print(f"[{self.node_id}] Heartbeat loop started")
        
        while self.running:
            time.sleep(self.HEARTBEAT_INTERVAL)
            
            with self.nodes_lock:
                nodes = list(self.known_nodes - {self.node_id})
            
            message = {
                'type': 'HEARTBEAT',
                'sender_id': self.node_id,
                'timestamp': time.time()
            }
            
            for node_id in nodes:
                try:
                    host, port = node_id.rsplit(':', 1)
                    self._send_raw_message(message, host, int(port))
                except Exception as e:
                    pass
        
        print(f"[{self.node_id}] Heartbeat loop stopped")
    
    def _handle_heartbeat(self, sender_id: str):
        """Process heartbeat and update node status."""
        current_time = time.time()
        
        with self.nodes_lock:
            self.last_heartbeat[sender_id] = current_time
            
            if sender_id in self.failed_nodes:
                self.failed_nodes.remove(sender_id)
                print(f"[{self.node_id}] Node recovered: {sender_id}")
            
            if sender_id not in self.known_nodes:
                self.known_nodes.add(sender_id)
                print(f"[{self.node_id}] New node via heartbeat: {sender_id}")
    
    def _failure_detection_loop(self):
        """Detect failed nodes based on heartbeat timeout."""
        print(f"[{self.node_id}] Failure detection loop started")
        
        while self.running:
            time.sleep(self.HEARTBEAT_INTERVAL)
            current_time = time.time()
            
            with self.nodes_lock:
                nodes_to_check = list(self.known_nodes - {self.node_id})
                
                for node_id in nodes_to_check:
                    last_hb = self.last_heartbeat.get(node_id, 0)
                    time_since = current_time - last_hb
                    
                    if time_since > self.HEARTBEAT_TIMEOUT and node_id not in self.failed_nodes:
                        self.failed_nodes.add(node_id)
                        print(f"[{self.node_id}] Node failed: {node_id} (timeout: {time_since:.1f}s)")
        
        print(f"[{self.node_id}] Failure detection loop stopped")
    
    
    
    def _get_next_sequence(self) -> int:
        with self.sequence_lock:
            seq = self.next_sequence_number
            self.next_sequence_number += 1
            return seq
    
    def _multicast_message(self, message_type: str, payload: Any):

        seq_num = self._get_next_sequence()
        
        self._increment_clock()
        
        message = {
            'type': 'MULTICAST_MESSAGE',
            'message_type': message_type,
            'sequence_number': seq_num,
            'payload': payload,
            'sender_id': self.node_id,
            'vector_clock': self._get_clock_copy(),
            'timestamp': time.time()
        }
        
        with self.nodes_lock:
            recipients = self.known_nodes | {self.node_id}
        
        for node_id in recipients:
            try:
                host, port = node_id.rsplit(':', 1)
                self._send_raw_message(message, host, int(port))
            except Exception as e:
                pass
        
        print(f"[{self.node_id}] Multicast seq={seq_num} type={message_type} to {len(recipients)} nodes")
    
    def _handle_multicast_message(self, message: Dict[str, Any]):
        seq_num = message.get('sequence_number')
        sender_id = message.get('sender_id')
        if seq_num is None or sender_id is None:
            return

        message_key = f"{sender_id}#{seq_num}"
        with self.buffer_lock:
            if message_key in self.delivered_sequences:
                return

            sender_buffer = self.message_buffer.setdefault(sender_id, {})
            if seq_num in sender_buffer:
                return

            sender_buffer[seq_num] = message
            prev_high = self.highest_sequence_seen.get(sender_id, 0)
            if seq_num > prev_high:
                self.highest_sequence_seen[sender_id] = seq_num

            self._trim_message_buffer_locked()

    def _trim_message_buffer_locked(self):
        total_buffered = sum(len(sender_buf) for sender_buf in self.message_buffer.values())
        while total_buffered > self.MAX_BUFFERED_MESSAGES:
            sender_to_trim = None
            max_sender_buffer = 0
            for sender_id, sender_buf in self.message_buffer.items():
                if len(sender_buf) > max_sender_buffer:
                    max_sender_buffer = len(sender_buf)
                    sender_to_trim = sender_id

            if sender_to_trim is None:
                break

            sender_buf = self.message_buffer[sender_to_trim]
            if not sender_buf:
                del self.message_buffer[sender_to_trim]
                continue

            # Drop the farthest future message first to preserve near-term ordering.
            seq_to_drop = max(sender_buf.keys())
            del sender_buf[seq_to_drop]
            total_buffered -= 1
            print(f"[{self.node_id}] Buffer trim: dropped {sender_to_trim} seq={seq_to_drop}")

    def _delivery_loop(self):

        print(f"[{self.node_id}] Message delivery loop started")
        
        while self.running:
            time.sleep(0.1)  # Check frequently

            should_request_sync = False
            messages_to_deliver = []

            with self.buffer_lock:
                sender_ids = sorted(
                    set(self.message_buffer.keys())
                    | set(self.next_to_deliver_by_sender.keys())
                    | set(self.highest_sequence_seen.keys())
                )

                for sender_id in sender_ids:
                    expected = self.next_to_deliver_by_sender.get(sender_id, 1)
                    sender_buffer = self.message_buffer.setdefault(sender_id, {})

                    while True:
                        if expected in sender_buffer:
                            message_to_deliver = sender_buffer.pop(expected)
                            message_key = f"{sender_id}#{expected}"
                            self.delivered_sequences.add(message_key)
                            expected += 1
                            self.sequence_wait_start.pop(sender_id, None)
                            messages_to_deliver.append(message_to_deliver)
                            continue

                        highest_seen = self.highest_sequence_seen.get(sender_id, 0)
                        if highest_seen > expected:
                            now = time.time()
                            wait_start = self.sequence_wait_start.setdefault(sender_id, now)
                            if now - wait_start >= self.DELIVERY_GAP_TIMEOUT:
                                missing_key = f"{sender_id}#{expected}"
                                self.delivered_sequences.add(missing_key)
                                print(f"[{self.node_id}] Skipping missing seq={expected} from {sender_id}")
                                expected += 1
                                self.sequence_wait_start[sender_id] = now
                                should_request_sync = True
                                continue
                        else:
                            self.sequence_wait_start.pop(sender_id, None)

                        break

                    self.next_to_deliver_by_sender[sender_id] = expected
                    if not sender_buffer:
                        self.message_buffer.pop(sender_id, None)

                stale = set()
                for key in self.delivered_sequences:
                    parts = key.rsplit('#', 1)
                    if len(parts) == 2:
                        sid, seq_str = parts
                        try:
                            seq = int(seq_str)
                        except ValueError:
                            continue
                        if seq < self.next_to_deliver_by_sender.get(sid, 1):
                            stale.add(key)
                self.delivered_sequences -= stale

            for message_to_deliver in messages_to_deliver:
                self._deliver_message(message_to_deliver)

            if should_request_sync:
                now = time.time()
                if now - self.last_gap_sync_time >= self.GAP_SYNC_COOLDOWN:
                    self.last_gap_sync_time = now
                    self.synchronize_inventory()
        
        print(f"[{self.node_id}] Message delivery loop stopped")
    
    def _deliver_message(self, message: Dict[str, Any]):

        msg_type = message.get('message_type')
        payload = message.get('payload', {})
        sender_id = message.get('sender_id')
        seq_num = message.get('sequence_number')
        
        print(f"[{self.node_id}] Delivering seq={seq_num} type={msg_type} from {sender_id}")
        
        if 'vector_clock' in message:
            self._update_clock(message['vector_clock'])
        
        if msg_type == 'INVENTORY_UPDATE':
            self._handle_inventory_update(payload, sender_id)
        elif msg_type == 'INVENTORY_SET':
            self._handle_inventory_set(payload, sender_id)
        elif msg_type == 'INVENTORY_SYNC_REQUEST':
            self._handle_sync_request(payload, sender_id)
        elif msg_type == 'INVENTORY_SYNC_RESPONSE':
            self._handle_sync_response(payload, sender_id)
    
    
    def initiate_vote(self, proposal: dict) -> str:

        vote_id = str(uuid.uuid4())
        
        with self.nodes_lock:
            active_nodes = self.known_nodes - self.failed_nodes - {self.node_id}
            participants = active_nodes.copy()
        
        with self.votes_lock:
            self.active_votes[vote_id] = {
                'proposal': proposal,
                'participants': participants,
                'votes': {},
                'start_time': time.time(),
                'completed': False
            }

        if not participants:
            self._complete_vote(vote_id, True)
            print(f"[{self.node_id}] Initiated vote {vote_id} with 0 participants (auto-approved)")
            return vote_id
        
        # Send vote requests
        message = {
            'type': 'VOTE_REQUEST',
            'vote_id': vote_id,
            'proposal': proposal,
            'coordinator_id': self.node_id,
            'timestamp': time.time()
        }
        
        for node_id in participants:
            try:
                host, port = node_id.rsplit(':', 1)
                self._send_raw_message(message, host, int(port))
            except Exception as e:
                pass
        
        threading.Thread(
            target=self._vote_timeout,
            args=(vote_id,),
            daemon=True
        ).start()
        
        print(f"[{self.node_id}] Initiated vote {vote_id} with {len(participants)} participants")
        return vote_id
    
    def _handle_vote_request(self, vote_id: str, proposal: Any, 
                            coordinator_id: str, coordinator_host: str, coordinator_port: int):
        """Process vote request and cast vote."""
        with self.votes_lock:
            if vote_id in self.participated_votes:
                return
            self.participated_votes.add(vote_id)
        
        vote_decision = True
        
        message = {
            'type': 'VOTE_RESPONSE',
            'vote_id': vote_id,
            'voter_id': self.node_id,
            'vote': vote_decision,
            'timestamp': time.time()
        }
        
        self._send_raw_message(message, coordinator_host, coordinator_port)
        print(f"[{self.node_id}] Voted {vote_decision} on {vote_id}")
    
    def _handle_vote_response(self, vote_id: str, voter_id: str, vote: bool):
        """Process vote response and check for quorum."""
        final_result: Optional[bool] = None

        with self.votes_lock:
            if vote_id not in self.active_votes:
                return
            
            vote_info = self.active_votes[vote_id]
            if vote_info['completed']:
                return
            
            vote_info['votes'][voter_id] = vote
            
            total_participants = len(vote_info['participants'])
            total_votes = len(vote_info['votes'])
            approve_votes = sum(1 for v in vote_info['votes'].values() if v)
            
            # Quorum: >50%
            quorum_size = int(total_participants * 0.5) + 1
            
            # Approved?
            if approve_votes >= quorum_size:
                final_result = True
            elif (total_participants - total_votes + approve_votes) < quorum_size:
                final_result = False

        if final_result is not None:
            self._complete_vote(vote_id, final_result)
    
    def _complete_vote(self, vote_id: str, result: bool):
        with self.votes_lock:
            if vote_id not in self.active_votes:
                return
            
            vote_info = self.active_votes[vote_id]
            if vote_info['completed']:
                return
            
            vote_info['completed'] = True
            votes = vote_info['votes'].copy()
        
        print(f"[{self.node_id}] Vote {vote_id} completed: {'APPROVED' if result else 'REJECTED'}")
        print(f"[{self.node_id}] Votes: {votes}")
    
    def _vote_timeout(self, vote_id: str):
        time.sleep(self.VOTE_TIMEOUT)

        should_fail = False
        with self.votes_lock:
            if vote_id in self.active_votes and not self.active_votes[vote_id]['completed']:
                print(f"[{self.node_id}] Vote {vote_id} timed out")
                should_fail = True

        if should_fail:
            self._complete_vote(vote_id, False)
    
    
    def update_inventory(self, product_id: str, quantity_change: int) -> bool:

        transaction_id = str(uuid.uuid4())
        
        with self.inventory_lock:
            current = self.inventory.get(product_id, 0)
            new_stock = current + quantity_change
            
            if new_stock < 0:
                print(f"[{self.node_id}] Cannot update {product_id}: would be negative")
                return False
            
            self.inventory[product_id] = new_stock
            
            self.transaction_history.append({
                'transaction_id': transaction_id,
                'product_id': product_id,
                'quantity_change': quantity_change,
                'old_stock': current,
                'new_stock': new_stock,
                'source_node': self.node_id,
                'timestamp': time.time()
            })
            if len(self.transaction_history) > self.MAX_TRANSACTION_HISTORY:
                self.transaction_history = self.transaction_history[-self.MAX_TRANSACTION_HISTORY:]

            print(f"[{self.node_id}] Updated {product_id}: {current} -> {new_stock} ({quantity_change:+d})")

        payload = {
            'product_id': product_id,
            'quantity_change': quantity_change,
            'transaction_id': transaction_id,
            'source_node': self.node_id
        }

        self._multicast_message('INVENTORY_UPDATE', payload)
        return True
    
    def _handle_inventory_update(self, payload: dict, sender_id: str):
        product_id = payload.get('product_id')
        quantity_change = payload.get('quantity_change')
        transaction_id = payload.get('transaction_id')
        source_node = payload.get('source_node')
        
        if source_node == self.node_id:
            return
        
        with self.inventory_lock:
            current = self.inventory.get(product_id, 0)
            new_stock = current + quantity_change
            
            if new_stock < 0:
                print(f"[{self.node_id}] Skipping invalid update for {product_id}")
                return
            
            self.inventory[product_id] = new_stock
            
            self.transaction_history.append({
                'transaction_id': transaction_id,
                'product_id': product_id,
                'quantity_change': quantity_change,
                'old_stock': current,
                'new_stock': new_stock,
                'source_node': source_node,
                'timestamp': time.time()
            })
            if len(self.transaction_history) > self.MAX_TRANSACTION_HISTORY:
                self.transaction_history = self.transaction_history[-self.MAX_TRANSACTION_HISTORY:]

            print(f"[{self.node_id}] Applied update from {source_node}: {product_id} {current} -> {new_stock}")
    
    def query_inventory(self, product_id: str) -> int:
        with self.inventory_lock:
            return self.inventory.get(product_id, 0)
    
    def get_full_inventory(self) -> Dict[str, int]:
        with self.inventory_lock:
            return self.inventory.copy()
    
    def set_stock(self, product_id: str, quantity: int, reason: str = "manual"):
        transaction_id = str(uuid.uuid4())

        with self.inventory_lock:
            old = self.inventory.get(product_id, 0)
            self.inventory[product_id] = quantity
            self.transaction_history.append({
                'transaction_id': transaction_id,
                'product_id': product_id,
                'quantity_change': quantity - old,
                'old_stock': old,
                'new_stock': quantity,
                'source_node': self.node_id,
                'timestamp': time.time()
            })
            if len(self.transaction_history) > self.MAX_TRANSACTION_HISTORY:
                self.transaction_history = self.transaction_history[-self.MAX_TRANSACTION_HISTORY:]
            print(f"[{self.node_id}] Set {product_id} to {quantity} (was {old}, reason: {reason})")

        payload = {
            'product_id': product_id,
            'new_quantity': quantity,
            'transaction_id': transaction_id,
            'source_node': self.node_id,
            'reason': reason
        }
        self._multicast_message('INVENTORY_SET', payload)

    def _handle_inventory_set(self, payload: dict, sender_id: str):
        product_id = payload.get('product_id')
        new_quantity = payload.get('new_quantity')
        transaction_id = payload.get('transaction_id')
        source_node = payload.get('source_node')

        if source_node == self.node_id:
            return

        if product_id is None or new_quantity is None:
            return

        with self.inventory_lock:
            old = self.inventory.get(product_id, 0)
            self.inventory[product_id] = new_quantity
            self.transaction_history.append({
                'transaction_id': transaction_id,
                'product_id': product_id,
                'quantity_change': new_quantity - old,
                'old_stock': old,
                'new_stock': new_quantity,
                'source_node': source_node,
                'timestamp': time.time()
            })
            if len(self.transaction_history) > self.MAX_TRANSACTION_HISTORY:
                self.transaction_history = self.transaction_history[-self.MAX_TRANSACTION_HISTORY:]
            print(f"[{self.node_id}] Applied set from {source_node}: {product_id} {old} -> {new_quantity}")
    
    def synchronize_inventory(self):
        payload = {'requester_id': self.node_id}
        self._multicast_message('INVENTORY_SYNC_REQUEST', payload)
        print(f"[{self.node_id}] Requested inventory sync")
    
    def _handle_sync_request(self, payload: dict, sender_id: str):
        requester_id = payload.get('requester_id')
        
        if requester_id == self.node_id:
            return
        
        with self.inventory_lock:
            inv_copy = self.inventory.copy()
        
        response_payload = {
            'inventory': inv_copy,
            'source_node': self.node_id
        }
        
        self._multicast_message('INVENTORY_SYNC_RESPONSE', response_payload)
    
    def _handle_sync_response(self, payload: dict, sender_id: str):
        remote_inventory = payload.get('inventory', {})
        source_node = payload.get('source_node')
        
        if source_node == self.node_id:
            return
        
        with self.inventory_lock:
            for product_id, remote_qty in remote_inventory.items():
                local_qty = self.inventory.get(product_id, 0)
                
                if local_qty != remote_qty:
                    resolved = max(local_qty, remote_qty)
                    self.inventory[product_id] = resolved
                    print(f"[{self.node_id}] Merged {product_id}: local={local_qty}, "
                          f"remote={remote_qty}, resolved={resolved}")
    
    def get_status(self) -> Dict[str, Any]:
        with self.nodes_lock:
            active = len(self.known_nodes - self.failed_nodes - {self.node_id})
            total = len(self.known_nodes | {self.node_id})
        
        with self.inventory_lock:
            total_products = len(self.inventory)
            total_stock = sum(self.inventory.values())
            transactions = len(self.transaction_history)
        
        with self.buffer_lock:
            buffer_size = sum(len(sender_buf) for sender_buf in self.message_buffer.values())
            next_to_deliver = self.next_to_deliver_by_sender.copy()
        
        return {
            'node_id': self.node_id,
            'warehouse_id': self.warehouse_id,
            'active_nodes': active,
            'total_nodes': total,
            'vector_clock': str(self.vector_clock),
            'inventory': {
                'total_products': total_products,
                'total_stock': total_stock,
                'transactions': transactions
            },
            'multicast': {
                'next_sequence_number': self.next_sequence_number,
                'next_to_deliver': next_to_deliver,
                'buffer_size': buffer_size
            }
        }
    
    
    def _process_message(self, message: dict, sender_host: str, sender_port: int):
 
        msg_type = message.get('type')
        sender_id = message.get('sender_id') or f"{sender_host}:{sender_port}"

        if msg_type != 'MULTICAST_MESSAGE' and 'vector_clock' in message:
            self._update_clock(message['vector_clock'])
        
        if msg_type == 'DISCOVERY_REQUEST':
            reply_host, reply_port = sender_id.rsplit(':', 1)
            self._handle_discovery_request(sender_id, reply_host, int(reply_port))
        
        elif msg_type == 'DISCOVERY_RESPONSE':
            known_nodes = message.get('known_nodes', [])
            self._handle_discovery_response(known_nodes)
        
        elif msg_type == 'HEARTBEAT':
            self._handle_heartbeat(sender_id)
        
        elif msg_type == 'MULTICAST_MESSAGE':
            self._handle_multicast_message(message)
        
        elif msg_type == 'VOTE_REQUEST':
            vote_id = message.get('vote_id')
            proposal = message.get('proposal')
            coordinator_id = message.get('coordinator_id')
            coord_host, coord_port = coordinator_id.rsplit(':', 1)
            self._handle_vote_request(vote_id, proposal, coordinator_id, 
                                     coord_host, int(coord_port))
        
        elif msg_type == 'VOTE_RESPONSE':
            vote_id = message.get('vote_id')
            voter_id = message.get('voter_id') or sender_id
            vote = message.get('vote')
            self._handle_vote_response(vote_id, voter_id, vote)
        
        else:
            print(f"[{self.node_id}] Unknown message type: {msg_type}")
