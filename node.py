import sys
import grpc
from concurrent import futures
import threading
import time
import hashlib
import json

import kvstore_pb2
import kvstore_pb2_grpc

# --- CẤU HÌNH ---
NODES = {
    0: 'localhost:50050',
    1: 'localhost:50051',
    2: 'localhost:50052'
}

# --- LOGIC UTILS ---
def get_node_id_for_key(key):
    hash_val = int(hashlib.md5(key.encode()).hexdigest(), 16)
    return hash_val % 3

class NodeService(kvstore_pb2_grpc.KeyValueStoreServicer):
    def __init__(self, node_id):
        self.node_id = node_id
        self.store = {} 
        self.peers_status = {k: True for k in NODES} # Giả định ban đầu mọi người đều sống
        print(f"✅ Node {node_id} đang chạy tại {NODES[node_id]}...")

    # --- 1. CORE LOGIC (PUT/GET) ---
    def Put(self, request, context):
        key = request.key
        value = request.value
        target_node = get_node_id_for_key(key)

        # Nếu là key của mình
        if target_node == self.node_id:
            print(f"[PUT-PRIMARY] Lưu key '{key}'")
            self.store[key] = value
            self.replicate_to_next_node(key, value)
            return kvstore_pb2.PutResponse(success=True, message=f"Saved on Node {self.node_id}")

        # Nếu không phải của mình -> Forward
        else:
            return self.forward_put_request(target_node, key, value)

    def Get(self, request, context):
        key = request.key
        target = get_node_id_for_key(key)
        backup = (target + 1) % 3

        # 1. Tìm trong kho (Ưu tiên số 1) - Phục vụ cả Primary lẫn Backup data
        if key in self.store:
            return kvstore_pb2.GetResponse(
                value=self.store[key],
                found=True,
                node_id=str(self.node_id)
        )
        
        # 2. Nếu không có, forward sang Primary
        if self.node_id != target:
            try:
                with grpc.insecure_channel(NODES[target]) as channel:
                    stub = kvstore_pb2_grpc.KeyValueStoreStub(channel)
                    return stub.Get(request, timeout=1)
            except:
                    pass
                    
        # 3. Hỏi backup
        try:
            with grpc.insecure_channel(NODES[backup]) as channel:
                stub = kvstore_pb2_grpc.KeyValueStoreStub(channel)
                return stub.Get(request, timeout=1)
        except:
                    pass
                    
        # 4. Không có
        return kvstore_pb2.GetResponse(found=False)
    def Delete(self, request, context):
        key = request.key
        target_node = get_node_id_for_key(key)

        if target_node != self.node_id:
            try:
                with grpc.insecure_channel(NODES[target_node]) as channel:
                    stub = kvstore_pb2_grpc.KeyValueStoreStub(channel)
                    return stub.Delete(request)
            except:
                return kvstore_pb2.StatusResponse(
                     success=False,
                     message="Primary node unreachable"
                )
        # Nếu tôi là primary → xóa dữ liệu
        if key in self.store:
            del self.store[key]


            backup_node = (self.node_id + 1) % 3
            try:
                with grpc.insecure_channel(NODES[backup_node]) as channel:
                    stub = kvstore_pb2_grpc.KeyValueStoreStub(channel)
                    stub.Delete(request)
            except:
                pass
            return kvstore_pb2.StatusResponse(
                 success=True,
                 message="Key deleted"
            )
        return kvstore_pb2.StatusResponse(
            success=False,
            message="Key not found"
        
    )
                 


   

    # --- 2. INTERNAL API (REPLICATION & RECOVERY) ---
    
    def Replicate(self, request, context):
        """Nhận backup từ node khác"""
        print(f"[REPLICATE] Đã backup key '{request.key}'")
        self.store[request.key] = request.value
        return kvstore_pb2.PutResponse(success=True, message="Replicated")

    def Ping(self, request, context):
        """Chỉ để trả lời là tôi còn sống"""
        return kvstore_pb2.Empty()

    def RequestSnapshot(self, request, context):
        """Node khác xin dữ liệu phục hồi"""
        requester_id = request.node_id
        print(f"[RECOVERY] Node {requester_id} đang xin dữ liệu phục hồi...")
        
        # Logic: Trả về những key mà Node {requester_id} lẽ ra phải giữ
        # 1. Key thuộc về requester (Primary của nó) -> Mà tôi đang giữ backup
        # 2. Key thuộc về tôi (Primary của tôi) -> Mà nó phải giữ backup
        
        data_to_send = {}
        for k, v in self.store.items():
            owner = get_node_id_for_key(k)
            
            # Case 1: Trả lại hàng chính chủ cho nó
            if owner == requester_id:
                data_to_send[k] = v
            
            # Case 2: Gửi lại bản backup cho nó giữ hộ (vì nó là next của tôi)
            # Next của tôi: (self.node_id + 1) % 3. Nếu requester là next của tôi
            if requester_id == (self.node_id + 1) % 3 and owner == self.node_id:
                 data_to_send[k] = v
                 
        print(f" -> Gửi {len(data_to_send)} keys cho Node {requester_id}")
        return kvstore_pb2.SnapshotResponse(data=data_to_send)

    # --- 3. OUTGOING CALLS ---
    def replicate_to_next_node(self, key, value):
        next_node = (self.node_id + 1) % 3
        try:
            with grpc.insecure_channel(NODES[next_node]) as channel:
                stub = kvstore_pb2_grpc.KeyValueStoreStub(channel)
                stub.Replicate(kvstore_pb2.PutRequest(key=key, value=value))
        except:
            print(f"⚠️ Node {next_node} chết, không thể backup!")

    def forward_put_request(self, target_node, key, value):
        try:
            with grpc.insecure_channel(NODES[target_node]) as channel:
                stub = kvstore_pb2_grpc.KeyValueStoreStub(channel)
                return stub.Put(kvstore_pb2.PutRequest(key=key, value=value))
        except:
            # FAILOVER: Nếu Primary chết, thử gửi cho Backup của nó (Node kế tiếp của target)
            backup_node = (target_node + 1) % 3
            print(f"⚠️ Node {target_node} chết! Thử gửi cho Backup (Node {backup_node})...")
            try:
                with grpc.insecure_channel(NODES[backup_node]) as channel:
                    stub = kvstore_pb2_grpc.KeyValueStoreStub(channel)
                    # Gửi Replicate coi như ép ghi vào backup
                    stub.Replicate(kvstore_pb2.PutRequest(key=key, value=value)) 
                    return kvstore_pb2.PutResponse(success=True, message=f"Saved on Backup Node {backup_node} (Primary DEAD)")
            except:
                return kvstore_pb2.PutResponse(success=False, message="System Failure: Both Primary and Backup DEAD")

    def forward_get_request(self, target_node, key):
        try:
            with grpc.insecure_channel(NODES[target_node]) as channel:
                stub = kvstore_pb2_grpc.KeyValueStoreStub(channel)
                return stub.Get(kvstore_pb2.GetRequest(key=key))
        except:
             # FAILOVER READ: Nếu Primary chết, thử hỏi Backup
            backup_node = (target_node + 1) % 3
            print(f"⚠️ Node {target_node} chết! Đọc từ Backup (Node {backup_node})...")
            try:
                with grpc.insecure_channel(NODES[backup_node]) as channel:
                    stub = kvstore_pb2_grpc.KeyValueStoreStub(channel)
                    return stub.Get(kvstore_pb2.GetRequest(key=key))
            except:
                return kvstore_pb2.GetResponse(found=False)

# --- BACKGROUND TASKS ---

def heartbeat_process(node_service):
    """Gửi Ping định kỳ"""
    while True:
        time.sleep(5) # 5 giây ping 1 lần
        for nid, addr in NODES.items():
            if nid == node_service.node_id: continue
            try:
                with grpc.insecure_channel(addr) as channel:
                    stub = kvstore_pb2_grpc.KeyValueStoreStub(channel)
                    stub.Ping(kvstore_pb2.Empty(), timeout=1)
                    # print(f"Heartbeat to {nid}: OK") 
            except:
                print(f"❌ Heartbeat to {nid}: FAILED")

def recovery_process(node_service):
    """Khi khởi động, đi xin lại dữ liệu từ hàng xóm"""
    print("🔄 Đang bắt đầu quá trình phục hồi dữ liệu (Recovery)...")
    time.sleep(2) # Chờ service start hẳn
    
    # Hỏi tất cả các node khác
    for nid, addr in NODES.items():
        if nid == node_service.node_id: continue
        try:
            print(f" -> Xin dữ liệu từ Node {nid}...")
            with grpc.insecure_channel(addr) as channel:
                stub = kvstore_pb2_grpc.KeyValueStoreStub(channel)
                resp = stub.RequestSnapshot(kvstore_pb2.SnapshotRequest(node_id=node_service.node_id))
                
                # Nạp dữ liệu vào kho
                for k, v in resp.data.items():
                    node_service.store[k] = v
                print(f"    ✅ Đã khôi phục {len(resp.data)} keys từ Node {nid}")
        except:
            print(f"    ⚠️ Không kết nối được Node {nid} để xin dữ liệu")
    
    print("🏁 Phục hồi hoàn tất! Kho hiện tại:", node_service.store)

def serve(node_id):
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=10))
    service = NodeService(node_id)
    kvstore_pb2_grpc.add_KeyValueStoreServicer_to_server(service, server)
    
    port = NODES[node_id].split(':')[-1]
    server.add_insecure_port(f'[::]:{port}')
    server.start()
    
    # Chạy các luồng phụ
    threading.Thread(target=heartbeat_process, args=(service,), daemon=True).start()
    threading.Thread(target=recovery_process, args=(service,), daemon=True).start() # Chạy 1 lần rồi thôi
    
    try:
        server.wait_for_termination()
    except KeyboardInterrupt:
        server.stop(0)

if __name__ == '__main__':
    if len(sys.argv) != 2:
        print("Usage: python node.py <node_id>")
        sys.exit(1)
    serve(int(sys.argv[1]))