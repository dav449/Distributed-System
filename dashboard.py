import streamlit as st
import grpc
import json
import random

# Import các file gRPC
import kvstore_pb2
import kvstore_pb2_grpc

# Cấu hình danh sách Node
NODES = {
    0: 'localhost:50050',
    1: 'localhost:50051',
    2: 'localhost:50052'
}

st.set_page_config(page_title="Distributed Cart", layout="wide")

st.title("🛒 Hệ Thống Giỏ Hàng Phân Tán (Tiki/Shopee)")
st.caption("Mô phỏng High Availability & Replication")

# --- SIDEBAR: TRẠNG THÁI HỆ THỐNG ---
st.sidebar.header("🔌 Kết nối Cluster")
selected_node_id = st.sidebar.selectbox("Giả lập Client kết nối vào Node:", [0, 1, 2])
st.sidebar.info(f"Client đang gửi request tới: Node {selected_node_id} ({NODES[selected_node_id]})")

# --- HÀM GỌI GRPC ---
def put_data(key, value):
    target = NODES[selected_node_id]
    try:
        with grpc.insecure_channel(target) as channel:
            stub = kvstore_pb2_grpc.KeyValueStoreStub(channel)
            # Gọi hàm Put
            response = stub.Put(kvstore_pb2.PutRequest(key=key, value=value))
            return response.success, response.message
    except grpc.RpcError as e:
        return False, f"Lỗi kết nối tới Node {selected_node_id}: {e.details()}"

def get_data(key):
    target = NODES[selected_node_id]
    try:
        with grpc.insecure_channel(target) as channel:
            stub = kvstore_pb2_grpc.KeyValueStoreStub(channel)
            # Gọi hàm Get
            response = stub.Get(kvstore_pb2.GetRequest(key=key))
            return response.found, response.value, response.node_id
    except grpc.RpcError as e:
        return False, f"Lỗi: {e.details()}", None
def delete_data(key):
    target = NODES[selected_node_id]
    try:
        with grpc.insecure_channel(target) as channel:
            stub = kvstore_pb2_grpc.KeyValueStoreStub(channel)
            response = stub.Delete(
                kvstore_pb2.GetRequest(key=key)
            )
            return response.success, response.message
    except grpc.RpcError as e:
        return False, f"Lỗi khi DELETE: {e.details()}"


# --- GIAO DIỆN CHÍNH ---

col1, col2 = st.columns(2)

# CỘT 1: THÊM VÀO GIỎ (PUT)
with col1:
    st.subheader("1. Thêm sản phẩm (PUT)")
    with st.form("cart_form"):
        user_id = st.text_input("Mã Khách Hàng (User ID)", value="user_123")
        
        # Tạo dữ liệu mẫu JSON cho đẹp
        sample_cart = {
            "items": [
                {"product": "iPhone 15 Pro", "qty": 1, "price": 30000000},
                {"product": "Ốp lưng MagSafe", "qty": 1, "price": 500000}
            ],
            "total": 30500000
        }
        cart_data = st.text_area("Dữ liệu Giỏ hàng (JSON)", value=json.dumps(sample_cart, indent=2, ensure_ascii=False), height=200)
        
        submitted = st.form_submit_button("💾 Lưu vào Giỏ hàng")
        
        if submitted:
            success, msg = put_data(user_id, cart_data)
            if success:
                st.success(f"✅ {msg}")
            else:
                st.error(f"❌ {msg}")

# CỘT 2: XEM GIỎ HÀNG (GET)
with col2:
    st.subheader("2. Kiểm tra Giỏ hàng (GET)")
    check_user_id = st.text_input("Nhập User ID để kiểm tra", value="user_123")
    
    if st.button("🔍 Tìm kiếm"):
        found, val, from_node = get_data(check_user_id)
        if found:
            st.success(f"Tìm thấy dữ liệu từ Node {from_node}!")
            st.json(json.loads(val)) # Hiển thị JSON đẹp
        else:
            st.warning("Không tìm thấy giỏ hàng của User này.")
    st.subheader("3. Xóa Giỏ hàng (DELETE)")

    delete_user_id = st.text_input(
        "Nhập User ID để xóa",
        value="user_123",
        key="delete_user_id"
    )

    if st.button("❌ Xóa giỏ hàng"):
        if delete_user_id.strip() == "":
            st.warning("Vui lòng nhập User ID cần xóa.")
        else:
            success, msg = delete_data(delete_user_id)
            if success:
                st.success(f"✅ {msg}")
            else:
                st.error(f"❌ {msg}")


st.divider()
st.markdown("""
### 💡 Hướng dẫn Demo:
1. **Lưu dữ liệu:** Nhấn nút 'Lưu' ở cột trái.
2. **Quan sát Terminal:** Xem Node nào nhận, Node nào được backup.
3. **Test Chịu lỗi:** Thử tắt Node đang giữ dữ liệu (Ctrl+C), sau đó nhấn 'Tìm kiếm' ở cột phải xem có lấy được dữ liệu từ Backup không.
""")