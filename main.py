import socket
import csv
import time
import threading
from pathlib import Path
from datetime import datetime

# =========================================================
# Socket 服务端配置
# =========================================================
HOST = "localhost"        # 监听地址（Flink Socket Source 连接的地址）
PORT = 9999               # 监听端口（需与 Flink socketTextStream 一致）

# CSV 数据目录（每个 CSV 文件代表一个道路）
DATA_DIR = Path("F:/Data/BigData/traffic_data")

# 控制发送速率：每条数据发送间隔（秒）
# 用于模拟实时交通流数据
SEND_INTERVAL = 1


# =========================================================
# 工具函数：时间格式转换
# =========================================================
def to_timestamp(ts_str: str) -> int:
    """
    将 CSV 中的时间字符串转换为毫秒级时间戳

    示例：
    2014-02-13T11:30:00 -> 1392291000000

    :param ts_str: ISO 格式时间字符串
    :return: 毫秒级时间戳（int）
    """
    return int(datetime.fromisoformat(ts_str).timestamp() * 1000)


# =========================================================
# 单个 CSV 文件发送函数
# =========================================================
def send_csv(conn: socket.socket, csv_file: Path):
    """
    读取单个 CSV 文件，并将数据逐行发送到 Flink

    ⚠️ 注意：
    - 所有 CSV 共享同一个 Socket 连接 conn
    - 每个 CSV 使用一个独立线程
    - 通过 sleep 模拟实时流式数据

    :param conn: 已建立的 Socket 连接（server.accept() 返回）
    :param csv_file: 当前要发送的 CSV 文件路径
    """
    print(f"[START] {csv_file.name}")

    # 打开 CSV 文件
    with open(csv_file, "r", encoding="utf-8") as f:
        # 使用 DictReader，按列名读取
        reader = csv.DictReader(f)

        for row in reader:
            # 构造 Flink 可解析的数据格式：
            # roadId,carCount,speed,timestamp
            msg = (
                f"{row['extID']},"
                f"{row['vehicleCount']},"
                f"{row['avgSpeed']},"
                f"{to_timestamp(row['TIMESTAMP'])}"
            )

            # 发送数据（以换行符结尾，Flink 按行读取）
            conn.sendall((msg + "\n").encode("utf-8"))

            # 控制发送频率，模拟实时数据流
            time.sleep(SEND_INTERVAL)

    print(f"[END] {csv_file.name}")


# =========================================================
# 主函数
# =========================================================
def main():
    """
    程序入口：
    1. 启动 Socket Server，等待 Flink 连接
    2. Flink 连接成功后，同时读取多个 CSV 文件
    3. 使用多线程将数据发送到 Flink
    """

    # =====================================================
    # 1️⃣ 创建 Socket Server（作为数据发送端）
    # =====================================================
    server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)

    # 绑定地址和端口
    server.bind((HOST, PORT))

    # 监听连接（只允许一个 Flink 客户端连接）
    server.listen(1)

    print("Waiting for Flink connection...")

    # 阻塞等待 Flink 的 socketTextStream 连接
    conn, addr = server.accept()
    print(f"Flink connected from {addr}")

    # =====================================================
    # 2️⃣ 多 CSV 文件并发发送
    # =====================================================
    threads = []

    # 遍历数据目录下的所有 CSV 文件
    for csv_file in DATA_DIR.glob("*.csv"):
        # 每个 CSV 文件启动一个线程
        t = threading.Thread(
            target=send_csv,
            args=(conn, csv_file),
            daemon=True   # 主线程退出时自动结束子线程
        )
        t.start()
        threads.append(t)

    # 等待所有 CSV 文件发送完成
    for t in threads:
        t.join()

    # =====================================================
    # 3️⃣ 资源释放
    # =====================================================
    conn.close()
    server.close()

    print("All CSV sent.")


# =========================================================
# 程序入口
# =========================================================
if __name__ == "__main__":
    main()
