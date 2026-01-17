import psutil
import time
import datetime
import socket
import uuid
import mysql.connector
from ping3 import ping

# ==============================
# CONFIGURATION MYSQL
# ==============================
DB_CONFIG = {
    "host": "localhost",
    "user": "root",
    "password": "",
    "database": "qos_ai_network"
}

# ==============================
# PARAMETRES RESEAU
# ==============================
PING_TARGET = "8.8.8.8"
COLLECTION_INTERVAL = 5  # secondes

# ==============================
# CONNEXION MYSQL ROBUSTE
# ==============================
def connect_db():
    while True:
        try:
            db = mysql.connector.connect(**DB_CONFIG)
            print(f"[{datetime.datetime.now()}] ✅ Connecté à MySQL", flush=True)
            return db
        except mysql.connector.Error as err:
            print(f"[{datetime.datetime.now()}] Erreur MySQL: {err}. Nouvelle tentative dans 5 secondes...", flush=True)
            time.sleep(5)

# ==============================
# METRIQUES SYSTEME
# ==============================
def collect_system_metrics():
    try:
        cpu_usage = psutil.cpu_percent(interval=1)
        ram_usage = psutil.virtual_memory().percent
        net_io = psutil.net_io_counters()
        return cpu_usage, ram_usage, net_io.bytes_sent, net_io.bytes_recv, net_io.packets_sent, net_io.packets_recv
    except Exception as e:
        print(f"[{datetime.datetime.now()}] Erreur collecte système: {e}", flush=True)
        return 0, 0, 0, 0, 0, 0

# ==============================
# METRIQUES RESEAU
# ==============================
def collect_network_metrics():
    try:
        latency = ping(PING_TARGET, timeout=1)
        latency_ms = latency * 1000 if latency is not None else None
        packet_loss = 0 if latency is not None else 100
        return latency_ms, packet_loss
    except Exception as e:
        print(f"[{datetime.datetime.now()}] Erreur collecte réseau: {e}", flush=True)
        return None, 100

# ==============================
# INSERTION DANS qos_metrics
# ==============================
def insert_qos_metrics(cursor, flow_id, link_id, latency, jitter, loss, throughput, queue_length, congestion):
    query = """
        INSERT INTO qos_metrics (
            flow_id,
            link_id,
            timestamp,
            latency_ms,
            jitter_ms,
            packet_loss_pct,
            throughput_mbps,
            queue_length,
            congestion_level
        ) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s)
    """
    timestamp = datetime.datetime.now()
    data = (flow_id, link_id, timestamp, latency, jitter, loss, throughput, queue_length, congestion)
    cursor.execute(query, data)

# ==============================
# INSERTION DANS network_hosts_metrics
# ==============================
def insert_host_metrics(cursor, host_name, ip_address, mac_address, interface_name,
                        bytes_sent, bytes_received, packets_sent, packets_recv):
    query = """
        INSERT INTO network_hosts_metrics (
            host_name,
            ip_address,
            mac_address,
            interface_name,
            bytes_sent,
            bytes_received,
            packets_sent,
            packets_received,
            timestamp
        ) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s)
    """
    timestamp = datetime.datetime.now()
    data = (host_name, ip_address, mac_address, interface_name,
            bytes_sent, bytes_received, packets_sent, packets_recv, timestamp)
    cursor.execute(query, data)

# ==============================
# UTILITAIRES HOST
# ==============================
def get_host_info():
    host_name = socket.gethostname()
    try:
        ip_address = socket.gethostbyname(host_name)
    except:
        ip_address = "127.0.0.1"
    mac_address = ':'.join(['{:02x}'.format((uuid.getnode() >> ele) & 0xff)
                            for ele in range(0,8*6,8)][::-1])
    interface_name = "local"  # simplifié
    return host_name, ip_address, mac_address, interface_name

# ==============================
# PROGRAMME PRINCIPAL
# ==============================
def main():
    db = connect_db()
    cursor = db.cursor()
    print(f"[{datetime.datetime.now()}] 📡 Surveillance continue démarrée... (Ctrl+C pour arrêter)", flush=True)

    host_name, ip_address, mac_address, interface_name = get_host_info()
    flow_id = 1  # selon ta table traffic_flows
    link_id = 1  # selon ta table links

    try:
        while True:
            # Collecte des métriques système
            cpu, ram, bytes_sent, bytes_recv, packets_sent, packets_recv = collect_system_metrics()
            latency, loss = collect_network_metrics()
            throughput = bytes_sent + bytes_recv  # simplifié, en octets
            jitter = 0  # simplifié
            queue_length = int(cpu)

            # Détermination congestion
            if latency is not None:
                if latency < 50:
                    congestion = "LOW"
                elif latency < 150:
                    congestion = "MEDIUM"
                else:
                    congestion = "HIGH"
            else:
                congestion = "UNKNOWN"

            # Insertion MySQL
            try:
                insert_qos_metrics(cursor, flow_id, link_id, latency, jitter, loss, throughput, queue_length, congestion)
                insert_host_metrics(cursor, host_name, ip_address, mac_address, interface_name,
                                    bytes_sent, bytes_recv, packets_sent, packets_recv)
                db.commit()
            except mysql.connector.Error as err:
                print(f"[{datetime.datetime.now()}] Erreur MySQL: {err}. Tentative de reconnexion...", flush=True)
                db = connect_db()
                cursor = db.cursor()

            # Affichage console
            timestamp = datetime.datetime.now()
            print(f"[{timestamp}] CPU={cpu}% | RAM={ram}% | Latence={latency} ms | PacketLoss={loss}% | Congestion={congestion} | Débit={throughput} octets", flush=True)

            time.sleep(COLLECTION_INTERVAL)

    except KeyboardInterrupt:
        print(f"\n[{datetime.datetime.now()}] 🛑 Surveillance arrêtée par l'utilisateur.", flush=True)
        db.close()

if __name__ == "__main__":
    main()
