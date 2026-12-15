#!/usr/bin/env bash
# Usage:  sudo ./setup.sh        (Ubuntu 22.04 / 24.04, run from the project folder)
set -euo pipefail
[ "$EUID" -eq 0 ] || { echo "Run with sudo"; exit 1; }
RUN_USER="${SUDO_USER:-root}"
KAFKA_VERSION="${KAFKA_VERSION:-3.9.0}"
SRC="$(cd "$(dirname "$0")" && pwd)"

echo "[1/7] Installing packages"
apt-get update
apt-get install -y openjdk-17-jre-headless python3-venv python3-pip curl \
    snmp snmpd snmptrapd apache2 nagios4 monitoring-plugins

echo "[2/7] Installing Kafka ${KAFKA_VERSION} (KRaft mode, no Zookeeper)"
if [ ! -d /opt/kafka ]; then
  curl -fsSL "https://archive.apache.org/dist/kafka/${KAFKA_VERSION}/kafka_2.13-${KAFKA_VERSION}.tgz" -o /tmp/kafka.tgz
  mkdir -p /opt/kafka /var/lib/kafka-logs
  tar -xzf /tmp/kafka.tgz -C /opt/kafka --strip-components=1
  sed -i 's|^log.dirs=.*|log.dirs=/var/lib/kafka-logs|' /opt/kafka/config/kraft/server.properties
  chown -R "$RUN_USER" /opt/kafka /var/lib/kafka-logs
  CID=$(/opt/kafka/bin/kafka-storage.sh random-uuid)
  sudo -u "$RUN_USER" /opt/kafka/bin/kafka-storage.sh format -t "$CID" -c /opt/kafka/config/kraft/server.properties
fi

echo "[3/7] Installing RCA code"
mkdir -p /opt/rca /etc/rca /var/log/rca
python3 -m venv /opt/rca/venv
/opt/rca/venv/bin/pip install -q -r "$SRC/requirements.txt"
install -m 755 "$SRC"/src/*.py /opt/rca/
install -m 644 "$SRC/config/topology.json" /etc/rca/topology.json
chown "$RUN_USER" /var/log/rca

echo "[4/7] Nagios configuration"
install -m 644 "$SRC/config/nagios/rca.cfg" /etc/nagios4/conf.d/rca.cfg
nagios4 -v /etc/nagios4/nagios.cfg || { echo "Nagios config check failed - fix /etc/nagios4/conf.d/rca.cfg"; exit 1; }
systemctl enable apache2 nagios4
systemctl restart apache2 nagios4

echo "[5/7] SNMP trap receiver"
install -m 644 "$SRC/config/snmp/snmptrapd.conf" /etc/snmp/snmptrapd.conf
if grep -q '^TRAPDRUN' /etc/default/snmptrapd 2>/dev/null; then
  sed -i 's/^TRAPDRUN=.*/TRAPDRUN=yes/' /etc/default/snmptrapd
else
  echo 'TRAPDRUN=yes' >> /etc/default/snmptrapd
fi
systemctl enable snmptrapd
systemctl restart snmptrapd

echo "[6/7] systemd services"
cat >/etc/systemd/system/kafka.service <<UNIT
[Unit]
Description=Apache Kafka (KRaft)
After=network.target
[Service]
User=${RUN_USER}
Environment="KAFKA_HEAP_OPTS=-Xms512m -Xmx512m"
ExecStart=/opt/kafka/bin/kafka-server-start.sh /opt/kafka/config/kraft/server.properties
Restart=on-failure
[Install]
WantedBy=multi-user.target
UNIT
cat >/etc/systemd/system/rca-engine.service <<UNIT
[Unit]
Description=RCA engine
After=kafka.service
[Service]
User=${RUN_USER}
ExecStart=/opt/rca/venv/bin/python /opt/rca/rca_engine.py
Restart=always
RestartSec=5
[Install]
WantedBy=multi-user.target
UNIT
cat >/etc/systemd/system/rca-dashboard.service <<UNIT
[Unit]
Description=RCA dashboard
After=kafka.service
[Service]
User=${RUN_USER}
ExecStart=/opt/rca/venv/bin/python /opt/rca/dashboard.py
Restart=always
RestartSec=5
[Install]
WantedBy=multi-user.target
UNIT
systemctl daemon-reload
systemctl enable --now kafka
echo "Waiting for Kafka..."; sleep 20

echo "[7/7] Kafka topics + services"
for t in raw-alarms root-causes; do
  /opt/kafka/bin/kafka-topics.sh --create --if-not-exists --topic "$t" --bootstrap-server localhost:9092
done
systemctl enable --now rca-engine rca-dashboard

echo
echo "DONE.  Nagios UI: http://localhost/nagios4   Dashboard: http://localhost:5000"
echo "Next: configure snmpd on monitored hosts (config/snmp/snmpd.conf.example), then run the tests in README.md"
