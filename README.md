# Automated Root Cause Analysis Platform (Nagios + SNMP + Kafka, Ubuntu)

## Data flow
Nagios checks / SNMP traps  ->  event handler & trap handler  ->  Kafka `raw-alarms`
-> `rca_engine.py` (dedup, flap detection, topology + dependency suppression)
-> Kafka `root-causes` + `/var/log/rca/incidents.jsonl` -> dashboard (port 5000)

## Install (on the RCA server VM)
    sudo ./setup.sh
Optional Nagios web login (depends on release; see /etc/nagios4/apache2.conf):
    sudo htdigest -c /etc/nagios4/htdigest.users Nagios4 nagiosadmin

## Monitored hosts
    sudo apt install -y snmpd
    # copy config/snmp/snmpd.conf.example -> /etc/snmp/snmpd.conf (set trap2sink to the RCA server IP)
    sudo systemctl restart snmpd

## Edit before use
- IPs/host names in `config/nagios/rca.cfg` and `config/topology.json` (names must match exactly)

## Test 1 - offline (no Kafka/Nagios needed)
    python3 src/simulate_alarms.py --scenario all --stdout | RCA_LOG= python3 src/rca_engine.py --stdin --topology config/topology.json

## Test 2 - real pipeline with simulated alarms
    journalctl -u rca-engine -f &
    /opt/rca/simulate_alarms.py --scenario parent_down
    /opt/kafka/bin/kafka-console-consumer.sh --topic root-causes --from-beginning --bootstrap-server localhost:9092

## Test 3 - real SNMP trap
    snmptrap -v2c -c public localhost '' 1.3.6.1.6.3.1.1.5.3 ifIndex i 2
    # from a monitored host: snmptrap -v2c -c public <RCA-IP> '' 1.3.6.1.6.3.1.1.5.3 ifIndex i 2
    /opt/kafka/bin/kafka-console-consumer.sh --topic raw-alarms --from-beginning --bootstrap-server localhost:9092

## Test 4 - real Nagios failure
    sudo systemctl stop snmpd          # or stop apache2/ssh/mysql on a monitored VM, or power it off
    # wait ~2-3 min for HARD state -> check incidents on the dashboard

## Report metrics
    /opt/rca/metrics.py /var/log/rca/incidents.jsonl

## Troubleshooting
- Nagios config error: `sudo nagios4 -v /etc/nagios4/nagios.cfg`
- Event handler not firing: check `event_handler_enabled=1` in /etc/nagios4/nagios.cfg; see /var/log/nagios4/nagios.log
- Kafka unreachable from handlers: failed messages are saved in /var/tmp/rca-unsent.jsonl
- Traps not arriving: `systemctl status snmptrapd`, UDP 162 open, community string matches
