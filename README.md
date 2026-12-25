# Automated Root Cause Analysis Platform

### Using Nagios Core, SNMP Traps and Apache Kafka

An automated Root Cause Analysis (RCA) platform that identifies the
actual cause of network and server failures by correlating alarms from
Nagios Core and SNMP traps using Apache Kafka and Python.

The platform reduces alarm noise by identifying root causes and
suppressing dependent alarms, helping network administrators
troubleshoot problems faster.

------------------------------------------------------------------------

## Project Overview

In traditional network monitoring, a single network failure can generate
multiple alarms across connected devices and services. Identifying the
actual cause manually takes time.

This project solves that problem through automated alarm collection,
event correlation, topology-based analysis and root cause
identification.

## System Architecture

``` text
Network Devices / Servers
          |
     +----+----+
     |         |
   Nagios    SNMP Traps
     |         |
 Event       Trap
 Handler    Handler
     |         |
     +----+----+
          |
     Apache Kafka
      raw-alarms
          |
     Python RCA Engine
          |
  Alarm Correlation
  Burst Grouping
  Flap Detection
  Dependency Suppression
          |
     +----+----+
     |         |
  Kafka     incidents.jsonl
 root-causes     |
     |           |
     +-----+-----+
           |
      Web Dashboard
         (Flask)
       Port 5000
```

## Key Features

-   **Automated Alarm Collection:** Collects network alarms from Nagios
    Core and SNMP traps.
-   **Kafka Integration:** Uses Apache Kafka to stream and process
    alarms.
-   **Root Cause Identification:** Identifies the actual source of
    network and server failures.
-   **Alarm Suppression:** Suppresses dependent alarms using network
    topology and service dependencies.
-   **Flapping Detection:** Identifies repeatedly changing service
    states.
-   **Burst Grouping:** Groups related alarms into a common event burst.
-   **Web Dashboard:** Displays root causes, suppressed alarms,
    confidence values and incident details.
-   **Performance Metrics:** Measures alarm reduction and root cause
    identification time.

## Technologies Used

  Technology              Purpose
  ----------------------- -------------------------
  Ubuntu Server           Operating system
  Nagios Core 4.4.6       Network monitoring
  SNMP / Net-SNMP 5.9.5   Network trap collection
  Apache Kafka 3.9.0      Event streaming
  Python 3.14             RCA engine and handlers
  Flask                   Web dashboard
  OpenJDK 17              Kafka runtime
  Apache HTTP Server      Nagios web interface

## Project Structure

``` text
Automated-Root-Cause-Analysis-Platform/
│
├── config/
│   ├── nagios/
│   │   └── rca.cfg
│   ├── snmp/
│   └── topology.json
│
├── src/
│   ├── nagios_event_handler.py
│   ├── snmp_trap_handler.py
│   ├── rca_engine.py
│   ├── dashboard.py
│   ├── simulate_alarms.py
│   └── metrics.py
│
├── setup.sh
├── README.md
└── .gitignore
```

*Note: Adjust the structure if your actual repository uses different
folder names.*

## Installation and Setup

### 1. Clone the Repository

``` bash
git clone https://github.com/Ragul-ox/Automated-Root-Cause-Analysis-Platform.git
```

### 2. Navigate to the Project

``` bash
cd Automated-Root-Cause-Analysis-Platform
```

### 3. Install and Configure

Run the installation script on the Ubuntu RCA server:

``` bash
sudo ./setup.sh
```

### 4. Configure Monitored Hosts

Install SNMP on monitored hosts:

``` bash
sudo apt install -y snmpd
```

Configure the SNMP settings and set the RCA server IP address as the
trap destination.

Restart the SNMP service:

``` bash
sudo systemctl restart snmpd
```

### 5. Configure Network Topology

Update the IP addresses, hostnames and parent relationships in:

-   `config/nagios/rca.cfg`
-   `config/topology.json`

Ensure that hostnames match exactly across the configuration files.

## Testing

### Test 1: Offline Testing

Run the alarm simulator without Kafka or Nagios:

``` bash
python3 src/simulate_alarms.py --scenario all --stdout | RCA_LOG= python3 src/rca_engine.py --stdin --topology config/topology.json
```

### Test 2: Simulated Alarm Testing

Monitor the RCA engine:

``` bash
journalctl -u rca-engine -f
```

Generate simulated alarms:

``` bash
/opt/rca/simulate_alarms.py --scenario parent_down
```

View root cause messages:

``` bash
/opt/kafka/bin/kafka-console-consumer.sh --topic root-causes --from-beginning --bootstrap-server localhost:9092
```

### Test 3: SNMP Trap Testing

Generate a test SNMP trap:

``` bash
snmptrap -v2c -c public localhost '' 1.3.6.1.6.3.1.1.5.3 ifIndex i 2
```

### Test 4: Dashboard

Open the dashboard in your browser:

``` text
http://<RCA-SERVER-IP>:5000
```

## Testing Results

The platform was evaluated using real Nagios alarms, SNMP traps, service
failures and simulated network fault scenarios.

  Performance Metric                Result
  ------------------------- --------------
  Total Raw Alarms                      57
  Incidents Reported                     5
  Alarm Reduction                    91.2%
  Average RCA Time            30.9 seconds
  Average Confidence                  0.70
  Maximum Alarm Reduction            97.6%

**Key Result:** In the core switch failure scenario, 41 raw alarms were
reduced to a single root cause incident, achieving a 97.6% reduction in
alarm volume.

## Limitations

-   Network topology and dependencies are configured manually.
-   Real network hardware was not used for the evaluation.
-   Some testing scenarios rely on simulated alarms.
-   Confidence values are heuristic and not statistically calibrated.
-   Overlapping unrelated failures can be grouped into the same alarm
    burst.

## Future Enhancements

-   Automatic network topology discovery using LLDP or CDP.
-   Machine-learning-based alarm correlation.
-   Automatic fault remediation.
-   Email and chat notifications for critical incidents.
-   Testing with real network equipment and a longer period of real
    alarm data.

## Author

-   **GitHub Username:** [@Ragul-ox](https://github.com/Ragul-ox)
-   **GitHub Repository:** [Automated Root Cause Analysis
    Platform](https://github.com/Ragul-ox/Automated-Root-Cause-Analysis-Platform)

------------------------------------------------------------------------

## License

This project is developed for academic and educational purposes.
