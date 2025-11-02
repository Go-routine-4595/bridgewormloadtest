# MQTT Load Test Tool

A Go-based load testing tool for MQTT brokers, designed to test MQTT-to-NATS bridge microservices.

## Features

- Multiple concurrent MQTT clients
- Configurable message rate and size
- Support for QoS levels 0, 1, and 2
- Real-time statistics reporting
- TLS support
- Authentication support
- Automatic reconnection handling

## Installation

```bash
# Initialize the module
go mod download

# Build the binary
go build -o mqtt-load-test mqtt_load_test.go
```

## Usage

### Basic Usage

```bash
# Run with default settings (10 clients, 100 msg/s, 60 seconds)
./mqtt-load-test

# Connect to a specific broker
./mqtt-load-test -broker tcp://mqtt.example.com:1883

# Specify topic
./mqtt-load-test -topic myservice/test
```

### Advanced Options

```bash
# High load test: 100 clients, 10000 messages/sec, 5 minutes
./mqtt-load-test \
  -broker tcp://localhost:1883 \
  -clients 100 \
  -rate 10000 \
  -duration 300 \
  -topic test/load \
  -size 500 \
  -qos 1

# With authentication
./mqtt-load-test \
  -broker tcp://mqtt.example.com:1883 \
  -username myuser \
  -password mypassword \
  -topic test/bridge

# Using TLS
./mqtt-load-test \
  -broker ssl://mqtt.example.com:8883 \
  -tls \
  -username myuser \
  -password mypassword
```

## Command Line Options

| Flag | Default | Description |
|------|---------|-------------|
| `-broker` | `tcp://localhost:1883` | MQTT broker URL |
| `-username` | `""` | MQTT username (optional) |
| `-password` | `""` | MQTT password (optional) |
| `-topic` | `test/load` | MQTT topic to publish to |
| `-clients` | `10` | Number of concurrent clients |
| `-rate` | `100` | Total messages per second (distributed across all clients) |
| `-duration` | `60` | Test duration in seconds |
| `-size` | `100` | Message payload size in bytes |
| `-qos` | `0` | QoS level (0, 1, or 2) |
| `-tls` | `false` | Use TLS connection |

## Example Scenarios

### 1. Light Load Test
Test basic connectivity with low load:
```bash
./mqtt-load-test -clients 5 -rate 50 -duration 30
```

### 2. Medium Load Test
Typical production load:
```bash
./mqtt-load-test -clients 50 -rate 1000 -duration 120 -qos 1
```

### 3. Stress Test
High load to find bottlenecks:
```bash
./mqtt-load-test -clients 200 -rate 10000 -duration 300 -qos 0
```

### 4. Large Message Test
Test with larger payloads:
```bash
./mqtt-load-test -clients 20 -rate 100 -size 10000 -duration 60
```

## Output

The tool provides real-time statistics every 5 seconds:
- **Sent**: Total messages sent
- **Acked**: Messages acknowledged by broker
- **Failed**: Failed messages
- **Rate**: Current messages per second
- **Avg Latency**: Average publish latency

Final statistics are displayed at the end of the test.

## Message Format

Each message includes:
- Configurable payload (filled with repeating pattern)
- Client ID
- Message number
- Timestamp (nanoseconds)

Example: `LOAD_TEST_MESSAGE_...|client:5|msg:123|ts:1234567890123456789`

## Monitoring Your Bridge

While running the load test, monitor your MQTT-to-NATS bridge for:
1. **Message throughput**: Check if all messages are forwarded
2. **Latency**: Measure end-to-end delay
3. **Error rates**: Watch for dropped messages
4. **Resource usage**: CPU, memory, network on the bridge
5. **NATS metrics**: Verify messages arrive at NATS broker

## Tips

1. **Start small**: Begin with low rates and gradually increase
2. **Match QoS**: Use appropriate QoS level for your use case
3. **Monitor resources**: Watch CPU/memory on both brokers and bridge
4. **Network considerations**: Consider network bandwidth limits
5. **Gradual ramp-up**: Increase clients incrementally to find limits

## Troubleshooting

- **Connection failures**: Verify broker URL and credentials
- **Low throughput**: Increase `-clients` or check network/broker limits
- **High latency**: May indicate broker/bridge saturation
- **Message loss**: Check QoS level and broker capacity# bridgewormloadtest
