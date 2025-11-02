package main

import (
	"crypto/tls"
	"flag"
	"fmt"
	"log"
	"sync"
	"sync/atomic"
	"time"

	mqtt "github.com/eclipse/paho.mqtt.golang"
)

type Config struct {
	BrokerURL      string
	Username       string
	Password       string
	Topic          string
	NumClients     int
	MessagesPerSec int
	Duration       int
	MessageSize    int
	QoS            byte
	UseTLS         bool
}

type Stats struct {
	messagesSent   atomic.Int64
	messagesAcked  atomic.Int64
	messagesFailed atomic.Int64
	totalLatency   atomic.Int64
	startTime      time.Time
}

func main() {
	config := parseFlags()

	log.Printf("Starting MQTT Load Test")
	log.Printf("Broker: %s", config.BrokerURL)
	log.Printf("Topic: %s", config.Topic)
	log.Printf("Clients: %d", config.NumClients)
	log.Printf("Messages/sec: %d", config.MessagesPerSec)
	log.Printf("Duration: %d seconds", config.Duration)
	log.Printf("Message Size: %d bytes", config.MessageSize)
	log.Printf("QoS: %d", config.QoS)
	log.Println("---")

	stats := &Stats{
		startTime: time.Now(),
	}

	// Create message payload
	payload := generatePayload(config.MessageSize)

	// Start statistics reporter
	stopStats := make(chan bool)
	go reportStats(stats, stopStats)

	// Create and start clients
	var wg sync.WaitGroup
	stopChan := make(chan bool)

	messagesPerClient := config.MessagesPerSec / config.NumClients
	if messagesPerClient == 0 {
		messagesPerClient = 1
	}

	for i := 0; i < config.NumClients; i++ {
		wg.Add(1)
		go func(clientID int) {
			defer wg.Done()
			runClient(clientID, config, payload, messagesPerClient, stats, stopChan)
		}(i)
	}

	// Run for specified duration
	time.Sleep(time.Duration(config.Duration) * time.Second)
	close(stopChan)

	// Wait for all clients to finish
	wg.Wait()
	stopStats <- true

	// Print final statistics
	printFinalStats(stats)
}

func parseFlags() *Config {
	config := &Config{}

	flag.Usage = func() {
		fmt.Fprintf(flag.CommandLine.Output(), "Usage: %s [OPTIONS]\n\n", "bridgewormloadtest")
		fmt.Println("MQTT Load Testing Tool - Test MQTT to NATS bridge performance")
		fmt.Println("\nOptions:")
		fmt.Println("\n topic=test/load\t\t\tMQTT topic to publish to")
		fmt.Println(" clients=10\t\t\tNumber of concurrent clients")
		fmt.Println(" rate=100\t\t\tTotal messages per second across all clients")
		fmt.Println(" duration=60\t\t\tTest duration in seconds")
		fmt.Println(" size=100\t\t\tMessage payload size in bytes")
		flag.PrintDefaults()
		fmt.Println("\nExamples:")
		fmt.Println("  ./mqtt-load-test -broker tcp://localhost:1883 -clients 10 -rate 100")
		fmt.Println("  ./mqtt-load-test -broker ssl://mqtt.example.com:8883 -tls -username user -password pass")
	}

	flag.StringVar(&config.BrokerURL, "broker", "tcp://localhost:1883", "MQTT broker URL (e.g., tcp://localhost:1883)")
	flag.StringVar(&config.Username, "username", "", "MQTT username")
	flag.StringVar(&config.Password, "password", "", "MQTT password")
	flag.StringVar(&config.Topic, "topic", "test/load", "MQTT topic to publish to")
	flag.IntVar(&config.NumClients, "clients", 10, "Number of concurrent clients")
	flag.IntVar(&config.MessagesPerSec, "rate", 100, "Total messages per second across all clients")
	flag.IntVar(&config.Duration, "duration", 60, "Test duration in seconds")
	flag.IntVar(&config.MessageSize, "size", 100, "Message payload size in bytes")
	flag.BoolVar(&config.UseTLS, "tls", false, "Use TLS connection")

	qos := flag.Int("qos", 0, "QoS level (0, 1, or 2)")

	flag.Parse()

	config.QoS = byte(*qos)
	if config.QoS > 2 {
		config.QoS = 2
	}

	return config
}

func generatePayload(size int) []byte {
	if size < 20 {
		size = 20
	}
	payload := make([]byte, size)
	template := []byte("LOAD_TEST_MESSAGE_")
	for i := 0; i < size; i++ {
		payload[i] = template[i%len(template)]
	}
	return payload
}

func runClient(clientID int, config *Config, payload []byte, messagesPerSec int, stats *Stats, stopChan chan bool) {
	opts := mqtt.NewClientOptions()
	opts.AddBroker(config.BrokerURL)
	opts.SetClientID(fmt.Sprintf("loadtest-client-%d", clientID))

	if config.Username != "" {
		opts.SetUsername(config.Username)
		opts.SetPassword(config.Password)
	}

	if config.UseTLS {
		tlsConfig := &tls.Config{
			InsecureSkipVerify: true,
		}
		opts.SetTLSConfig(tlsConfig)
	}

	opts.SetAutoReconnect(true)
	opts.SetConnectRetry(true)
	opts.SetConnectRetryInterval(1 * time.Second)

	opts.SetConnectionLostHandler(func(client mqtt.Client, err error) {
		log.Printf("Client %d: Connection lost: %v", clientID, err)
	})

	client := mqtt.NewClient(opts)

	if token := client.Connect(); token.Wait() && token.Error() != nil {
		log.Printf("Client %d: Failed to connect: %v", clientID, token.Error())
		return
	}

	log.Printf("Client %d: Connected", clientID)
	defer client.Disconnect(250)

	// Calculate interval between messages
	interval := time.Second / time.Duration(messagesPerSec)
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	messageNum := 0
	for {
		select {
		case <-stopChan:
			return
		case <-ticker.C:
			messageNum++
			// Add timestamp and message number to payload for tracking
			msg := fmt.Sprintf("%s|client:%d|msg:%d|ts:%d",
				string(payload), clientID, messageNum, time.Now().UnixNano())

			sendStart := time.Now()
			token := client.Publish(config.Topic, config.QoS, false, msg)

			// Wait for publish to complete (for QoS > 0)
			if config.QoS > 0 {
				if token.Wait() && token.Error() != nil {
					stats.messagesFailed.Add(1)
					if messageNum%100 == 0 {
						log.Printf("Client %d: Publish error: %v", clientID, token.Error())
					}
					continue
				}
			}

			stats.messagesSent.Add(1)
			stats.messagesAcked.Add(1)

			latency := time.Since(sendStart).Microseconds()
			stats.totalLatency.Add(latency)
		}
	}
}

func reportStats(stats *Stats, stop chan bool) {
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()

	lastSent := int64(0)
	lastTime := stats.startTime

	for {
		select {
		case <-stop:
			return
		case <-ticker.C:
			currentSent := stats.messagesSent.Load()
			currentAcked := stats.messagesAcked.Load()
			currentFailed := stats.messagesFailed.Load()
			currentLatency := stats.totalLatency.Load()

			now := time.Now()
			duration := now.Sub(lastTime).Seconds()
			rate := float64(currentSent-lastSent) / duration

			avgLatency := int64(0)
			if currentAcked > 0 {
				avgLatency = currentLatency / currentAcked
			}

			log.Printf("Stats: Sent=%d, Acked=%d, Failed=%d, Rate=%.0f msg/s, Avg Latency=%d µs",
				currentSent, currentAcked, currentFailed, rate, avgLatency)

			lastSent = currentSent
			lastTime = now
		}
	}
}

func printFinalStats(stats *Stats) {
	totalDuration := time.Since(stats.startTime).Seconds()
	sent := stats.messagesSent.Load()
	acked := stats.messagesAcked.Load()
	failed := stats.messagesFailed.Load()
	totalLatency := stats.totalLatency.Load()

	avgRate := float64(sent) / totalDuration
	avgLatency := int64(0)
	if acked > 0 {
		avgLatency = totalLatency / acked
	}

	log.Println("===== Final Statistics =====")
	log.Printf("Total Duration: %.2f seconds", totalDuration)
	log.Printf("Messages Sent: %d", sent)
	log.Printf("Messages Acked: %d", acked)
	log.Printf("Messages Failed: %d", failed)
	log.Printf("Average Rate: %.2f msg/s", avgRate)
	log.Printf("Average Latency: %d µs (%.2f ms)", avgLatency, float64(avgLatency)/1000.0)
	log.Printf("Success Rate: %.2f%%", float64(acked)/float64(sent)*100)
}
