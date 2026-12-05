// Command seed writes sample data to Kafka topics for testing and benchmarking.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"math/rand"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

type record struct {
	ID      string  `json:"id"`
	Event   string  `json:"event"`
	UserID  string  `json:"user_id"`
	OrderID string  `json:"order_id"`
	Amount  float64 `json:"amount"`
	Status  string  `json:"status"`
	Content string  `json:"content,omitempty"`
}

var statuses = []string{"CREATED", "PAID", "FAILED", "SHIPPED", "CANCELLED"}

const alphabet = "abcdefghijklmnopqrstuvwxyz "

// buildRecord returns a JSON record of at least size bytes. The padding is
// random so compression cannot shrink a benchmark topic to almost nothing.
func buildRecord(i, size int, rng *rand.Rand) []byte {
	rec := record{
		ID:      fmt.Sprintf("id-%010d", i),
		Event:   "order_created",
		UserID:  fmt.Sprintf("user_%d", rng.Intn(10000)),
		OrderID: fmt.Sprintf("order-%d", rng.Intn(1000000)),
		Amount:  float64(rng.Intn(50000)) / 100.0,
		Status:  statuses[rng.Intn(len(statuses))],
	}
	base, _ := json.Marshal(rec)
	if pad := size - len(base); pad > 0 {
		b := make([]byte, pad)
		for j := range b {
			b[j] = alphabet[rng.Intn(len(alphabet))]
		}
		rec.Content = string(b)
	}
	out, _ := json.Marshal(rec)
	return out
}

func main() {
	brokers := flag.String("brokers", "localhost:9092", "Kafka brokers")
	topics := flag.String("topics", "orders,payments,notifications", "comma-separated topics to seed")
	n := flag.Int("n", 1000, "records per topic")
	size := flag.Int("size", 1024, "approximate record size in bytes")
	partitions := flag.Int("partitions", 4, "partitions for newly created topics")
	flag.Parse()

	client, err := kgo.NewClient(kgo.SeedBrokers(strings.Split(*brokers, ",")...))
	if err != nil {
		log.Fatal(err)
	}
	defer client.Close()

	ctx := context.Background()
	adm := kadm.NewClient(client)
	if _, err := adm.CreateTopics(ctx, int32(*partitions), 1, nil, splitTopics(*topics)...); err != nil {
		fmt.Printf("create topics: %v\n", err)
	}

	rng := rand.New(rand.NewSource(time.Now().UnixNano()))
	for _, topic := range splitTopics(*topics) {
		var failed error
		done := make(chan error, 1)
		for i := 0; i < *n; i++ {
			client.Produce(ctx, &kgo.Record{Topic: topic, Value: buildRecord(i, *size, rng)},
				func(_ *kgo.Record, err error) {
					if err != nil {
						select {
						case done <- err:
						default:
						}
					}
				})
		}
		if err := client.Flush(ctx); err != nil {
			log.Fatalf("flush %s: %v", topic, err)
		}
		select {
		case failed = <-done:
			log.Fatalf("produce %s: %v", topic, failed)
		default:
		}
		fmt.Printf("seeded %d records to %s\n", *n, topic)
	}
	fmt.Println("done")
}

func splitTopics(s string) []string {
	var out []string
	for _, p := range strings.Split(s, ",") {
		p = strings.TrimSpace(p)
		if p != "" {
			out = append(out, p)
		}
	}
	return out
}
