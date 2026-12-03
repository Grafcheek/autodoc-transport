// Транспортный уровень: приём отзыва от прикладного уровня и передача агенту,
// приём сегментов от агента с потерей R %, очередь Apache Kafka и сборка сообщений.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log"
	"math/rand/v2"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"

	"github.com/segmentio/kafka-go"
)

var logger = log.New(&timestampWriter{os.Stdout}, "", 0)

type server struct {
	cfg      Config
	http     *http.Client
	producer *kafka.Writer
}

func main() {
	cfg := loadConfig()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if err := ensureTopic(cfg.KafkaBrokers); err != nil {
		logger.Fatalf("ERROR Не удалось подключиться к Kafka: %v", err)
	}

	client := &http.Client{Timeout: httpTimeout}
	producer := newProducer(cfg.KafkaBrokers)
	defer producer.Close()
	consumer := newConsumer(cfg.KafkaBrokers)
	defer consumer.Close()

	segments := make(chan []byte, 10000)
	go consume(ctx, consumer, segments)
	go newAssembler(segments, client, cfg.ApplicationURL).run(ctx)

	s := &server{cfg: cfg, http: client, producer: producer}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /api/v1/send", s.send)
	mux.HandleFunc("POST /api/v1/segment", s.segment)
	registerDocs(mux, "Транспортный уровень")

	httpServer := &http.Server{Addr: net.JoinHostPort(cfg.Host, cfg.Port), Handler: mux}
	go func() {
		<-ctx.Done()
		httpServer.Shutdown(context.Background())
	}()

	logger.Printf("INFO Транспортный уровень запущен на http://%s, R = %.0f %%", httpServer.Addr, cfg.LossProbability*100)
	if err := httpServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		logger.Fatalf("ERROR %v", err)
	}
}

// send принимает отзыв от прикладного уровня и передаёт его на агентный уровень.
func (s *server) send(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(r.Body)
	review, err := parseReview(body)
	if err != nil {
		writeJSON(w, http.StatusUnprocessableEntity, map[string]string{"detail": err.Error()})
		return
	}

	data, _ := json.Marshal(review)
	response, err := s.http.Post(s.cfg.AgentURL+"/api/v1/process", "application/json", bytes.NewReader(data))
	if err != nil {
		logger.Printf("WARNING Агентный уровень недоступен: %v", err)
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"detail": "Агентный уровень недоступен"})
		return
	}
	defer response.Body.Close()
	answer, _ := io.ReadAll(response.Body)

	if response.StatusCode == http.StatusUnprocessableEntity {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusUnprocessableEntity)
		w.Write(answer)
		return
	}
	if response.StatusCode >= 400 {
		logger.Printf("WARNING Агентный уровень ответил %d", response.StatusCode)
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"detail": "Агентный уровень недоступен"})
		return
	}

	logger.Printf("INFO Отзыв от %s (%s) передан на агентный уровень", review.Sender, review.TargetTone)
	writeJSON(w, http.StatusAccepted, Ack{Status: "accepted"})
}

// segment принимает сегмент от агентного уровня: потеря с вероятностью R, иначе запись в Kafka.
func (s *server) segment(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(r.Body)
	segment, err := parseSegment(body)
	if err != nil {
		writeJSON(w, http.StatusUnprocessableEntity, map[string]string{"detail": err.Error()})
		return
	}

	if rand.Float64() < s.cfg.LossProbability {
		logger.Printf("INFO Сегмент потерян: %s", segment.describe())
		writeJSON(w, http.StatusAccepted, Ack{Status: "accepted"})
		return
	}

	value, _ := json.Marshal(segment)
	err = s.producer.WriteMessages(r.Context(), kafka.Message{Key: []byte(segment.key()), Value: value})
	if err != nil {
		logger.Printf("ERROR Не удалось записать сегмент в Kafka: %v", err)
		writeJSON(w, http.StatusInternalServerError, map[string]string{"detail": "Очередь сообщений недоступна"})
		return
	}
	logger.Printf("INFO Сегмент в очереди: %s", segment.describe())
	writeJSON(w, http.StatusAccepted, Ack{Status: "accepted"})
}

func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(value)
}

const specPath = "openapi/transport.yaml"
