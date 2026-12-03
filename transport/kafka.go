package main

import (
	"context"
	"errors"
	"net"
	"strconv"
	"time"

	"github.com/segmentio/kafka-go"
)

// ensureTopic создаёт топик сегментов, если его ещё нет.
// Kafka в контейнере может стартовать дольше сервиса, поэтому подключение повторяется.
func ensureTopic(brokers []string) error {
	var err error
	for attempt := 1; attempt <= 10; attempt++ {
		if err = createTopic(brokers[0]); err == nil {
			return nil
		}
		logger.Printf("WARNING Kafka недоступна (%v), повтор через 3 с", err)
		time.Sleep(3 * time.Second)
	}
	return err
}

func createTopic(broker string) error {
	conn, err := kafka.Dial("tcp", broker)
	if err != nil {
		return err
	}
	defer conn.Close()

	partitions, err := conn.ReadPartitions(kafkaTopic)
	if err == nil && len(partitions) > 0 {
		return nil
	}

	controller, err := conn.Controller()
	if err != nil {
		return err
	}
	controllerConn, err := kafka.Dial("tcp", net.JoinHostPort(controller.Host, strconv.Itoa(controller.Port)))
	if err != nil {
		return err
	}
	defer controllerConn.Close()

	err = controllerConn.CreateTopics(kafka.TopicConfig{Topic: kafkaTopic, NumPartitions: 1, ReplicationFactor: 1})
	if errors.Is(err, kafka.TopicAlreadyExists) {
		return nil
	}
	if err == nil {
		logger.Printf("INFO Создан топик %s", kafkaTopic)
	}
	return err
}

func newProducer(brokers []string) *kafka.Writer {
	return &kafka.Writer{
		Addr:         kafka.TCP(brokers...),
		Topic:        kafkaTopic,
		Balancer:     &kafka.Hash{},
		RequiredAcks: kafka.RequireAll,
		// каждый сегмент записывается сразу, без накопления пачки
		BatchSize:    1,
		BatchTimeout: time.Millisecond,
	}
}

func newConsumer(brokers []string) *kafka.Reader {
	return kafka.NewReader(kafka.ReaderConfig{
		Brokers:        brokers,
		Topic:          kafkaTopic,
		GroupID:        kafkaGroup,
		StartOffset:    kafka.FirstOffset,
		MaxWait:        100 * time.Millisecond,
		CommitInterval: time.Second,
	})
}

// consume читает сегменты из Kafka и складывает их в канал, откуда их забирает сборщик.
func consume(ctx context.Context, reader *kafka.Reader, out chan<- []byte) {
	for {
		record, err := reader.ReadMessage(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			logger.Printf("WARNING Ошибка чтения из Kafka: %v", err)
			time.Sleep(time.Second)
			continue
		}
		out <- record.Value
	}
}
