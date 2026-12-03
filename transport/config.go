package main

import (
	"bufio"
	"os"
	"strconv"
	"strings"
	"time"
)

const (
	kafkaTopic = "segments"
	kafkaGroup = "assembler"

	// N — период сборки сообщений из очереди
	assemblyInterval = 2 * time.Second
	// K — сколько циклов подряд без новых сегментов ждать, прежде чем отдать сообщение с ошибкой
	maxIdleCycles = 2

	httpTimeout = 5 * time.Second
)

type Config struct {
	Host           string
	Port           string
	AgentURL       string
	ApplicationURL string
	KafkaBrokers   []string
	// R — вероятность потери сегмента (вариант 3 → 3 %)
	LossProbability float64
}

func loadConfig() Config {
	loadDotEnv(".env")
	loss, err := strconv.ParseFloat(env("LOSS_PROBABILITY", "0.03"), 64)
	if err != nil {
		logger.Fatalf("LOSS_PROBABILITY должна быть числом: %v", err)
	}
	return Config{
		Host:            env("HOST", "0.0.0.0"),
		Port:            env("PORT", "8001"),
		AgentURL:        strings.TrimRight(env("AGENT_URL", "http://localhost:8002"), "/"),
		ApplicationURL:  strings.TrimRight(env("APPLICATION_URL", "http://localhost:3000"), "/"),
		KafkaBrokers:    strings.Split(env("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"), ","),
		LossProbability: loss,
	}
}

func env(key, fallback string) string {
	if value, ok := os.LookupEnv(key); ok && value != "" {
		return value
	}
	return fallback
}

// loadDotEnv читает переменные из файла .env; переменные окружения имеют приоритет.
func loadDotEnv(path string) {
	file, err := os.Open(path)
	if err != nil {
		return
	}
	defer file.Close()
	scanner := bufio.NewScanner(file)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		key, value, found := strings.Cut(line, "=")
		if !found {
			continue
		}
		key = strings.TrimSpace(key)
		value = strings.Trim(strings.TrimSpace(value), `"'`)
		if _, exists := os.LookupEnv(key); !exists {
			os.Setenv(key, value)
		}
	}
}
