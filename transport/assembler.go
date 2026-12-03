package main

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"io"
	"net/http"
	"time"
	"unicode/utf8"
)

type pendingMessage struct {
	sender, sendTime       string
	segmentCount           int
	reviewText, targetTone string
	parts                  map[int][]byte
	error                  bool
	idleCycles             int
}

func (p *pendingMessage) toMessage(isError bool, payload string) Message {
	return Message{
		Sender:     p.sender,
		SendTime:   p.sendTime,
		Error:      isError,
		Payload:    payload,
		ReviewText: p.reviewText,
		TargetTone: p.targetTone,
	}
}

// Assembler раз в N секунд забирает накопленные сегменты и собирает из них сообщения.
type Assembler struct {
	segments       <-chan []byte
	http           *http.Client
	applicationURL string
	pending        map[string]*pendingMessage
}

func newAssembler(segments <-chan []byte, client *http.Client, applicationURL string) *Assembler {
	return &Assembler{segments: segments, http: client, applicationURL: applicationURL, pending: map[string]*pendingMessage{}}
}

func (a *Assembler) run(ctx context.Context) {
	ticker := time.NewTicker(assemblyInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			a.cycle()
		}
	}
}

func (a *Assembler) cycle() {
	// забираем все сегменты, накопившиеся с прошлого цикла
	updated := map[string]bool{}
drain:
	for {
		select {
		case value := <-a.segments:
			if key, ok := a.addSegment(value); ok {
				updated[key] = true
			}
		default:
			break drain
		}
	}

	var ready []Message
	for key, pending := range a.pending {
		if message, done := a.check(pending, updated[key]); done {
			delete(a.pending, key)
			ready = append(ready, message)
		}
	}
	for _, message := range ready {
		a.deliver(message)
	}
}

func (a *Assembler) addSegment(value []byte) (string, bool) {
	var segment Segment
	if err := json.Unmarshal(value, &segment); err != nil {
		logger.Printf("WARNING Некорректный сегмент в очереди: %v", err)
		return "", false
	}
	key := segment.key()
	pending, ok := a.pending[key]
	if !ok {
		pending = &pendingMessage{
			sender:       segment.Sender,
			sendTime:     segment.SendTime,
			segmentCount: segment.SegmentCount,
			reviewText:   segment.ReviewText,
			targetTone:   segment.TargetTone,
			parts:        map[int][]byte{},
		}
		a.pending[key] = pending
	}
	if segment.Error {
		pending.error = true
	} else {
		data, _ := base64.StdEncoding.DecodeString(segment.Payload)
		pending.parts[segment.SegmentNumber] = data
	}
	return key, true
}

// check возвращает готовое сообщение и true или false, если нужно ждать дальше.
func (a *Assembler) check(p *pendingMessage, updated bool) (Message, bool) {
	if p.error {
		logger.Printf("INFO Ошибка генерации на агентном уровне: %s %s", p.sender, p.sendTime)
		return p.toMessage(true, ""), true
	}

	if len(p.parts) == p.segmentCount {
		// граница сегмента может разрезать символ, поэтому сначала склеиваем байты, затем декодируем текст
		var data []byte
		for n := 1; n <= p.segmentCount; n++ {
			data = append(data, p.parts[n]...)
		}
		if !utf8.Valid(data) {
			logger.Printf("WARNING Не удалось декодировать сообщение %s %s", p.sender, p.sendTime)
			return p.toMessage(true, ""), true
		}
		logger.Printf("INFO Сообщение собрано: %s %s, сегментов %d", p.sender, p.sendTime, p.segmentCount)
		return p.toMessage(false, string(data)), true
	}

	if updated {
		p.idleCycles = 0
		return Message{}, false
	}

	p.idleCycles++
	if p.idleCycles < maxIdleCycles {
		return Message{}, false
	}

	logger.Printf("INFO Сообщение неполное: %s %s, получено %d из %d сегментов",
		p.sender, p.sendTime, len(p.parts), p.segmentCount)
	return p.toMessage(true, ""), true
}

func (a *Assembler) deliver(message Message) {
	body, _ := json.Marshal(message)
	response, err := a.http.Post(a.applicationURL+"/api/v1/receive", "application/json", bytes.NewReader(body))
	if err != nil {
		logger.Printf("WARNING Прикладной уровень недоступен: %v", err)
		return
	}
	defer response.Body.Close()
	text, _ := io.ReadAll(response.Body)
	switch {
	case response.StatusCode == http.StatusNotFound:
		logger.Printf("INFO Пользователь %s не подключён, сообщение отброшено", message.Sender)
	case response.StatusCode >= 400:
		logger.Printf("WARNING Прикладной уровень ответил %d: %s", response.StatusCode, text)
	default:
		logger.Printf("INFO Сообщение %s доставлено на прикладной уровень", message.SendTime)
	}
}
