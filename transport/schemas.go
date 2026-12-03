package main

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"time"
	"unicode/utf8"
)

var tones = map[string]bool{"positive": true, "negative": true, "neutral": true}

// ReviewRequest — отзыв от прикладного уровня.
type ReviewRequest struct {
	Sender     string `json:"sender"`
	SendTime   string `json:"send_time"`
	Payload    string `json:"payload"`
	ReviewText string `json:"review_text"`
	TargetTone string `json:"target_tone"`
}

// Segment — сегмент ответа от агентного уровня.
type Segment struct {
	Sender        string `json:"sender"`
	SendTime      string `json:"send_time"`
	SegmentCount  int    `json:"segment_count"`
	SegmentNumber int    `json:"segment_number"`
	Error         bool   `json:"error"`
	Payload       string `json:"payload"`
	ReviewText    string `json:"review_text"`
	TargetTone    string `json:"target_tone"`
}

// Message — собранное сообщение для прикладного уровня.
type Message struct {
	Sender     string `json:"sender"`
	SendTime   string `json:"send_time"`
	Error      bool   `json:"error"`
	Payload    string `json:"payload"`
	ReviewText string `json:"review_text"`
	TargetTone string `json:"target_tone"`
}

type Ack struct {
	Status string `json:"status"`
}

type validationError struct{ detail string }

func (e validationError) Error() string { return e.detail }

func fieldError(field, format string, args ...any) error {
	return validationError{fmt.Sprintf("Поле %s: %s", field, fmt.Sprintf(format, args...))}
}

// decodeBody разбирает JSON и проверяет, что все обязательные поля присутствуют.
func decodeBody(body []byte, target any, required []string) error {
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(body, &raw); err != nil {
		return validationError{"Тело запроса должно быть объектом JSON"}
	}
	for _, field := range required {
		if _, ok := raw[field]; !ok {
			return fieldError(field, "обязательное поле")
		}
	}
	if err := json.Unmarshal(body, target); err != nil {
		var typeErr *json.UnmarshalTypeError
		if errors.As(err, &typeErr) {
			return fieldError(typeErr.Field, "неверный тип значения")
		}
		return validationError{"Тело запроса должно быть объектом JSON"}
	}
	return nil
}

func checkSender(sender string) error {
	if n := utf8.RuneCountInString(sender); n < 1 || n > 64 {
		return fieldError("sender", "длина должна быть от 1 до 64 символов")
	}
	return nil
}

func checkSendTime(value string) error {
	layouts := []string{time.RFC3339Nano, "2006-01-02T15:04:05.999999999", "2006-01-02 15:04:05.999999999", "2006-01-02"}
	for _, layout := range layouts {
		if _, err := time.Parse(layout, value); err == nil {
			return nil
		}
	}
	return fieldError("send_time", "send_time должно быть датой и временем в формате ISO 8601")
}

func checkTone(tone string) error {
	if !tones[tone] {
		return fieldError("target_tone", "допустимые значения: positive, negative, neutral")
	}
	return nil
}

func parseReview(body []byte) (ReviewRequest, error) {
	var r ReviewRequest
	if err := decodeBody(body, &r, []string{"sender", "send_time", "payload", "review_text", "target_tone"}); err != nil {
		return r, err
	}
	if err := checkSender(r.Sender); err != nil {
		return r, err
	}
	if err := checkSendTime(r.SendTime); err != nil {
		return r, err
	}
	if utf8.RuneCountInString(r.ReviewText) > 10000 {
		return r, fieldError("review_text", "не более 10000 символов")
	}
	return r, checkTone(r.TargetTone)
}

func parseSegment(body []byte) (Segment, error) {
	var s Segment
	required := []string{"sender", "send_time", "segment_count", "segment_number", "error", "payload", "review_text", "target_tone"}
	if err := decodeBody(body, &s, required); err != nil {
		return s, err
	}
	if err := checkSender(s.Sender); err != nil {
		return s, err
	}
	if err := checkSendTime(s.SendTime); err != nil {
		return s, err
	}
	if s.SegmentCount < 1 {
		return s, fieldError("segment_count", "должно быть не меньше 1")
	}
	if s.SegmentNumber < 1 {
		return s, fieldError("segment_number", "должно быть не меньше 1")
	}
	if _, err := base64.StdEncoding.Strict().DecodeString(s.Payload); err != nil {
		return s, fieldError("payload", "payload должен быть строкой Base64")
	}
	if err := checkTone(s.TargetTone); err != nil {
		return s, err
	}
	if s.SegmentNumber > s.SegmentCount {
		return s, validationError{"segment_number больше segment_count"}
	}
	return s, nil
}

func (s Segment) key() string {
	return s.Sender + "|" + s.SendTime
}

func (s Segment) describe() string {
	return fmt.Sprintf("%s %s %d/%d", s.Sender, s.SendTime, s.SegmentNumber, s.SegmentCount)
}
