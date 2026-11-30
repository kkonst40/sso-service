// Package event contains the SSO-side representation of the user-events
// Kafka contract. The descriptive contract lives in docs/user-events.md.
package event

import (
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"
	"uuid"
)

const (
	// TopicUserEvents is the Kafka topic carrying all user lifecycle events.
	TopicUserEvents = "user-events"

	// CurrentSchemaVersion is the version of the envelope and payloads
	// described by docs/user-events.md.
	CurrentSchemaVersion = 1
)

// Type identifies the payload shape and the meaning of an event.
type Type string

const (
	// TypeLoginUpdate is emitted after a user's login is changed.
	TypeLoginUpdate Type = "LOGIN_UPDATE"

	// TypeSessionInvalidation is emitted after one or more sessions are revoked.
	TypeSessionInvalidation Type = "SESSION_INVALIDATION"
)

var (
	ErrMalformedEnvelope        = errors.New("malformed event envelope")
	ErrUnsupportedEventType     = errors.New("unsupported event type")
	ErrUnsupportedSchemaVersion = errors.New("unsupported event schema version")
	ErrInvalidPayload           = errors.New("invalid event payload")
)

// Envelope is the common part of every event published to Kafka.
type Envelope struct {
	ID            uuid.UUID       `json:"id"`
	Type          Type            `json:"type"`
	SchemaVersion int             `json:"schema_version"`
	OccurredAt    time.Time       `json:"occurred_at"`
	Payload       json.RawMessage `json:"payload"`

	// Key is the Kafka message key. It is excluded from the wire format.
	Key string `json:"-"`
}

// LoginUpdatePayload is the payload of a TypeLoginUpdate event.
type LoginUpdatePayload struct {
	UserID uuid.UUID `json:"user_id"`
	Login  string    `json:"login"`
}

// SessionInvalidationPayload is the payload of a TypeSessionInvalidation
// event. TTLDays matches the maximum possible lifetime of an issued JWT.
type SessionInvalidationPayload struct {
	SessionID uuid.UUID `json:"session_id"`
	TTLDays   int       `json:"ttl_days"`
}

// LoginUpdateMessageKey returns the Kafka key for a login update event.
func LoginUpdateMessageKey(userID uuid.UUID) string {
	return "user_" + userID.String()
}

// SessionInvalidationMessageKey returns the Kafka key for a session
// invalidation event.
func SessionInvalidationMessageKey(sessionID uuid.UUID) string {
	return "session_" + sessionID.String()
}

// NewLoginUpdate builds a TypeLoginUpdate event.
func NewLoginUpdate(userID uuid.UUID, login string) (Envelope, error) {
	if userID == uuid.Nil() {
		return Envelope{}, fmt.Errorf("%w: user_id is empty", ErrInvalidPayload)
	}
	if strings.TrimSpace(login) == "" {
		return Envelope{}, fmt.Errorf("%w: login is empty", ErrInvalidPayload)
	}

	return newEnvelope(TypeLoginUpdate, LoginUpdateMessageKey(userID), LoginUpdatePayload{
		UserID: userID,
		Login:  login,
	})
}

// NewSessionInvalidation builds a TypeSessionInvalidation event.
func NewSessionInvalidation(sessionID uuid.UUID, ttlDays int) (Envelope, error) {
	if sessionID == uuid.Nil() {
		return Envelope{}, fmt.Errorf("%w: session_id is empty", ErrInvalidPayload)
	}
	if ttlDays <= 0 {
		return Envelope{}, fmt.Errorf("%w: ttl_days must be positive", ErrInvalidPayload)
	}

	return newEnvelope(
		TypeSessionInvalidation,
		SessionInvalidationMessageKey(sessionID),
		SessionInvalidationPayload{
			SessionID: sessionID,
			TTLDays:   ttlDays,
		},
	)
}

func newEnvelope(eventType Type, key string, payload any) (Envelope, error) {
	id := uuid.NewV7()

	rawPayload, err := json.Marshal(payload)
	if err != nil {
		return Envelope{}, fmt.Errorf("marshal %s payload: %w", eventType, err)
	}

	return Envelope{
		ID:            id,
		Type:          eventType,
		SchemaVersion: CurrentSchemaVersion,
		OccurredAt:    time.Now().UTC(),
		Payload:       rawPayload,
		Key:           key,
	}, nil
}

// Validate checks that the envelope matches the contract and that its payload
// is valid for the declared event type.
func (e Envelope) Validate() error {
	switch {
	case e.ID == uuid.Nil():
		return fmt.Errorf("%w: id is empty", ErrMalformedEnvelope)
	case e.Type == "":
		return fmt.Errorf("%w: type is empty", ErrMalformedEnvelope)
	case e.SchemaVersion == 0:
		return fmt.Errorf("%w: schema_version is empty", ErrMalformedEnvelope)
	case e.OccurredAt.IsZero():
		return fmt.Errorf("%w: occurred_at is empty", ErrMalformedEnvelope)
	case len(e.Payload) == 0:
		return fmt.Errorf("%w: payload is empty", ErrInvalidPayload)
	case !json.Valid(e.Payload):
		return fmt.Errorf("%w: payload is not valid JSON", ErrInvalidPayload)
	}

	if e.SchemaVersion != CurrentSchemaVersion {
		return fmt.Errorf(
			"%w: got %d, want %d",
			ErrUnsupportedSchemaVersion,
			e.SchemaVersion,
			CurrentSchemaVersion,
		)
	}

	switch e.Type {
	case TypeLoginUpdate:
		var payload LoginUpdatePayload
		if err := e.PayloadAs(&payload); err != nil {
			return err
		}
		if payload.UserID == uuid.Nil() {
			return fmt.Errorf("%w: user_id is empty", ErrInvalidPayload)
		}
		if strings.TrimSpace(payload.Login) == "" {
			return fmt.Errorf("%w: login is empty", ErrInvalidPayload)
		}

	case TypeSessionInvalidation:
		var payload SessionInvalidationPayload
		if err := e.PayloadAs(&payload); err != nil {
			return err
		}
		if payload.SessionID == uuid.Nil() {
			return fmt.Errorf("%w: session_id is empty", ErrInvalidPayload)
		}
		if payload.TTLDays <= 0 {
			return fmt.Errorf("%w: ttl_days must be positive", ErrInvalidPayload)
		}

	default:
		return fmt.Errorf("%w: %q", ErrUnsupportedEventType, e.Type)
	}

	return nil
}

// PayloadAs decodes the raw payload into dst.
func (e Envelope) PayloadAs(dst any) error {
	if len(e.Payload) == 0 {
		return fmt.Errorf("%w: payload is empty", ErrInvalidPayload)
	}

	if err := json.Unmarshal(e.Payload, dst); err != nil {
		return fmt.Errorf("%w: %w", ErrInvalidPayload, err)
	}

	return nil
}

// MarshalBinary validates the event and returns its JSON wire representation.
func (e Envelope) MarshalBinary() ([]byte, error) {
	if err := e.Validate(); err != nil {
		return nil, err
	}

	data, err := json.Marshal(e)
	if err != nil {
		return nil, fmt.Errorf("marshal event envelope: %w", err)
	}

	return data, nil
}

// Decode parses and validates an event received from Kafka.
func Decode(data []byte) (Envelope, error) {
	var envelope Envelope
	if err := json.Unmarshal(data, &envelope); err != nil {
		return Envelope{}, fmt.Errorf("%w: %w", ErrMalformedEnvelope, err)
	}

	if err := envelope.Validate(); err != nil {
		return Envelope{}, err
	}

	return envelope, nil
}
