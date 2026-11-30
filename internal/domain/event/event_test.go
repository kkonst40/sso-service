package event

import (
	"encoding/json"
	"strings"
	"testing"
	"uuid"

	"github.com/stretchr/testify/require"
)

func TestLoginUpdateRoundTrip(t *testing.T) {
	t.Parallel()

	userID := uuid.MustParse("0197c1a2-7d3f-7c4b-9a11-3f4f6c8a2b10")
	event, err := NewLoginUpdate(userID, "new_login")
	require.NoError(t, err)

	require.Equal(t, LoginUpdateMessageKey(userID), event.Key)
	require.Equal(t, CurrentSchemaVersion, event.SchemaVersion)

	data, err := event.MarshalBinary()
	require.NoError(t, err)

	var raw map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(data, &raw))
	require.NotEmpty(t, raw["payload"])
	require.Equal(t, byte('{'), raw["payload"][0])
	require.False(t, strings.HasPrefix(string(raw["payload"]), `"`), "payload was double-encoded: %s", raw["payload"])

	decoded, err := Decode(data)
	require.NoError(t, err)
	require.Equal(t, event.ID, decoded.ID)
	require.Equal(t, TypeLoginUpdate, decoded.Type)
	require.True(t, decoded.OccurredAt.Equal(event.OccurredAt))

	var payload LoginUpdatePayload
	require.NoError(t, decoded.PayloadAs(&payload))
	require.Equal(t, userID, payload.UserID)
	require.Equal(t, "new_login", payload.Login)
}

func TestSessionInvalidationRoundTrip(t *testing.T) {
	t.Parallel()

	sessionID := uuid.MustParse("0197c1a2-7d3f-7c4b-9a11-3f4f6c8a2b11")
	event, err := NewSessionInvalidation(sessionID, 30)
	require.NoError(t, err)

	data, err := event.MarshalBinary()
	require.NoError(t, err)

	decoded, err := Decode(data)
	require.NoError(t, err)

	var payload SessionInvalidationPayload
	require.NoError(t, decoded.PayloadAs(&payload))
	require.Equal(t, sessionID, payload.SessionID)
	require.Equal(t, 30, payload.TTLDays)
}

func TestDecodeErrors(t *testing.T) {
	t.Parallel()

	validID := uuid.MustParse("0197c1a2-7d3f-7c4b-9a11-3f4f6c8a2b10")
	validPayload := `{"user_id":"0197c1a2-7d3f-7c4b-9a11-3f4f6c8a2b10","login":"alice"}`

	tests := []struct {
		name   string
		input  string
		target error
	}{
		{
			name:   "malformed json",
			input:  `{"id":`,
			target: ErrMalformedEnvelope,
		},
		{
			name: "unsupported schema version",
			input: `{
				"id":"` + validID.String() + `",
				"type":"LOGIN_UPDATE",
				"schema_version":2,
				"occurred_at":"2026-11-30T12:00:00Z",
				"payload":` + validPayload + `
			}`,
			target: ErrUnsupportedSchemaVersion,
		},
		{
			name: "unsupported event type",
			input: `{
				"id":"` + validID.String() + `",
				"type":"SOMETHING_ELSE",
				"schema_version":1,
				"occurred_at":"2026-11-30T12:00:00Z",
				"payload":{"x":1}
			}`,
			target: ErrUnsupportedEventType,
		},
		{
			name: "invalid payload type",
			input: `{
				"id":"` + validID.String() + `",
				"type":"LOGIN_UPDATE",
				"schema_version":1,
				"occurred_at":"2026-11-30T12:00:00Z",
				"payload":{"user_id":"` + validID.String() + `","login":42}
			}`,
			target: ErrInvalidPayload,
		},
		{
			name: "payload is a base64 string",
			input: `{
				"id":"` + validID.String() + `",
				"type":"LOGIN_UPDATE",
				"schema_version":1,
				"occurred_at":"2026-11-30T12:00:00Z",
				"payload":"eyJ1c2VyX2lkIjoiYSIsImxvZ2luIjoiYiJ9"
			}`,
			target: ErrInvalidPayload,
		},
		{
			name: "empty payload",
			input: `{
				"id":"` + validID.String() + `",
				"type":"LOGIN_UPDATE",
				"schema_version":1,
				"occurred_at":"2026-11-30T12:00:00Z",
				"payload":null
			}`,
			target: ErrInvalidPayload,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			_, err := Decode([]byte(tt.input))
			require.ErrorIs(t, err, tt.target)
		})
	}
}

func TestNewEventValidation(t *testing.T) {
	t.Parallel()

	userID := uuid.New()
	sessionID := uuid.New()

	_, err := NewLoginUpdate(uuid.Nil(), "alice")
	require.ErrorIs(t, err, ErrInvalidPayload)

	_, err = NewLoginUpdate(userID, "  ")
	require.ErrorIs(t, err, ErrInvalidPayload)

	_, err = NewSessionInvalidation(uuid.Nil(), 30)
	require.ErrorIs(t, err, ErrInvalidPayload)

	_, err = NewSessionInvalidation(sessionID, 0)
	require.ErrorIs(t, err, ErrInvalidPayload)
}
