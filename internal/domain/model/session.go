package model

import "uuid"

type Session struct {
	ID       uuid.UUID
	UserID   uuid.UUID
	DeviceID uuid.UUID
}
