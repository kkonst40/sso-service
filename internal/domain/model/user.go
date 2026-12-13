package model

import "uuid"

type User struct {
	ID           uuid.UUID
	Login        string
	PasswordHash string
	LoginVersion int64
}

type UserInfo struct {
	ID           uuid.UUID
	Login        string
	LoginVersion int64
}
