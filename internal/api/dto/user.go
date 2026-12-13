package dto

import "uuid"

type GetUser struct {
	ID    uuid.UUID `json:"id"`
	Login string    `json:"login"`
}

// Login, register, and update user DTO
type LRUUser struct {
	Login    string `json:"login"`
	Password string `json:"password"`
}

// UpdatePasswordRequest requires the current password to confirm the change.
type UpdatePasswordRequest struct {
	CurrentPassword string `json:"current_password"`
	NewPassword     string `json:"new_password"`
}

// AuthResponse is the body of a login or refresh response. The refresh token
// itself never appears here: it travels only in the HttpOnly cookie.
type AuthResponse struct {
	AccessToken string `json:"accessToken"`
	ExpiresIn   int    `json:"expiresIn"`
}
