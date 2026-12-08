package model

// AuthTokens is the result of a login or a refresh: a short-lived access JWT
// plus the new opaque refresh token that the caller must hand back to the
// client.
type AuthTokens struct {
	AccessToken  string
	RefreshToken string
	// ExpiresIn is the access token lifetime in seconds.
	ExpiresIn int
}
