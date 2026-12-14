package errors

import "errors"

var (
	ErrInvalidCredentials  = errors.New("invalid credentials")
	ErrInvalidCurrentPwd   = errors.New("invalid current password")
	ErrInvalidPwd          = errors.New("invalid password")
	ErrInvalidLogin        = errors.New("invalid login")
	ErrDatabase            = errors.New("internal db error")
	ErrUserNotFound        = errors.New("user not found")
	ErrLoginExists         = errors.New("user already exists")
	ErrSessionExists       = errors.New("session already exists")
	ErrInvalidRefreshToken = errors.New("invalid refresh token")
	ErrTokenReuse          = errors.New("refresh token reuse detected")
	ErrForbidden           = errors.New("no permission")
	ErrGenerating          = errors.New("generating error")
)
