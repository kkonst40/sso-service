package handler

import (
	"errors"
	"net/http"

	errs "github.com/kkonst40/svc-sso/internal/domain/errors"
)

// mapError translates business errors into an HTTP status and client message.
func mapError(err error) (string, int) {
	if err == nil {
		return "", http.StatusOK
	}

	switch {
	case errors.Is(err, errs.ErrInvalidCredentials):
		return "Invalid login or password", http.StatusUnauthorized

	case errors.Is(err, errs.ErrInvalidLogin):
		return "Invalid login", http.StatusUnprocessableEntity

	case errors.Is(err, errs.ErrInvalidCurrentPwd):
		return "Invalid current password", http.StatusForbidden

	case errors.Is(err, errs.ErrInvalidPwd):
		return "Invalid password", http.StatusUnprocessableEntity

	case errors.Is(err, errs.ErrUserNotFound):
		return "User not found", http.StatusNotFound

	case errors.Is(err, errs.ErrLoginExists):
		return "Login already taken", http.StatusConflict

	case errors.Is(err, errs.ErrInvalidRefreshToken), errors.Is(err, errs.ErrTokenReuse):
		// The reuse case is mapped to the same message so a caller cannot
		// probe whether a stolen token was ever valid.
		return "Invalid refresh token", http.StatusUnauthorized

	case errors.Is(err, errs.ErrForbidden):
		return "User has no permission", http.StatusForbidden

	default:
		return "Internal server error", http.StatusInternalServerError
	}
}
