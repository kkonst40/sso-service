package handler

import (
	"context"
	"encoding/json"
	"log"
	"net/http"
	"time"
	"uuid"

	"github.com/kkonst40/svc-sso/internal/api/dto"
	"github.com/kkonst40/svc-sso/internal/config"
	errs "github.com/kkonst40/svc-sso/internal/domain/errors"
	"github.com/kkonst40/svc-sso/internal/domain/model"
	"github.com/kkonst40/svc-sso/internal/service/auth"
)

type UserHandler struct {
	userService UserService
	cfg         *config.Config
}

type UserService interface {
	Create(ctx context.Context, login string, password string) error
	Delete(ctx context.Context, ID uuid.UUID, requesterID uuid.UUID) error
	Exist(ctx context.Context, IDs []uuid.UUID) ([]uuid.UUID, error)
	GetIDsByLogins(ctx context.Context, userLogins []string) ([]model.UserInfo, error)
	GetLoginsByIDs(ctx context.Context, userIDs []uuid.UUID) ([]model.UserInfo, error)
	Login(ctx context.Context, login string, password string, deviceID uuid.UUID) (*model.AuthTokens, error)
	Refresh(ctx context.Context, refreshToken string) (*model.AuthTokens, error)
	Logout(ctx context.Context, ID uuid.UUID, deviceID uuid.UUID) error
	LogoutAll(ctx context.Context, ID uuid.UUID) error
	UpdateLogin(ctx context.Context, ID uuid.UUID, newLogin, currentPassword string) error
	UpdatePassword(ctx context.Context, ID uuid.UUID, currentPwd, newPwd string) error
}

func New(userService UserService, cfg *config.Config) *UserHandler {
	return &UserHandler{
		userService: userService,
		cfg:         cfg,
	}
}

func (h *UserHandler) Me(w http.ResponseWriter, r *http.Request) {
	w.WriteHeader(http.StatusOK)
}

func (h *UserHandler) Login(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()

	var req dto.LRUUser
	err := json.NewDecoder(r.Body).Decode(&req)
	if err != nil {
		log.Println(err)
		http.Error(w, "Invalid request body", http.StatusBadRequest)
		return
	}

	deviceID, err := uuid.Parse(r.Header.Get("X-Device-Id"))
	if err != nil {
		log.Println(err)
		http.Error(w, "Invalid X-Device-Id header value", http.StatusBadRequest)
		return
	}

	tokens, err := h.userService.Login(ctx, req.Login, req.Password, deviceID)
	if err != nil {
		log.Println(err)
		errMsg, errCode := errs.MapError(err)
		http.Error(w, errMsg, errCode)
		return
	}

	h.setRefreshCookie(w, tokens.RefreshToken)
	writeJSON(w, http.StatusOK, dto.AuthResponse{
		AccessToken: tokens.AccessToken,
		ExpiresIn:   tokens.ExpiresIn,
	})
}

// Refresh exchanges the refresh token from the HttpOnly cookie for a new
// access token. The refresh token is rotated and re-issued as a new cookie.
func (h *UserHandler) Refresh(w http.ResponseWriter, r *http.Request) {
	cookie, err := r.Cookie(h.cfg.Refresh.CookieName)
	if err != nil || cookie.Value == "" {
		http.Error(w, "Invalid refresh token", http.StatusUnauthorized)
		return
	}

	tokens, err := h.userService.Refresh(r.Context(), cookie.Value)
	if err != nil {
		log.Println(err)
		errMsg, errCode := errs.MapError(err)
		http.Error(w, errMsg, errCode)
		return
	}

	h.setRefreshCookie(w, tokens.RefreshToken)
	writeJSON(w, http.StatusOK, dto.AuthResponse{
		AccessToken: tokens.AccessToken,
		ExpiresIn:   tokens.ExpiresIn,
	})
}

func (h *UserHandler) Logout(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	requesterID := auth.GetUserID(ctx)

	deviceID, err := uuid.Parse(r.Header.Get("X-Device-Id"))
	if err != nil {
		if err := h.userService.LogoutAll(ctx, requesterID); err != nil {
			log.Println(err)
		}
	} else {
		if err := h.userService.Logout(ctx, requesterID, deviceID); err != nil {
			log.Println(err)
		}
	}

	h.clearRefreshCookie(w)
	w.WriteHeader(http.StatusNoContent)
}

func (h *UserHandler) setRefreshCookie(w http.ResponseWriter, refreshToken string) {
	http.SetCookie(w, &http.Cookie{
		Name:     h.cfg.Refresh.CookieName,
		Value:    refreshToken,
		Path:     h.cfg.Refresh.CookiePath,
		HttpOnly: true,
		Secure:   false, // false только для localhost без https
		SameSite: http.SameSiteLaxMode,
		Expires:  time.Now().Add(h.cfg.Refresh.TTL()),
	})
}

func (h *UserHandler) clearRefreshCookie(w http.ResponseWriter) {
	http.SetCookie(w, &http.Cookie{
		Name:     h.cfg.Refresh.CookieName,
		Value:    "",
		Path:     h.cfg.Refresh.CookiePath,
		HttpOnly: true,
		Secure:   false, // false только для localhost без https
		SameSite: http.SameSiteLaxMode,
		MaxAge:   -1,
	})
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)

	if err := json.NewEncoder(w).Encode(v); err != nil {
		log.Println(err)
	}
}

func (h *UserHandler) Create(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()

	var req dto.LRUUser
	err := json.NewDecoder(r.Body).Decode(&req)
	if err != nil {
		log.Println(err)
		http.Error(w, "Invalid request body", http.StatusBadRequest)
		return
	}

	err = h.userService.Create(ctx, req.Login, req.Password)
	if err != nil {
		log.Println(err)
		errMsg, errCode := errs.MapError(err)
		http.Error(w, errMsg, errCode)
		return
	}

	w.WriteHeader(http.StatusNoContent)
}

func (h *UserHandler) UpdateLogin(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	requesterID := auth.GetUserID(ctx)

	var req dto.LRUUser
	err := json.NewDecoder(r.Body).Decode(&req)
	if err != nil {
		log.Println(err)
		http.Error(w, "Invalid request body", http.StatusBadRequest)
		return
	}

	err = h.userService.UpdateLogin(ctx, requesterID, req.Login, req.Password)
	if err != nil {
		log.Println(err)
		errMsg, errCode := errs.MapError(err)
		http.Error(w, errMsg, errCode)
		return
	}

	w.WriteHeader(http.StatusNoContent)
}

func (h *UserHandler) UpdatePassword(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	requesterID := auth.GetUserID(ctx)

	var req dto.UpdatePasswordRequest
	err := json.NewDecoder(r.Body).Decode(&req)
	if err != nil {
		log.Println(err)
		http.Error(w, "Invalid request body", http.StatusBadRequest)
		return
	}

	err = h.userService.UpdatePassword(r.Context(), requesterID, req.CurrentPassword, req.NewPassword)
	if err != nil {
		log.Println(err)
		errMsg, errCode := errs.MapError(err)
		http.Error(w, errMsg, errCode)
		return
	}

	w.WriteHeader(http.StatusNoContent)
}

func (h *UserHandler) Delete(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	requesterID := auth.GetUserID(ctx)

	idStr := r.PathValue("id")
	ID, err := uuid.Parse(idStr)
	if err != nil {
		log.Println(err)
		http.Error(w, "Invalid request parameter 'id'", http.StatusBadRequest)
	}

	err = h.userService.Delete(r.Context(), ID, requesterID)
	if err != nil {
		log.Println(err)
		errMsg, errCode := errs.MapError(err)
		http.Error(w, errMsg, errCode)
		return
	}

	w.WriteHeader(http.StatusNoContent)
}
