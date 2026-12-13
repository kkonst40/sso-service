package user

import (
	"context"
	"errors"
	"fmt"
	"time"
	"uuid"

	errs "github.com/kkonst40/svc-sso/internal/domain/errors"
	"github.com/kkonst40/svc-sso/internal/domain/event"
	"github.com/kkonst40/svc-sso/internal/domain/model"
)

type Service struct {
	jwtProvider   JWTProvider
	pwdHasher     PasswordHasher
	credValidator CredValidator
	userRepo      UserRepo
	sessionRepo   SessionRepo
}

type UserRepo interface {
	Create(ctx context.Context, user *model.User) error
	Delete(ctx context.Context, ID uuid.UUID) error
	Exist(ctx context.Context, IDs []uuid.UUID) ([]uuid.UUID, error)
	GetByID(ctx context.Context, ID uuid.UUID) (model.User, error)
	GetByLogin(ctx context.Context, login string) (model.User, error)
	GetIDsByLogins(ctx context.Context, logins []string) ([]model.UserInfo, error)
	GetLoginsByIDs(ctx context.Context, IDs []uuid.UUID) ([]model.UserInfo, error)
	Update(ctx context.Context, user *model.User) error
	UpdateWithOutbox(ctx context.Context, user *model.User, evt event.Envelope) error
	UpdateLoginWithOutbox(ctx context.Context, userID uuid.UUID, newLogin string) error
}

type SessionRepo interface {
	// Create stores a new session for the (userID, deviceID) pair, replacing
	// the previous session of that pair, and returns the session id with the
	// raw refresh token to hand to the client.
	Create(ctx context.Context, userID, deviceID uuid.UUID) (uuid.UUID, string, error)
	// Rotate validates the presented refresh token and replaces it with a
	// fresh one. Reuse of a rotated-out token revokes all user sessions and
	// returns ErrTokenReuse.
	Rotate(ctx context.Context, refreshToken string) (*model.Session, string, error)
	Delete(ctx context.Context, userID, deviceID uuid.UUID) error
	DeleteAll(ctx context.Context, userID uuid.UUID) error
}

type JWTProvider interface {
	Generate(user *model.User, session *model.Session) (string, error)
	AccessTTL() time.Duration
}

type PasswordHasher interface {
	VerifyPwd(password string, passwordHash string) bool
	GeneratePwdHash(password string) (string, error)
}

type CredValidator interface {
	ValidateLogin(login string) bool
	ValidatePwd(pwd string) bool
}

func New(
	jwtProvider JWTProvider,
	pwdHasher PasswordHasher,
	credValidator CredValidator,
	userRepo UserRepo,
	sessionRepo SessionRepo,
) *Service {
	return &Service{
		jwtProvider:   jwtProvider,
		pwdHasher:     pwdHasher,
		credValidator: credValidator,
		userRepo:      userRepo,
		sessionRepo:   sessionRepo,
	}
}

func (s *Service) GetLoginsByIDs(ctx context.Context, userIDs []uuid.UUID) ([]model.UserInfo, error) {
	userInfos, err := s.userRepo.GetLoginsByIDs(ctx, userIDs)
	if err != nil {
		return nil, fmt.Errorf("get logins by IDs: %w", err)
	}

	return userInfos, nil
}

func (s *Service) GetIDsByLogins(ctx context.Context, userLogins []string) ([]model.UserInfo, error) {
	userInfos, err := s.userRepo.GetIDsByLogins(ctx, userLogins)
	if err != nil {
		return nil, fmt.Errorf("get IDs by logins: %w", err)
	}

	return userInfos, nil
}

func (s *Service) Exist(ctx context.Context, IDs []uuid.UUID) ([]uuid.UUID, error) {
	ids, err := s.userRepo.Exist(ctx, IDs)
	if err != nil {
		return nil, fmt.Errorf("check users existence: %w", err)
	}

	return ids, nil
}

func (s *Service) Login(ctx context.Context, login, password string, deviceID uuid.UUID) (*model.AuthTokens, error) {
	user, err := s.userRepo.GetByLogin(ctx, login)
	if err != nil {
		if errors.Is(err, errs.ErrUserNotFound) {
			return nil, errs.ErrInvalidCredentials
		}
		return nil, fmt.Errorf("get user by login '%v' to log in: %w", login, err)
	}

	if !s.pwdHasher.VerifyPwd(password, user.PasswordHash) {
		return nil, errs.ErrInvalidCredentials
	}

	sessionID, refreshToken, err := s.sessionRepo.Create(ctx, user.ID, deviceID)
	if err != nil {
		return nil, fmt.Errorf("creating session: %w", err)
	}

	session := &model.Session{
		ID:       sessionID,
		UserID:   user.ID,
		DeviceID: deviceID,
	}

	accessToken, err := s.jwtProvider.Generate(&user, session)
	if err != nil {
		return nil, fmt.Errorf("%w: jwt token: %w", errs.ErrGenerating, err)
	}

	return &model.AuthTokens{
		AccessToken:  accessToken,
		RefreshToken: refreshToken,
		ExpiresIn:    int(s.jwtProvider.AccessTTL().Seconds()),
	}, nil
}

// Refresh exchanges a valid refresh token for a new access token. The
// refresh token is rotated on every call; the new one replaces the old.
func (s *Service) Refresh(ctx context.Context, refreshToken string) (*model.AuthTokens, error) {
	session, newRefreshToken, err := s.sessionRepo.Rotate(ctx, refreshToken)
	if err != nil {
		return nil, fmt.Errorf("rotate session: %w", err)
	}

	user, err := s.userRepo.GetByID(ctx, session.UserID)
	if err != nil {
		if errors.Is(err, errs.ErrUserNotFound) {
			return nil, errs.ErrInvalidRefreshToken
		}
		return nil, fmt.Errorf("get user %v to refresh: %w", session.UserID, err)
	}

	accessToken, err := s.jwtProvider.Generate(&user, session)
	if err != nil {
		return nil, fmt.Errorf("%w: jwt token: %w", errs.ErrGenerating, err)
	}

	return &model.AuthTokens{
		AccessToken:  accessToken,
		RefreshToken: newRefreshToken,
		ExpiresIn:    int(s.jwtProvider.AccessTTL().Seconds()),
	}, nil
}

func (s *Service) Create(ctx context.Context, login, password string) error {
	if !s.credValidator.ValidateLogin(login) {
		return errs.ErrInvalidLogin
	}
	if !s.credValidator.ValidatePwd(password) {
		return errs.ErrInvalidPwd
	}

	userID := uuid.NewV7()
	pwdHash, err := s.pwdHasher.GeneratePwdHash(password)
	if err != nil {
		return fmt.Errorf("%w: password hash: %w", errs.ErrGenerating, err)
	}

	user := &model.User{
		ID:           userID,
		Login:        login,
		PasswordHash: pwdHash,
	}

	if err := s.userRepo.Create(ctx, user); err != nil {
		return fmt.Errorf("create user: %w", err)
	}

	return nil
}

func (s *Service) UpdateLogin(
	ctx context.Context,
	ID uuid.UUID,
	newLogin string,
	currentPassword string,
) error {
	if !s.credValidator.ValidateLogin(newLogin) {
		return errs.ErrInvalidLogin
	}

	user, err := s.userRepo.GetByID(ctx, ID)
	if err != nil {
		return fmt.Errorf("get user %v to update login: %w", ID, err)
	}

	if !s.pwdHasher.VerifyPwd(currentPassword, user.PasswordHash) {
		return errs.ErrInvalidCurrentPwd
	}

	if err := s.userRepo.UpdateLoginWithOutbox(ctx, ID, newLogin); err != nil {
		return fmt.Errorf("update user %v: %w", ID, err)
	}

	return nil
}

func (s *Service) UpdatePassword(
	ctx context.Context,
	ID uuid.UUID,
	currentPwd string,
	newPwd string,
) error {
	if !s.credValidator.ValidatePwd(newPwd) {
		return errs.ErrInvalidPwd
	}

	user, err := s.userRepo.GetByID(ctx, ID)
	if err != nil {
		return fmt.Errorf("get user %v to update: %w", ID, err)
	}

	if !s.pwdHasher.VerifyPwd(currentPwd, user.PasswordHash) {
		return errs.ErrInvalidCurrentPwd
	}

	newPwdHash, err := s.pwdHasher.GeneratePwdHash(newPwd)
	if err != nil {
		return fmt.Errorf("%w: password hash: %w", errs.ErrGenerating, err)
	}

	user.PasswordHash = newPwdHash

	if err := s.userRepo.Update(ctx, &user); err != nil {
		return fmt.Errorf("update user %v: %w", ID, err)
	}

	return nil
}

func (s *Service) Delete(ctx context.Context, ID, requesterID uuid.UUID) error {
	if requesterID != ID {
		return errs.ErrForbidden
	}

	if err := s.userRepo.Delete(ctx, ID); err != nil {
		return fmt.Errorf("delete user %v: %w", ID, err)
	}

	// The sessions live in Redis now, so they must be revoked explicitly.
	if err := s.sessionRepo.DeleteAll(ctx, ID); err != nil {
		return fmt.Errorf("revoke sessions of user %v: %w", ID, err)
	}

	return nil
}

func (s *Service) LogoutAll(ctx context.Context, ID uuid.UUID) error {
	if err := s.sessionRepo.DeleteAll(ctx, ID); err != nil {
		return fmt.Errorf("session delete: %w", err)
	}

	return nil
}

func (s *Service) Logout(ctx context.Context, ID, deviceID uuid.UUID) error {
	if err := s.sessionRepo.Delete(ctx, ID, deviceID); err != nil {
		return fmt.Errorf("session delete: %w", err)
	}

	return nil
}
