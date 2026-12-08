// Package session stores login sessions in Redis. A session is created on
// login, is identified by an opaque refresh token, and only the SHA-256 hash
// of that token is ever stored.
//
// Key layout:
//
//	session:<sid>            hash {user_id, device_id, refresh_hash}, TTL = ttl
//	refresh:<hash>           → sid, current valid refresh token,   TTL = ttl
//	rotated:<hash>           → sid, tombstone of a rotated token,   TTL = ttl
//	grace:<hash>             → raw new token, multi-tab race window, TTL = graceTTL
//	user_sessions:<uid>      set of session ids (for logout everywhere / reuse revocation)
//	user_device:<uid>:<dev>  → sid, per-device session index,       TTL = ttl
//
// Rotation is performed by a Lua script so that check-and-replace is atomic
// even with several sso replicas. Presenting a token that was already rotated:
//
//   - inside the grace window — the very same new token is handed back, so
//     tabs refreshing simultaneously converge on one token;
//   - after the grace window — treated as theft: every session of the user
//     is revoked and ErrTokenReuse is returned.
package session

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"time"
	"uuid"

	"github.com/redis/go-redis/v9"
	errs "github.com/kkonst40/sso-service/internal/domain/errors"
	"github.com/kkonst40/sso-service/internal/domain/model"
)

// createScript creates a session for (user, device), replacing any previous
// session of the same pair.
//
// KEYS[1] session:<sid>, KEYS[2] refresh:<hash>,
// KEYS[3] user_device:<uid>:<dev>, KEYS[4] user_sessions:<uid>.
// ARGV[1] user id, ARGV[2] device id, ARGV[3] token hash,
// ARGV[4] session TTL seconds, ARGV[5] sid.
var createScript = redis.NewScript(`
local oldSid = redis.call('GET', KEYS[3])
if oldSid then
	local oldHash = redis.call('HGET', 'session:' .. oldSid, 'refresh_hash')
	if oldHash then
		redis.call('DEL', 'refresh:' .. oldHash)
	end
	redis.call('DEL', 'session:' .. oldSid)
	redis.call('SREM', KEYS[4], oldSid)
end
redis.call('HSET', KEYS[1], 'user_id', ARGV[1], 'device_id', ARGV[2], 'refresh_hash', ARGV[3])
redis.call('EXPIRE', KEYS[1], ARGV[4])
redis.call('SET', KEYS[2], ARGV[5], 'EX', ARGV[4])
redis.call('SET', KEYS[3], ARGV[5], 'EX', ARGV[4])
redis.call('SADD', KEYS[4], ARGV[5])
redis.call('EXPIRE', KEYS[4], ARGV[4])
return 1
`)

// rotateScript validates the presented refresh token and rotates it
// atomically. ARGV[1] old hash, ARGV[2] new hash, ARGV[3] new raw token,
// ARGV[4] session TTL seconds, ARGV[5] grace TTL milliseconds.
//
// Returns {status, sid, savedToken} where status is one of:
//
//	rotated — the token was the current one and is now replaced;
//	grace   — the token was rotated recently (multi-tab race): sid holds the
//	          session and savedToken holds the raw token it was rotated to;
//	reuse   — the token was rotated out and its grace window is over;
//	invalid — the token is unknown or the session behind it is gone.
var rotateScript = redis.NewScript(`
local sid = redis.call('GET', 'refresh:' .. ARGV[1])
if not sid then
	local tombSid = redis.call('GET', 'rotated:' .. ARGV[1])
	if tombSid then
		local saved = redis.call('GET', 'grace:' .. ARGV[1])
		if saved then
			return {'grace', tombSid, saved}
		end
		return {'reuse', tombSid, ''}
	end
	return {'invalid', '', ''}
end

local sessionKey = 'session:' .. sid
if redis.call('EXISTS', sessionKey) == 0 then
	redis.call('DEL', 'refresh:' .. ARGV[1])
	return {'invalid', '', ''}
end

redis.call('HSET', sessionKey, 'refresh_hash', ARGV[2])
redis.call('EXPIRE', sessionKey, ARGV[4])
redis.call('SET', 'refresh:' .. ARGV[2], sid, 'EX', ARGV[4])
redis.call('SET', 'rotated:' .. ARGV[1], sid, 'EX', ARGV[4])
redis.call('SET', 'grace:' .. ARGV[1], ARGV[3], 'PX', ARGV[5])
redis.call('DEL', 'refresh:' .. ARGV[1])
return {'rotated', sid, ''}
`)

type Repo struct {
	rdb      *redis.Client
	ttl      time.Duration
	graceTTL time.Duration
}

func New(rdb *redis.Client, ttl, graceTTL time.Duration) *Repo {
	return &Repo{
		rdb:      rdb,
		ttl:      ttl,
		graceTTL: graceTTL,
	}
}

// Create stores a new session for the (userID, deviceID) pair, replacing the
// previous session of that pair, and returns the session id together with
// the raw refresh token to hand to the client.
func (r *Repo) Create(ctx context.Context, userID, deviceID uuid.UUID) (uuid.UUID, string, error) {
	token, err := generateRefreshToken()
	if err != nil {
		return uuid.Nil(), "", fmt.Errorf("%w: refresh token: %w", errs.ErrGenerating, err)
	}

	hash := hashToken(token)
	sid := uuid.NewV7()

	err = createScript.Run(
		ctx,
		r.rdb,
		[]string{
			sessionKey(sid.String()),
			refreshKey(hash),
			userDeviceKey(userID, deviceID),
			userSessionsKey(userID),
		},
		userID.String(),
		deviceID.String(),
		hash,
		int(r.ttl.Seconds()),
		sid.String(),
	).Err()
	if err != nil {
		return uuid.Nil(), "", fmt.Errorf("create session: %w", err)
	}

	return sid, token, nil
}

// Rotate validates the presented refresh token, replaces it with a fresh
// one and returns the session it belongs to together with the new raw token.
//
// A token presented again inside the grace window is answered with the very
// token it was rotated to (idempotent response for concurrent tabs). A token
// presented after the grace window triggers ErrTokenReuse: every session of
// the user is revoked first.
func (r *Repo) Rotate(ctx context.Context, refreshToken string) (*model.Session, string, error) {
	if refreshToken == "" {
		return nil, "", errs.ErrInvalidRefreshToken
	}

	newToken, err := generateRefreshToken()
	if err != nil {
		return nil, "", fmt.Errorf("%w: refresh token: %w", errs.ErrGenerating, err)
	}

	res, err := rotateScript.Run(
		ctx,
		r.rdb,
		nil,
		hashToken(refreshToken),
		hashToken(newToken),
		newToken,
		int(r.ttl.Seconds()),
		int(r.graceTTL.Milliseconds()),
	).Result()
	if err != nil {
		return nil, "", fmt.Errorf("rotate session: %w", err)
	}

	parts, ok := res.([]any)
	if !ok || len(parts) != 3 {
		return nil, "", fmt.Errorf("rotate session: unexpected script result %v", res)
	}

	status, _ := parts[0].(string)
	sid, _ := parts[1].(string)
	savedToken, _ := parts[2].(string)

	switch status {
	case "rotated":
		session, err := r.readSession(ctx, sid)
		if err != nil {
			return nil, "", err
		}
		return session, newToken, nil

	case "grace":
		session, err := r.readSession(ctx, sid)
		if err != nil {
			return nil, "", err
		}
		return session, savedToken, nil

	case "reuse":
		r.revokeUserSessions(ctx, sid)
		return nil, "", errs.ErrTokenReuse

	default:
		return nil, "", errs.ErrInvalidRefreshToken
	}
}

// Delete removes the session of the (userID, deviceID) pair. It is
// idempotent: a missing session is not an error.
func (r *Repo) Delete(ctx context.Context, userID, deviceID uuid.UUID) error {
	sid, err := r.rdb.Get(ctx, userDeviceKey(userID, deviceID)).Result()
	if errors.Is(err, redis.Nil) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("find session: %w", err)
	}

	return r.deleteSession(ctx, userID, sid)
}

// DeleteAll removes every session of the user. It is idempotent.
func (r *Repo) DeleteAll(ctx context.Context, userID uuid.UUID) error {
	sids, err := r.rdb.SMembers(ctx, userSessionsKey(userID)).Result()
	if err != nil {
		return fmt.Errorf("list user sessions: %w", err)
	}

	for _, sid := range sids {
		if err := r.deleteSession(ctx, userID, sid); err != nil {
			return err
		}
	}

	return r.rdb.Del(ctx, userSessionsKey(userID)).Err()
}

func (r *Repo) readSession(ctx context.Context, sid string) (*model.Session, error) {
	fields, err := r.rdb.HGetAll(ctx, sessionKey(sid)).Result()
	if err != nil {
		return nil, fmt.Errorf("read session: %w", err)
	}
	if len(fields) == 0 {
		return nil, errs.ErrInvalidRefreshToken
	}

	sessionID, err := uuid.Parse(sid)
	if err != nil {
		return nil, fmt.Errorf("read session: parse sid %q: %w", sid, err)
	}

	userID, err := uuid.Parse(fields["user_id"])
	if err != nil {
		return nil, fmt.Errorf("read session: parse user_id %q: %w", fields["user_id"], err)
	}

	deviceID, err := uuid.Parse(fields["device_id"])
	if err != nil {
		return nil, fmt.Errorf("read session: parse device_id %q: %w", fields["device_id"], err)
	}

	return &model.Session{
		ID:       sessionID,
		UserID:   userID,
		DeviceID: deviceID,
	}, nil
}

func (r *Repo) deleteSession(ctx context.Context, userID uuid.UUID, sid string) error {
	fields, err := r.rdb.HGetAll(ctx, sessionKey(sid)).Result()
	if err != nil {
		return fmt.Errorf("read session: %w", err)
	}

	pipe := r.rdb.Pipeline()
	pipe.Del(ctx, sessionKey(sid))
	if hash := fields["refresh_hash"]; hash != "" {
		pipe.Del(ctx, refreshKey(hash))
	}
	if deviceID := fields["device_id"]; deviceID != "" {
		pipe.Del(ctx, userDeviceKeyStr(userID, deviceID))
	}
	pipe.SRem(ctx, userSessionsKey(userID), sid)
	if _, err := pipe.Exec(ctx); err != nil {
		return fmt.Errorf("delete session: %w", err)
	}

	return nil
}

// revokeUserSessions revokes every session of the user that owns the session
// with the given sid. It is best effort: the session may already be gone.
func (r *Repo) revokeUserSessions(ctx context.Context, sid string) {
	userID, err := r.rdb.HGet(ctx, sessionKey(sid), "user_id").Result()
	if err != nil {
		return
	}

	uid, err := uuid.Parse(userID)
	if err != nil {
		return
	}

	_ = r.DeleteAll(ctx, uid)
}

func generateRefreshToken() (string, error) {
	buf := make([]byte, 32)
	if _, err := rand.Read(buf); err != nil {
		return "", err
	}

	return base64.RawURLEncoding.EncodeToString(buf), nil
}

func hashToken(token string) string {
	sum := sha256.Sum256([]byte(token))
	return hex.EncodeToString(sum[:])
}

func sessionKey(sid string) string {
	return "session:" + sid
}

func refreshKey(hash string) string {
	return "refresh:" + hash
}

func userSessionsKey(userID uuid.UUID) string {
	return "user_sessions:" + userID.String()
}

func userDeviceKey(userID, deviceID uuid.UUID) string {
	return userDeviceKeyStr(userID, deviceID.String())
}

func userDeviceKeyStr(userID uuid.UUID, deviceID string) string {
	return "user_device:" + userID.String() + ":" + deviceID
}
