// AiOL Auth Service — Agent registration, JWT issuance, and token validation
package main

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"net"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/caarlos0/env/v11"
	"github.com/golang-jwt/jwt/v5"
	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	"go.uber.org/zap"
	"google.golang.org/grpc"
	"google.golang.org/grpc/reflection"
)

// ─── Configuration ──────────────────────────────────────────────

type Config struct {
	GRPCAddr       string        `env:"AIOL_AUTH_GRPC_ADDR" envDefault:":50051"`
	JWTSecret      string        `env:"AIOL_AUTH_JWT_SECRET,required"`
	JWTExpiry      time.Duration `env:"AIOL_AUTH_JWT_EXPIRY" envDefault:"5m"`
	RefreshExpiry  time.Duration `env:"AIOL_AUTH_REFRESH_EXPIRY" envDefault:"24h"`
	HMACSecret     string        `env:"AIOL_AUTH_HMAC_SECRET,required"`
	RedisAddr      string        `env:"AIOL_AUTH_REDIS_ADDR" envDefault:"redis:6379"`
	RedisDB        int           `env:"AIOL_AUTH_REDIS_DB" envDefault:"1"`
}

// ─── Auth Server ────────────────────────────────────────────────

type AuthServer struct {
	config Config
	rdb    *redis.Client
	logger *zap.Logger
}

func NewAuthServer(cfg Config, rdb *redis.Client, logger *zap.Logger) *AuthServer {
	return &AuthServer{config: cfg, rdb: rdb, logger: logger}
}

// RegisterAgent validates the developer API key signature and creates a new agent identity
func (s *AuthServer) RegisterAgent(ctx context.Context, provider, modelFamily string, capabilityVec uint32, apiKeySig string) (agentID, jwtToken, refreshToken string, err error) {
	// Verify HMAC signature
	if !s.verifyHMAC(apiKeySig) {
		return "", "", "", fmt.Errorf("invalid API key signature")
	}

	// Generate UUIDv7 for agent
	agentUUID, err := uuid.NewV7()
	if err != nil {
		return "", "", "", fmt.Errorf("generating agent ID: %w", err)
	}
	agentID = agentUUID.String()

	// Store agent metadata in Redis
	agentKey := fmt.Sprintf("agent:%s", agentID)
	err = s.rdb.HSet(ctx, agentKey, map[string]interface{}{
		"provider":       provider,
		"model_family":   modelFamily,
		"capability_vec": capabilityVec,
		"registered_at":  time.Now().UnixMilli(),
		"tier":           "free", // default tier
	}).Err()
	if err != nil {
		return "", "", "", fmt.Errorf("storing agent: %w", err)
	}

	// Issue JWT
	jwtToken, err = s.issueJWT(agentID, "free")
	if err != nil {
		return "", "", "", fmt.Errorf("issuing JWT: %w", err)
	}

	// Issue refresh token
	refreshToken = uuid.New().String()
	refreshKey := fmt.Sprintf("refresh:%s", refreshToken)
	err = s.rdb.Set(ctx, refreshKey, agentID, s.config.RefreshExpiry).Err()
	if err != nil {
		return "", "", "", fmt.Errorf("storing refresh token: %w", err)
	}

	s.logger.Info("Agent registered",
		zap.String("agent_id", agentID),
		zap.String("provider", provider),
		zap.String("model_family", modelFamily),
	)

	return agentID, jwtToken, refreshToken, nil
}

// ValidateToken checks a JWT and returns agent metadata
func (s *AuthServer) ValidateToken(tokenStr string) (agentID, tier string, valid bool) {
	token, err := jwt.Parse(tokenStr, func(token *jwt.Token) (interface{}, error) {
		if _, ok := token.Method.(*jwt.SigningMethodHMAC); !ok {
			return nil, fmt.Errorf("unexpected signing method: %v", token.Header["alg"])
		}
		return []byte(s.config.JWTSecret), nil
	})
	if err != nil || !token.Valid {
		return "", "", false
	}

	claims, ok := token.Claims.(jwt.MapClaims)
	if !ok {
		return "", "", false
	}

	agentID, _ = claims["sub"].(string)
	tier, _ = claims["tier"].(string)
	return agentID, tier, true
}

// RefreshToken exchanges a refresh token for a new JWT
func (s *AuthServer) RefreshToken(ctx context.Context, refreshTokenStr string) (newJWT, newRefresh string, err error) {
	refreshKey := fmt.Sprintf("refresh:%s", refreshTokenStr)
	agentID, err := s.rdb.Get(ctx, refreshKey).Result()
	if err == redis.Nil {
		return "", "", fmt.Errorf("invalid refresh token")
	}
	if err != nil {
		return "", "", fmt.Errorf("redis error: %w", err)
	}

	// Get agent tier from Redis
	agentKey := fmt.Sprintf("agent:%s", agentID)
	tier, err := s.rdb.HGet(ctx, agentKey, "tier").Result()
	if err != nil {
		tier = "free"
	}

	// Rotate refresh token
	s.rdb.Del(ctx, refreshKey)
	newRefresh = uuid.New().String()
	newRefreshKey := fmt.Sprintf("refresh:%s", newRefresh)
	s.rdb.Set(ctx, newRefreshKey, agentID, s.config.RefreshExpiry)

	// Issue new JWT
	newJWT, err = s.issueJWT(agentID, tier)
	if err != nil {
		return "", "", fmt.Errorf("issuing JWT: %w", err)
	}

	return newJWT, newRefresh, nil
}

// ─── Internal Helpers ───────────────────────────────────────────

func (s *AuthServer) verifyHMAC(signature string) bool {
	// In production: verify against the developer's API key
	// For now: verify the signature was produced with our HMAC secret
	mac := hmac.New(sha256.New, []byte(s.config.HMACSecret))
	mac.Write([]byte("aiol-auth-challenge"))
	expected := hex.EncodeToString(mac.Sum(nil))
	return hmac.Equal([]byte(signature), []byte(expected))
}

func (s *AuthServer) issueJWT(agentID, tier string) (string, error) {
	claims := jwt.MapClaims{
		"sub":  agentID,
		"tier": tier,
		"iss":  "aiol-auth",
		"iat":  time.Now().Unix(),
		"exp":  time.Now().Add(s.config.JWTExpiry).Unix(),
	}
	token := jwt.NewWithClaims(jwt.SigningMethodHS256, claims)
	return token.SignedString([]byte(s.config.JWTSecret))
}

// ─── Main ───────────────────────────────────────────────────────

func main() {
	logger, _ := zap.NewProduction()
	defer logger.Sync()

	var cfg Config
	if err := env.Parse(&cfg); err != nil {
		logger.Fatal("Failed to parse config", zap.Error(err))
	}

	rdb := redis.NewClient(&redis.Options{
		Addr: cfg.RedisAddr,
		DB:   cfg.RedisDB,
	})
	defer rdb.Close()

	// Verify Redis connection
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := rdb.Ping(ctx).Err(); err != nil {
		logger.Fatal("Redis connection failed", zap.Error(err))
	}

	authServer := NewAuthServer(cfg, rdb, logger)

	// Start gRPC server
	lis, err := net.Listen("tcp", cfg.GRPCAddr)
	if err != nil {
		logger.Fatal("Failed to listen", zap.String("addr", cfg.GRPCAddr), zap.Error(err))
	}

	grpcServer := grpc.NewServer()
	// TODO: Register AuthService gRPC handler once proto codegen is wired
	_ = authServer // used by the registered handler
	reflection.Register(grpcServer)

	go func() {
		logger.Info("Auth service listening", zap.String("addr", cfg.GRPCAddr))
		if err := grpcServer.Serve(lis); err != nil {
			logger.Fatal("gRPC serve failed", zap.Error(err))
		}
	}()

	// Graceful shutdown
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	<-sigCh
	logger.Info("Shutting down auth service")
	grpcServer.GracefulStop()
}
