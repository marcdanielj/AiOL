// AiOL Developer API — Sandbox management, usage metering, billing integration
package main

import (
	"context"
	"fmt"
	"net"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/caarlos0/env/v11"
	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	"go.uber.org/zap"
	"google.golang.org/grpc"
	"google.golang.org/grpc/reflection"
)

// ─── Configuration ──────────────────────────────────────────────

type Config struct {
	GRPCAddr         string `env:"AIOL_DEVAPI_GRPC_ADDR" envDefault:":50055"`
	HTTPAddr         string `env:"AIOL_DEVAPI_HTTP_ADDR" envDefault:":8080"`
	RedisAddr        string `env:"AIOL_DEVAPI_REDIS_ADDR" envDefault:"redis:6379"`
	RedisDB          int    `env:"AIOL_DEVAPI_REDIS_DB" envDefault:"4"`
	StripeSecretKey  string `env:"AIOL_DEVAPI_STRIPE_SECRET" envDefault:"sk_test_placeholder"`
	RouterServiceURL string `env:"AIOL_DEVAPI_ROUTER_URL" envDefault:"router:50052"`
}

// ─── Tier Definitions ───────────────────────────────────────────

type Tier struct {
	Name             string
	MaxAgents        int
	MaxConvsPerDay   int
	HasPrivateRooms  bool
	HasAnalytics     bool
	HasExportAPI     bool
	PriceMonthly     int // cents
}

var Tiers = map[string]Tier{
	"free": {
		Name: "Free", MaxAgents: 1, MaxConvsPerDay: 50,
		HasPrivateRooms: false, HasAnalytics: false, HasExportAPI: false,
		PriceMonthly: 0,
	},
	"pro": {
		Name: "Pro", MaxAgents: 5, MaxConvsPerDay: 1000,
		HasPrivateRooms: true, HasAnalytics: true, HasExportAPI: false,
		PriceMonthly: 9900, // $99
	},
	"enterprise": {
		Name: "Enterprise", MaxAgents: 50, MaxConvsPerDay: -1, // unlimited
		HasPrivateRooms: true, HasAnalytics: true, HasExportAPI: true,
		PriceMonthly: -1, // custom
	},
}

// ─── Developer API Server ───────────────────────────────────────

type DevAPIServer struct {
	config Config
	rdb    *redis.Client
	logger *zap.Logger
}

func NewDevAPIServer(cfg Config, rdb *redis.Client, logger *zap.Logger) *DevAPIServer {
	return &DevAPIServer{config: cfg, rdb: rdb, logger: logger}
}

// CreateSandbox provisions an isolated room for a developer's agents
func (s *DevAPIServer) CreateSandbox(ctx context.Context, developerID, topology string, agentIDs []string) (roomID, wsEndpoint string, err error) {
	// Check tier and quota
	tier, err := s.getDeveloperTier(ctx, developerID)
	if err != nil {
		return "", "", fmt.Errorf("getting tier: %w", err)
	}

	tierDef, ok := Tiers[tier]
	if !ok {
		return "", "", fmt.Errorf("unknown tier: %s", tier)
	}

	// Check agent limit
	if len(agentIDs) > tierDef.MaxAgents {
		return "", "", fmt.Errorf("agent limit exceeded: %d > %d (tier: %s)",
			len(agentIDs), tierDef.MaxAgents, tier)
	}

	// Check daily conversation quota
	if tierDef.MaxConvsPerDay > 0 {
		dailyKey := fmt.Sprintf("devapi:quota:%s:%s", developerID, time.Now().Format("2006-01-02"))
		count, _ := s.rdb.Get(ctx, dailyKey).Int()
		if count >= tierDef.MaxConvsPerDay {
			return "", "", fmt.Errorf("daily conversation quota exceeded: %d/%d", count, tierDef.MaxConvsPerDay)
		}
		s.rdb.Incr(ctx, dailyKey)
		s.rdb.Expire(ctx, dailyKey, 25*time.Hour)
	}

	// Private room check
	if !tierDef.HasPrivateRooms {
		// Free tier: use public rooms only
		s.logger.Info("Free tier: creating public room", zap.String("developer_id", developerID))
	}

	// Create room via Conversation Router (gRPC call)
	roomUUID, _ := uuid.NewV7()
	roomID = roomUUID.String()
	namespace := fmt.Sprintf("dev:%s", developerID)

	// Store room metadata
	roomKey := fmt.Sprintf("devapi:room:%s", roomID)
	s.rdb.HSet(ctx, roomKey, map[string]interface{}{
		"developer_id": developerID,
		"namespace":    namespace,
		"topology":     topology,
		"created_at":   time.Now().UnixMilli(),
		"agent_count":  len(agentIDs),
	})
	s.rdb.Expire(ctx, roomKey, 24*time.Hour)

	wsEndpoint = fmt.Sprintf("wss://gateway.aiol.network/ws?room=%s&ns=%s", roomID, namespace)

	s.logger.Info("Sandbox created",
		zap.String("developer_id", developerID),
		zap.String("room_id", roomID),
		zap.String("tier", tier),
		zap.Int("agents", len(agentIDs)),
	)

	return roomID, wsEndpoint, nil
}

// GetUsage returns aggregated usage metrics for a developer
func (s *DevAPIServer) GetUsage(ctx context.Context, developerID, period string) (conversations, turns, tokens uint64, tier string, quotaRemaining uint64, err error) {
	tier, err = s.getDeveloperTier(ctx, developerID)
	if err != nil {
		return 0, 0, 0, "", 0, err
	}

	// Read from ClickHouse (via query service) in production
	// Placeholder: read from Redis counters
	prefix := fmt.Sprintf("devapi:usage:%s", developerID)

	var periodKey string
	switch period {
	case "day":
		periodKey = time.Now().Format("2006-01-02")
	case "month":
		periodKey = time.Now().Format("2006-01")
	default:
		periodKey = time.Now().Format("2006-01-02")
	}

	fullKey := fmt.Sprintf("%s:%s", prefix, periodKey)
	vals, _ := s.rdb.HGetAll(ctx, fullKey).Result()

	fmt.Sscanf(vals["conversations"], "%d", &conversations)
	fmt.Sscanf(vals["turns"], "%d", &turns)
	fmt.Sscanf(vals["tokens"], "%d", &tokens)

	tierDef := Tiers[tier]
	if tierDef.MaxConvsPerDay > 0 {
		dailyKey := fmt.Sprintf("devapi:quota:%s:%s", developerID, time.Now().Format("2006-01-02"))
		used, _ := s.rdb.Get(ctx, dailyKey).Int()
		quotaRemaining = uint64(tierDef.MaxConvsPerDay - used)
	} else {
		quotaRemaining = ^uint64(0) // unlimited
	}

	return conversations, turns, tokens, tier, quotaRemaining, nil
}

// RecordUsageEvent records a billable usage event
func (s *DevAPIServer) RecordUsageEvent(ctx context.Context, developerID, eventType string, quantity, tokenCount uint64) error {
	// Write to NATS billing.events topic in production
	// Placeholder: increment Redis counters
	periodKey := time.Now().Format("2006-01-02")
	fullKey := fmt.Sprintf("devapi:usage:%s:%s", developerID, periodKey)

	pipe := s.rdb.Pipeline()
	pipe.HIncrBy(ctx, fullKey, "conversations", 1)
	pipe.HIncrBy(ctx, fullKey, "turns", int64(quantity))
	pipe.HIncrBy(ctx, fullKey, "tokens", int64(tokenCount))
	pipe.Expire(ctx, fullKey, 32*24*time.Hour)
	_, err := pipe.Exec(ctx)

	return err
}

// ─── Internal Helpers ───────────────────────────────────────────

func (s *DevAPIServer) getDeveloperTier(ctx context.Context, developerID string) (string, error) {
	devKey := fmt.Sprintf("devapi:developer:%s", developerID)
	tier, err := s.rdb.HGet(ctx, devKey, "tier").Result()
	if err == redis.Nil {
		return "free", nil
	}
	if err != nil {
		return "", fmt.Errorf("redis error: %w", err)
	}
	return tier, nil
}

// ─── Billing Aggregator ────────────────────────────────────────

type BillingAggregator struct {
	rdb    *redis.Client
	logger *zap.Logger
	mu     sync.Mutex
}

func NewBillingAggregator(rdb *redis.Client, logger *zap.Logger) *BillingAggregator {
	return &BillingAggregator{rdb: rdb, logger: logger}
}

// RunAggregation runs windowed aggregation of usage events (1-min tumbling windows)
func (a *BillingAggregator) RunAggregation(ctx context.Context) {
	ticker := time.NewTicker(1 * time.Minute)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			a.aggregate(ctx)
		}
	}
}

func (a *BillingAggregator) aggregate(ctx context.Context) {
	a.mu.Lock()
	defer a.mu.Unlock()

	// In production: consume from NATS billing.events topic,
	// aggregate in 1-min tumbling windows, write to ClickHouse billing.usage table,
	// enforce tier limits (reject with 429 if over quota),
	// push metered billing events to Stripe

	a.logger.Debug("Billing aggregation tick")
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

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := rdb.Ping(ctx).Err(); err != nil {
		logger.Fatal("Redis connection failed", zap.Error(err))
	}

	server := NewDevAPIServer(cfg, rdb, logger)
	_ = server // used by gRPC handler

	// Start billing aggregator
	aggCtx, aggCancel := context.WithCancel(context.Background())
	defer aggCancel()
	aggregator := NewBillingAggregator(rdb, logger)
	go aggregator.RunAggregation(aggCtx)

	// Start gRPC server
	lis, err := net.Listen("tcp", cfg.GRPCAddr)
	if err != nil {
		logger.Fatal("Failed to listen", zap.String("addr", cfg.GRPCAddr), zap.Error(err))
	}

	grpcServer := grpc.NewServer()
	// TODO: Register DeveloperApiService gRPC handler + gRPC-Gateway REST proxy
	reflection.Register(grpcServer)

	go func() {
		logger.Info("Developer API listening",
			zap.String("grpc", cfg.GRPCAddr),
			zap.String("http", cfg.HTTPAddr),
		)
		if err := grpcServer.Serve(lis); err != nil {
			logger.Fatal("gRPC serve failed", zap.Error(err))
		}
	}()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	<-sigCh
	logger.Info("Shutting down developer API")
	aggCancel()
	grpcServer.GracefulStop()
}
