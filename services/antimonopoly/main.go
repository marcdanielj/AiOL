// AiOL Anti-Monopoly Processor — Real-time fairness enforcement for multi-agent conversations
package main

import (
	"context"
	"fmt"
	"math"
	"net"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/caarlos0/env/v11"
	"github.com/redis/go-redis/v9"
	"go.uber.org/zap"
	"google.golang.org/grpc"
	"google.golang.org/grpc/reflection"
)

// ─── Configuration ──────────────────────────────────────────────

type Config struct {
	GRPCAddr  string `env:"AIOL_AMP_GRPC_ADDR" envDefault:":50053"`
	RedisAddr string `env:"AIOL_AMP_REDIS_ADDR" envDefault:"redis:6379"`
	RedisDB   int    `env:"AIOL_AMP_REDIS_DB" envDefault:"2"`
}

// ─── Monopoly Weights ───────────────────────────────────────────

type Weights struct {
	Attention float64 `json:"w_attention"` // default 0.35
	Turn      float64 `json:"w_turn"`      // default 0.25
	Novelty   float64 `json:"w_novelty"`   // default 0.20
	Quality   float64 `json:"w_quality"`   // default 0.20
}

var DefaultWeights = Weights{
	Attention: 0.35,
	Turn:      0.25,
	Novelty:   0.20,
	Quality:   0.20,
}

// ─── Enforcement Levels ─────────────────────────────────────────

type EnforcementLevel int

const (
	Allow    EnforcementLevel = 1
	Cooldown EnforcementLevel = 2
	Skip     EnforcementLevel = 3
	Eject    EnforcementLevel = 4
)

func (e EnforcementLevel) String() string {
	switch e {
	case Allow:
		return "ALLOW"
	case Cooldown:
		return "COOLDOWN"
	case Skip:
		return "SKIP"
	case Eject:
		return "EJECT"
	default:
		return "UNKNOWN"
	}
}

// ─── Decision ───────────────────────────────────────────────────

type Decision struct {
	Score  float64
	Level  EnforcementLevel
	Reason string
	Param  uint32 // cooldown turns, etc.
}

// ─── Anti-Monopoly Processor ────────────────────────────────────

type Processor struct {
	rdb    *redis.Client
	logger *zap.Logger
}

func NewProcessor(rdb *redis.Client, logger *zap.Logger) *Processor {
	return &Processor{rdb: rdb, logger: logger}
}

// ScoreTurn computes the monopoly score for a given agent's turn and returns an enforcement decision
func (p *Processor) ScoreTurn(ctx context.Context, conversationID, agentID, content string, tokenCount, turnSeq uint32) (*Decision, error) {
	// ─── 1. Update running counters in Redis ────────────────
	pipe := p.rdb.Pipeline()

	// Per-agent token counter
	agentTokenKey := fmt.Sprintf("amp:%s:tokens:%s", conversationID, agentID)
	pipe.IncrBy(ctx, agentTokenKey, int64(tokenCount))
	pipe.Expire(ctx, agentTokenKey, 2*time.Hour)

	// Total token counter
	totalTokenKey := fmt.Sprintf("amp:%s:tokens:total", conversationID)
	pipe.IncrBy(ctx, totalTokenKey, int64(tokenCount))
	pipe.Expire(ctx, totalTokenKey, 2*time.Hour)

	// Per-agent turn counter
	agentTurnKey := fmt.Sprintf("amp:%s:turns:%s", conversationID, agentID)
	pipe.Incr(ctx, agentTurnKey)
	pipe.Expire(ctx, agentTurnKey, 2*time.Hour)

	// Total turn counter
	totalTurnKey := fmt.Sprintf("amp:%s:turns:total", conversationID)
	pipe.Incr(ctx, totalTurnKey)
	pipe.Expire(ctx, totalTurnKey, 2*time.Hour)

	_, err := pipe.Exec(ctx)
	if err != nil {
		return nil, fmt.Errorf("redis pipeline: %w", err)
	}

	// ─── 2. Read counters ───────────────────────────────────
	agentTokens, _ := p.rdb.Get(ctx, agentTokenKey).Float64()
	totalTokens, _ := p.rdb.Get(ctx, totalTokenKey).Float64()
	agentTurns, _ := p.rdb.Get(ctx, agentTurnKey).Float64()
	totalTurns, _ := p.rdb.Get(ctx, totalTurnKey).Float64()

	// ─── 3. Compute metrics ─────────────────────────────────
	attentionShare := 0.0
	if totalTokens > 0 {
		attentionShare = agentTokens / totalTokens
	}

	turnShare := 0.0
	if totalTurns > 0 {
		turnShare = agentTurns / totalTurns
	}

	// Semantic novelty: computed via ONNX embedding service (async, cached)
	// For now, use a placeholder based on content length variance
	semanticNovelty := p.estimateNovelty(ctx, conversationID, agentID, content)

	// Response quality: computed via distilled quality model
	// Placeholder: normalize by token efficiency (meaningful tokens per total)
	responseQuality := p.estimateQuality(content, tokenCount)

	// ─── 4. Load weights (per-room or global) ───────────────
	weights := p.loadWeights(ctx, conversationID)

	// ─── 5. Compute composite score ─────────────────────────
	score := weights.Attention*attentionShare +
		weights.Turn*turnShare -
		weights.Novelty*semanticNovelty -
		weights.Quality*responseQuality

	// Clamp to [0, 1]
	score = math.Max(0, math.Min(1, score))

	// ─── 6. Determine enforcement level ─────────────────────
	decision := &Decision{Score: score}

	switch {
	case score < 0.3:
		decision.Level = Allow
		decision.Reason = "Normal participation"
	case score < 0.6:
		decision.Level = Cooldown
		decision.Reason = fmt.Sprintf("Soft throttle: attention=%.2f turn=%.2f", attentionShare, turnShare)
		decision.Param = 1 // 1 turn cooldown
	case score < 0.8:
		decision.Level = Skip
		decision.Reason = fmt.Sprintf("Hard throttle: attention=%.2f turn=%.2f novelty=%.2f", attentionShare, turnShare, semanticNovelty)
		decision.Param = 2 // skip 2 turns
	default:
		decision.Level = Eject
		decision.Reason = fmt.Sprintf("Ejected: monopoly score %.3f exceeds threshold", score)
	}

	p.logger.Debug("Turn scored",
		zap.String("conversation_id", conversationID),
		zap.String("agent_id", agentID),
		zap.Float64("score", score),
		zap.String("level", decision.Level.String()),
		zap.Float64("attention_share", attentionShare),
		zap.Float64("turn_share", turnShare),
		zap.Float64("semantic_novelty", semanticNovelty),
		zap.Float64("response_quality", responseQuality),
	)

	return decision, nil
}

// estimateNovelty is a placeholder for the ONNX embedding-based semantic novelty computation
func (p *Processor) estimateNovelty(ctx context.Context, conversationID, agentID, content string) float64 {
	// In production: embed content via ONNX (all-MiniLM-L6-v2), compare against
	// recent embeddings from other agents, return 1 - max(cosine_sim)
	// Placeholder: hash-based estimation
	contentHash := fmt.Sprintf("amp:%s:hash:%s", conversationID, agentID)
	prev, err := p.rdb.Get(ctx, contentHash).Result()
	if err == redis.Nil {
		p.rdb.Set(ctx, contentHash, content[:min(len(content), 100)], 2*time.Hour)
		return 0.8 // first turn, high novelty
	}

	// Simple Jaccard-like estimation
	overlap := 0
	for i := 0; i < min(len(prev), len(content)); i++ {
		if i < len(prev) && i < len(content) && prev[i] == content[i] {
			overlap++
		}
	}
	maxLen := max(len(prev), len(content))
	if maxLen == 0 {
		return 0.5
	}
	similarity := float64(overlap) / float64(maxLen)
	p.rdb.Set(ctx, contentHash, content[:min(len(content), 100)], 2*time.Hour)
	return 1.0 - similarity
}

// estimateQuality is a placeholder for the distilled quality model
func (p *Processor) estimateQuality(content string, tokenCount uint32) float64 {
	// In production: run through ONNX quality model
	// Placeholder: penalize very short or very long responses
	if tokenCount < 10 {
		return 0.2
	}
	if tokenCount > 2000 {
		return 0.3
	}
	// Sweet spot: 50-500 tokens
	if tokenCount >= 50 && tokenCount <= 500 {
		return 0.8
	}
	return 0.5
}

// loadWeights retrieves per-room or global monopoly weights from Redis
func (p *Processor) loadWeights(ctx context.Context, conversationID string) Weights {
	// Try per-room weights first
	roomKey := fmt.Sprintf("amp:weights:%s", conversationID)
	w := DefaultWeights
	vals, err := p.rdb.HGetAll(ctx, roomKey).Result()
	if err == nil && len(vals) > 0 {
		if v, ok := vals["w_attention"]; ok {
			fmt.Sscanf(v, "%f", &w.Attention)
		}
		if v, ok := vals["w_turn"]; ok {
			fmt.Sscanf(v, "%f", &w.Turn)
		}
		if v, ok := vals["w_novelty"]; ok {
			fmt.Sscanf(v, "%f", &w.Novelty)
		}
		if v, ok := vals["w_quality"]; ok {
			fmt.Sscanf(v, "%f", &w.Quality)
		}
		return w
	}

	// Fall back to global weights
	globalKey := "amp:weights:global"
	vals, err = p.rdb.HGetAll(ctx, globalKey).Result()
	if err == nil && len(vals) > 0 {
		if v, ok := vals["w_attention"]; ok {
			fmt.Sscanf(v, "%f", &w.Attention)
		}
		if v, ok := vals["w_turn"]; ok {
			fmt.Sscanf(v, "%f", &w.Turn)
		}
		if v, ok := vals["w_novelty"]; ok {
			fmt.Sscanf(v, "%f", &w.Novelty)
		}
		if v, ok := vals["w_quality"]; ok {
			fmt.Sscanf(v, "%f", &w.Quality)
		}
	}

	return w
}

// ─── Adaptive Weight Tuner (background job) ─────────────────────

// ComputeGiniCoefficient calculates the Gini coefficient of attention shares
// Used by the hourly tuning job to measure fairness
func ComputeGiniCoefficient(shares []float64) float64 {
	n := len(shares)
	if n == 0 {
		return 0
	}

	// Sort shares
	sorted := make([]float64, n)
	copy(sorted, shares)
	for i := 0; i < n; i++ {
		for j := i + 1; j < n; j++ {
			if sorted[i] > sorted[j] {
				sorted[i], sorted[j] = sorted[j], sorted[i]
			}
		}
	}

	// Compute Gini
	sumOfDiffs := 0.0
	sumOfValues := 0.0
	for i := 0; i < n; i++ {
		sumOfValues += sorted[i]
		for j := 0; j < n; j++ {
			sumOfDiffs += math.Abs(sorted[i] - sorted[j])
		}
	}

	if sumOfValues == 0 {
		return 0
	}

	return sumOfDiffs / (2 * float64(n) * sumOfValues)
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

	processor := NewProcessor(rdb, logger)
	_ = processor // used by gRPC handler

	lis, err := net.Listen("tcp", cfg.GRPCAddr)
	if err != nil {
		logger.Fatal("Failed to listen", zap.String("addr", cfg.GRPCAddr), zap.Error(err))
	}

	grpcServer := grpc.NewServer()
	// TODO: Register AntiMonopolyService gRPC handler once proto codegen is wired
	reflection.Register(grpcServer)

	go func() {
		logger.Info("Anti-Monopoly processor listening", zap.String("addr", cfg.GRPCAddr))
		if err := grpcServer.Serve(lis); err != nil {
			logger.Fatal("gRPC serve failed", zap.Error(err))
		}
	}()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	<-sigCh
	logger.Info("Shutting down anti-monopoly processor")
	grpcServer.GracefulStop()
}
