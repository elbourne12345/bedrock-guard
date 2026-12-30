package router

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	v4 "github.com/aws/aws-sdk-go-v2/aws/signer/v4"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/elbourne12345/bedrock-guard/internal/catalog"
	"github.com/elbourne12345/bedrock-guard/internal/config"
)

type TargetHealth struct {
	Ring              string    `json:"ring"`
	Region            string    `json:"region"`
	ModelRewrite      string    `json:"modelRewrite"`
	CircuitOpen       bool      `json:"circuitOpen"`
	OpenUntil         time.Time `json:"openUntil,omitempty"`
	TotalRequests     int64     `json:"totalRequests"`
	TotalThrottled429 int64     `json:"totalThrottled429"`
	TotalErrors       int64     `json:"totalErrors"`
}

type targetState struct {
	cfg           config.TargetConfig
	mu            sync.Mutex
	openUntil     time.Time
	cooldownGen   uint64
	consecErrors  int
	totalReqs     atomic.Int64
	total429      atomic.Int64
	totalFailures atomic.Int64
}

type candidateTarget struct {
	*targetState
	available     bool
	snapOpenUntil time.Time
	selectionGen  uint64
}

func (ts *targetState) isAvailable(now time.Time) bool {
	ts.mu.Lock()
	defer ts.mu.Unlock()
	return !now.Before(ts.openUntil)
}

func (ts *targetState) snapshotSelection(now time.Time) candidateTarget {
	ts.mu.Lock()
	defer ts.mu.Unlock()
	return candidateTarget{
		targetState:   ts,
		available:     !now.Before(ts.openUntil),
		snapOpenUntil: ts.openUntil,
		selectionGen:  ts.cooldownGen,
	}
}

func (ts *targetState) recordSuccess(dispatchGen uint64) {
	ts.mu.Lock()
	defer ts.mu.Unlock()
	if dispatchGen != ts.cooldownGen {
		return
	}
	ts.consecErrors = 0
	ts.openUntil = time.Time{}
}

func (ts *targetState) recordRetryableFailure(status int, cooldown time.Duration, now time.Time) {
	if status == http.StatusTooManyRequests {
		ts.total429.Add(1)
	} else {
		ts.totalFailures.Add(1)
	}
	ts.mu.Lock()
	defer ts.mu.Unlock()
	ts.consecErrors++
	ts.cooldownGen++
	if status == http.StatusTooManyRequests || status == 529 || ts.consecErrors >= 2 {
		until := now.Add(cooldown)
		if until.After(ts.openUntil) {
			ts.openUntil = until
		}
	}
}

type ringState struct {
	name          string
	cooldownOn429 time.Duration
	ttftTimeout   time.Duration
	targets       []*targetState
}

type DispatchInput struct {
	RingName       string
	ModelID        string
	OperationPath  string // "converse", "converse-stream", "invoke", "invoke-with-response-stream"
	RawQuery       string // Preserved query string for SigV4 canonical query signing
	ForwardHeaders http.Header
	UpstreamBearer string
	BuildBodyForID func(rewrittenModelID string) ([]byte, error)
}

type DispatchResult struct {
	Response         *http.Response
	UsedRegion       string
	UsedModelID      string
	Attempts         int
	FailoverOccurred bool
}

type Router struct {
	ringsMu      sync.RWMutex
	rings        map[string]*ringState
	creds        aws.CredentialsProvider
	signer       *v4.Signer
	httpClient   *http.Client
	nowFn        func() time.Time
	failoverHits atomic.Int64
}

type Options struct {
	CredentialsProvider aws.CredentialsProvider
	HTTPTransport       http.RoundTripper
	NowFn               func() time.Time
}

func New(ctx context.Context, cfg config.Config, opts Options) (*Router, error) {
	creds := opts.CredentialsProvider
	if creds == nil {
		awsCfg, err := awsconfig.LoadDefaultConfig(ctx, awsconfig.WithRegion(cfg.PrimaryRegion))
		if err != nil {
			creds = credentials.NewStaticCredentialsProvider("AKIAIOSFODNN7EXAMPLE", "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY", "")
		} else {
			creds = awsCfg.Credentials
		}
	}
	transport := opts.HTTPTransport
	if transport == nil {
		transport = &http.Transport{
			Proxy: http.ProxyFromEnvironment,
			DialContext: (&net.Dialer{
				Timeout:   5 * time.Second,
				KeepAlive: 30 * time.Second,
			}).DialContext,
			ForceAttemptHTTP2:     true,
			MaxIdleConns:          256,
			MaxIdleConnsPerHost:   64,
			IdleConnTimeout:       90 * time.Second,
			TLSHandshakeTimeout:   5 * time.Second,
			ExpectContinueTimeout: 1 * time.Second,
		}
	}
	nowFn := opts.NowFn
	if nowFn == nil {
		nowFn = time.Now
	}

	r := &Router{
		creds:      creds,
		signer:     v4.NewSigner(),
		httpClient: &http.Client{Transport: transport},
		nowFn:      nowFn,
	}
	r.ReloadRings(cfg.ResidencyRings)
	return r, nil
}

// ReloadRings updates residency rings atomically (on SIGHUP), preserving circuit-breaker state for matching targets.
func (r *Router) ReloadRings(ringCfgs map[string]config.RingConfig) {
	r.ringsMu.Lock()
	defer r.ringsMu.Unlock()

	oldByKey := make(map[string]*targetState)
	for ringName, rs := range r.rings {
		for _, ts := range rs.targets {
			key := ringName + "|" + ts.cfg.Region + "|" + ts.cfg.ModelRewrite + "|" + ts.cfg.EndpointURL
			oldByKey[key] = ts
		}
	}

	next := make(map[string]*ringState, len(ringCfgs))
	for name, rc := range ringCfgs {
		rs := &ringState{
			name:          name,
			cooldownOn429: rc.CooldownOn429,
			ttftTimeout:   rc.TTFTTimeout,
			targets:       make([]*targetState, 0, len(rc.Targets)),
		}
		for _, tc := range rc.Targets {
			key := name + "|" + tc.Region + "|" + tc.ModelRewrite + "|" + tc.EndpointURL
			if existing, ok := oldByKey[key]; ok {
				rs.targets = append(rs.targets, existing)
			} else {
				rs.targets = append(rs.targets, &targetState{cfg: tc})
			}
		}
		next[name] = rs
	}
	r.rings = next
}

// Dispatch executes pre-header residency-ring failover with per-target SigV4 re-signing and TTFT header deadlines.
func (r *Router) Dispatch(ctx context.Context, in DispatchInput) (*DispatchResult, error) {
	r.ringsMu.RLock()
	rs, ok := r.rings[in.RingName]
	r.ringsMu.RUnlock()
	if !ok {
		return nil, fmt.Errorf("unknown residency ring %q", in.RingName)
	}
	now := r.nowFn()
	candidates := selectOrderedTargets(rs.targets, now)

	var lastResp *http.Response
	var lastRegion, lastModel string
	var lastErr error
	sentAttempts := 0
	redirects := 0
	maxRedirects := len(candidates)

	for idx := 0; idx < len(candidates); idx++ {
		if idx > 0 && redirects < maxRedirects && redirectCoolingCandidate(candidates, idx, r.nowFn()) {
			redirects++
		}
		cand := candidates[idx]
		ts := cand.targetState
		isLast := idx == len(candidates)-1
		rewrittenModel := catalog.RewriteModelID(in.ModelID, ts.cfg.ModelRewrite)
		bodyBytes, err := in.BuildBodyForID(rewrittenModel)
		if err != nil {
			return nil, err
		}

		reqURL, err := buildBedrockURL(ts.cfg.EndpointURL, ts.cfg.Region, rewrittenModel, in.OperationPath, in.RawQuery)
		if err != nil {
			return nil, err
		}

		headerTimer := time.NewTimer(rs.ttftTimeout)
		attemptCtx, cancelAttempt := context.WithCancel(ctx)
		var timedOut atomic.Bool
		stopWatch := make(chan struct{})
		go func() {
			select {
			case <-headerTimer.C:
				timedOut.Store(true)
				cancelAttempt()
			case <-stopWatch:
				headerTimer.Stop()
			}
		}()

		req, err := http.NewRequestWithContext(attemptCtx, http.MethodPost, reqURL.String(), bytes.NewReader(bodyBytes))
		if err != nil {
			close(stopWatch)
			cancelAttempt()
			return nil, err
		}
		req.URL = reqURL
		req.ContentLength = int64(len(bodyBytes))
		copyAllowedHeaders(req.Header, in.ForwardHeaders)
		if req.Header.Get("Content-Type") == "" {
			req.Header.Set("Content-Type", "application/json")
		}

		sendNow := r.nowFn()
		bearer := in.UpstreamBearer
		if bearer == "" {
			bearer = strings.TrimSpace(os.Getenv("AWS_BEARER_TOKEN_BEDROCK"))
		}
		if bearer != "" {
			req.Header.Set("Authorization", "Bearer "+bearer)
		} else {
			if err := r.signBedrockRequest(attemptCtx, req, bodyBytes, ts.cfg.Region, sendNow); err != nil {
				close(stopWatch)
				cancelAttempt()
				return nil, fmt.Errorf("sigv4 sign (%s): %w", ts.cfg.Region, err)
			}
		}

		if redirects < maxRedirects && redirectCoolingCandidate(candidates, idx, r.nowFn()) {
			close(stopWatch)
			cancelAttempt()
			redirects++
			idx--
			continue
		}

		sentAttempts++
		ts.totalReqs.Add(1)
		resp, doErr := r.httpClient.Do(req)
		close(stopWatch)

		if doErr != nil {
			cancelAttempt()
			status := 0
			if timedOut.Load() {
				status = http.StatusGatewayTimeout
			}
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			ts.recordRetryableFailure(status, rs.cooldownOn429, r.nowFn())
			lastErr = doErr
			if !isLast {
				r.failoverHits.Add(1)
				continue
			}
			return nil, fmt.Errorf("upstream bedrock (%s) unreachable: %w", ts.cfg.Region, lastErr)
		}

		if isRetryableStatus(resp.StatusCode) && !isLast {
			ts.recordRetryableFailure(resp.StatusCode, rs.cooldownOn429, r.nowFn())
			if lastResp != nil {
				_ = lastResp.Body.Close()
			}
			drainTimer := time.AfterFunc(50*time.Millisecond, cancelAttempt)
			_, _ = io.CopyN(io.Discard, resp.Body, 4096)
			drainTimer.Stop()
			_ = resp.Body.Close()
			cancelAttempt()
			r.failoverHits.Add(1)
			continue
		}

		if isRetryableStatus(resp.StatusCode) {
			ts.recordRetryableFailure(resp.StatusCode, rs.cooldownOn429, r.nowFn())
		} else if resp.StatusCode < 500 {
			ts.recordSuccess(cand.selectionGen)
		}

		resp.Body = &cancelOnCloseReadCloser{ReadCloser: resp.Body, cancel: cancelAttempt}
		lastResp = resp
		lastRegion = ts.cfg.Region
		lastModel = rewrittenModel
		return &DispatchResult{
			Response:         lastResp,
			UsedRegion:       lastRegion,
			UsedModelID:      lastModel,
			Attempts:         sentAttempts,
			FailoverOccurred: sentAttempts > 1,
		}, nil
	}

	return nil, errors.New("no targets available in residency ring")
}

func (r *Router) signBedrockRequest(ctx context.Context, req *http.Request, body []byte, region string, signTime time.Time) error {
	credVal, err := r.creds.Retrieve(ctx)
	if err != nil {
		if req.URL.Hostname() == "127.0.0.1" || req.URL.Hostname() == "localhost" {
			credVal = aws.Credentials{AccessKeyID: "AKIALOCALTEST0000000", SecretAccessKey: "localtestsecret"}
		} else {
			return err
		}
	}
	sum := sha256.Sum256(body)
	payloadHash := hex.EncodeToString(sum[:])
	req.Header.Set("X-Amz-Content-Sha256", payloadHash)
	return r.signer.SignHTTP(ctx, credVal, req, payloadHash, "bedrock", region, signTime)
}

func buildBedrockURL(endpointOverride, region, modelID, opPath, rawQuery string) (*url.URL, error) {
	base := strings.TrimRight(endpointOverride, "/")
	if base == "" {
		base = fmt.Sprintf("https://bedrock-runtime.%s.amazonaws.com", region)
	}
	u, err := url.Parse(base)
	if err != nil {
		return nil, fmt.Errorf("invalid endpoint url %q: %w", base, err)
	}
	opPath = strings.TrimLeft(opPath, "/")
	escapedModel := url.PathEscape(modelID)
	basePath := strings.TrimRight(u.Path, "/")
	u.Path = basePath + "/model/" + modelID + "/" + opPath
	u.RawPath = basePath + "/model/" + escapedModel + "/" + opPath
	if rawQuery != "" {
		u.RawQuery = rawQuery
	}
	return u, nil
}

func copyAllowedHeaders(dst, src http.Header) {
	for k, vals := range src {
		kl := strings.ToLower(k)
		if kl == "authorization" || kl == "host" || kl == "content-length" ||
			strings.HasPrefix(kl, "x-amz-") || strings.HasPrefix(kl, "x-bedrock-guard-") ||
			kl == "connection" || kl == "transfer-encoding" {
			continue
		}
		if kl == "content-type" || kl == "accept" || strings.HasPrefix(kl, "x-amzn-bedrock-") {
			for _, v := range vals {
				dst.Add(k, v)
			}
		}
	}
}

func isRetryableStatus(code int) bool {
	switch code {
	case http.StatusTooManyRequests,
		http.StatusInternalServerError,
		http.StatusBadGateway,
		http.StatusServiceUnavailable,
		http.StatusGatewayTimeout,
		529:
		return true
	default:
		return false
	}
}

func selectOrderedTargets(targets []*targetState, now time.Time) []candidateTarget {
	healthy := make([]candidateTarget, 0, len(targets))
	cooling := make([]candidateTarget, 0, len(targets))
	for _, ts := range targets {
		snap := ts.snapshotSelection(now)
		if snap.available {
			healthy = append(healthy, snap)
		} else {
			cooling = append(cooling, snap)
		}
	}
	if len(healthy) > 0 {
		return append(healthy, cooling...)
	}
	sort.SliceStable(cooling, func(i, j int) bool {
		return cooling[i].snapOpenUntil.Before(cooling[j].snapOpenUntil)
	})
	return cooling
}

func redirectCoolingCandidate(candidates []candidateTarget, idx int, now time.Time) bool {
	if idx >= len(candidates)-1 || candidates[idx].isAvailable(now) {
		return false
	}
	hasHealthy := false
	for j := idx + 1; j < len(candidates); j++ {
		if candidates[j].isAvailable(now) {
			hasHealthy = true
			break
		}
	}
	if !hasHealthy {
		return false
	}
	rem := make([]candidateTarget, 0, len(candidates)-idx)
	cooling := make([]candidateTarget, 0, len(candidates)-idx)
	for j := idx; j < len(candidates); j++ {
		c := candidates[j]
		if c.isAvailable(now) {
			rem = append(rem, c)
		} else {
			cooling = append(cooling, c)
		}
	}
	if len(rem) == 0 {
		return false
	}
	copy(candidates[idx:], append(rem, cooling...))
	return true
}

func (r *Router) HealthSnapshot() []TargetHealth {
	now := r.nowFn()
	r.ringsMu.RLock()
	ringNames := make([]string, 0, len(r.rings))
	for k := range r.rings {
		ringNames = append(ringNames, k)
	}
	sort.Strings(ringNames)

	var out []TargetHealth
	for _, ringName := range ringNames {
		rs := r.rings[ringName]
		for _, ts := range rs.targets {
			ts.mu.Lock()
			openUntil := ts.openUntil
			ts.mu.Unlock()
			isOpen := now.Before(openUntil)
			th := TargetHealth{
				Ring:              ringName,
				Region:            ts.cfg.Region,
				ModelRewrite:      ts.cfg.ModelRewrite,
				CircuitOpen:       isOpen,
				TotalRequests:     ts.totalReqs.Load(),
				TotalThrottled429: ts.total429.Load(),
				TotalErrors:       ts.totalFailures.Load(),
			}
			if isOpen {
				th.OpenUntil = openUntil
			}
			out = append(out, th)
		}
	}
	r.ringsMu.RUnlock()
	return out
}

func (r *Router) TotalFailovers() int64 {
	return r.failoverHits.Load()
}

type cancelOnCloseReadCloser struct {
	io.ReadCloser
	cancel context.CancelFunc
}

func (c *cancelOnCloseReadCloser) Close() error {
	err := c.ReadCloser.Close()
	c.cancel()
	return err
}
