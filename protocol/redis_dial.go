package protocol

import (
	"crypto/tls"
	"errors"
	"strings"

	"github.com/redis/go-redis/v9"
)

// EnvRateLimitRedisURL configures an optional dedicated Redis (or comma-separated Redis Cluster
// seed list) for distributed rate limiters, offloading rate_limit.lua traffic from the core
// KBatch Redis primary.
const EnvRateLimitRedisURL = "KBATCH_RATE_LIMIT_REDIS_URL"

// DialRedisUniversal dials either a single Redis node (e.g. "redis://host:6379/0" or "host:6379")
// or a Redis Cluster when given comma-separated seed URLs/addresses (e.g.
// "redis://node1:6379,redis://node2:6379,redis://node3:6379").
func DialRedisUniversal(rawURL string) (redis.UniversalClient, error) {
	var parts []string
	for _, p := range strings.Split(rawURL, ",") {
		if s := strings.TrimSpace(p); s != "" {
			parts = append(parts, s)
		}
	}
	if len(parts) == 0 {
		return nil, errors.New("kbatch: empty redis url")
	}
	if len(parts) == 1 {
		if strings.Contains(parts[0], "://") {
			opt, err := redis.ParseURL(parts[0])
			if err != nil {
				return nil, err
			}
			return redis.NewClient(opt), nil
		}
		return redis.NewClient(&redis.Options{Addr: parts[0]}), nil
	}

	var (
		addrs    = make([]string, 0, len(parts))
		username string
		password string
		tlsCfg   *tls.Config
	)
	for _, p := range parts {
		if strings.Contains(p, "://") {
			opt, err := redis.ParseURL(p)
			if err != nil {
				return nil, err
			}
			addrs = append(addrs, opt.Addr)
			if username == "" && opt.Username != "" {
				username = opt.Username
			}
			if password == "" && opt.Password != "" {
				password = opt.Password
			}
			if tlsCfg == nil && opt.TLSConfig != nil {
				tlsCfg = opt.TLSConfig
			}
		} else {
			addrs = append(addrs, p)
		}
	}
	return redis.NewClusterClient(&redis.ClusterOptions{
		Addrs:     addrs,
		Username:  username,
		Password:  password,
		TLSConfig: tlsCfg,
	}), nil
}
