package chat

import (
	"errors"
	"strconv"
)

// PostgresPoolConfig is a process-local connection budget, not a cluster-wide
// limit. Explicitly allowing zero idle connections is useful for experiments.
type PostgresPoolConfig struct {
	MaxOpen int
	MaxIdle int
}

func DefaultPostgresPoolConfig() PostgresPoolConfig {
	return PostgresPoolConfig{MaxOpen: 20, MaxIdle: 5}
}

func (p PostgresPoolConfig) Validate() error {
	if p.MaxOpen < 1 || p.MaxOpen > 100 {
		return errors.New("PULSE_DB_MAX_OPEN_CONNS must be between 1 and 100")
	}
	if p.MaxIdle < 0 || p.MaxIdle > p.MaxOpen {
		return errors.New("PULSE_DB_MAX_IDLE_CONNS must be between 0 and max open connections")
	}
	return nil
}

func ParsePostgresPoolConfig(open, idle string) (PostgresPoolConfig, error) {
	p := DefaultPostgresPoolConfig()
	var err error
	if open != "" {
		p.MaxOpen, err = strconv.Atoi(open)
		if err != nil || strconv.Itoa(p.MaxOpen) != open {
			return PostgresPoolConfig{}, errors.New("invalid PULSE_DB_MAX_OPEN_CONNS")
		}
	}
	// An explicitly smaller budget should work without a second setting.
	p.MaxIdle = min(p.MaxIdle, p.MaxOpen)
	if idle != "" {
		p.MaxIdle, err = strconv.Atoi(idle)
		if err != nil || strconv.Itoa(p.MaxIdle) != idle {
			return PostgresPoolConfig{}, errors.New("invalid PULSE_DB_MAX_IDLE_CONNS")
		}
	}
	if err := p.Validate(); err != nil {
		return PostgresPoolConfig{}, err
	}
	return p, nil
}
