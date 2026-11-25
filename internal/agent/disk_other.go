//go:build !windows && !linux && !darwin && !freebsd

package agent

import "errors"

func diskFree(string) (int64, error) {
	return 0, errors.New("disk telemetry is unavailable on this host")
}
