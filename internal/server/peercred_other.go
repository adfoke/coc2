//go:build !linux && !darwin

package server

import (
	"context"
	"net"
)

// withPeerCred is a no-op on platforms without Linux SO_PEERCRED or macOS
// LOCAL_PEERCRED support.
func withPeerCred(ctx context.Context, _ net.Conn) context.Context {
	return ctx
}
