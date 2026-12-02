package server

import "context"

type peerIDKey struct{}

// peerID identifies the process on the other end of a Unix socket
// connection. The credentials come from the kernel (SO_PEERCRED on Linux,
// LOCAL_PEERCRED/LOCAL_PEERPID on macOS), so they cannot be forged by the
// client — this is the entire "who did it" answer on the tokenless UDS plane.
type peerID struct {
	pid int
	uid int
	gid int
}

func peerFromContext(ctx context.Context) *peerID {
	if p, ok := ctx.Value(peerIDKey{}).(*peerID); ok {
		return p
	}
	return nil
}
