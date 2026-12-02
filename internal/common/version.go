package common

// Version is the build version reported by binaries and agent hello frames.
// Override at link time with:
//
//	go build -ldflags "-X coc2/internal/common.Version=vX.Y.Z"
var Version = "v0.4.0"
