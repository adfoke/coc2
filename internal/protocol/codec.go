package protocol

import (
	"encoding/json"
	"fmt"
	"time"
	"unicode/utf8"
	"unsafe"

	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"coc2/internal/protocol/pb"
)

// BinaryWireVersion is the protobuf framing version advertised by AgentHello
// and understood by this build. A peer advertising 0 (or predating the field)
// stays on the legacy JSON text protocol.
const BinaryWireVersion = uint32(1)

// JSON encoding (legacy) ----------------------------------------------------

func MarshalMessage(msgType string, payload any) ([]byte, error) {
	raw, err := json.Marshal(payload)
	if err != nil {
		return nil, err
	}

	return json.Marshal(Envelope{
		Type:    msgType,
		Payload: raw,
	})
}

func UnmarshalPayload[T any](env Envelope) (T, error) {
	var out T
	err := json.Unmarshal(env.Payload, &out)
	return out, err
}

// Protobuf <-> domain conversion -------------------------------------------
//
// The pb package is a wire-only representation (decision A1). Domain structs
// remain the in-memory currency everywhere else, so this file is the single
// translate boundary. Timestamps are normalised to UTC on the way out and
// truncated to nanosecond precision by the Timestamp round-trip.

func toProtoTime(t time.Time) *timestamppb.Timestamp {
	if t.IsZero() {
		return nil
	}
	return timestamppb.New(t.UTC())
}

func fromProtoTime(t *timestamppb.Timestamp) time.Time {
	if t == nil {
		return time.Time{}
	}
	return t.AsTime()
}

// stringToReadOnlyBytes returns a zero-copy byte view of s for constructing a
// short-lived proto.Message that is marshaled immediately and discarded. The
// returned slice must never be mutated or retained past MarshalAppend.
func stringToReadOnlyBytes(s string) []byte {
	if len(s) == 0 {
		return nil
	}
	return unsafe.Slice(unsafe.StringData(s), len(s))
}

func taskToProto(t Task) *pb.Task {
	return &pb.Task{
		Id:          t.ID,
		AgentId:     t.AgentID,
		Type:        t.Type,
		Command:     stringToReadOnlyBytes(t.Command),
		TimeoutSecs: int32(t.TimeoutSecs),
		Priority:    int32(t.Priority),
		CreatedAt:   toProtoTime(t.CreatedAt),
	}
}

func taskFromProto(p *pb.Task) Task {
	return Task{
		ID:          p.Id,
		AgentID:     p.AgentId,
		Type:        p.Type,
		Command:     string(p.Command),
		TimeoutSecs: int(p.TimeoutSecs),
		Priority:    int(p.Priority),
		CreatedAt:   fromProtoTime(p.CreatedAt),
	}
}

func tasksToProto(tasks []Task) []*pb.Task {
	out := make([]*pb.Task, len(tasks))
	for i, t := range tasks {
		out[i] = taskToProto(t)
	}
	return out
}

func tasksFromProto(tasks []*pb.Task) []Task {
	out := make([]Task, len(tasks))
	for i, t := range tasks {
		out[i] = taskFromProto(t)
	}
	return out
}

func codecFor(msgType string) (toProto func(any) (proto.Message, error), fromProto func(proto.Message) (any, error), ok bool) {
	switch msgType {
	case TypeHello:
		return func(v any) (proto.Message, error) {
				m, ok := v.(AgentHello)
				if !ok {
					return nil, errType(msgType, v)
				}
				return &pb.AgentHello{
					AgentId: m.AgentID, Token: m.Token, Hostname: m.Hostname,
					Os: m.OS, Arch: m.Arch, IpAddrs: m.IPAddrs, Tags: m.Tags,
					Fingerprint: m.Fingerprint, Version: m.Version,
					ConnectedAt: toProtoTime(m.ConnectedAt), ProtoVersion: m.ProtoVersion,
				}, nil
			}, func(pm proto.Message) (any, error) {
				m, ok := pm.(*pb.AgentHello)
				if !ok {
					return nil, errType(msgType, pm)
				}
				return AgentHello{
					AgentID: m.AgentId, Token: m.Token, Hostname: m.Hostname,
					OS: m.Os, Arch: m.Arch, IPAddrs: m.IpAddrs, Tags: m.Tags,
					Fingerprint: m.Fingerprint, Version: m.Version,
					ConnectedAt: fromProtoTime(m.ConnectedAt), ProtoVersion: m.ProtoVersion,
				}, nil
			}, true
	case TypeHelloAck:
		return func(v any) (proto.Message, error) {
				m, ok := v.(HelloAck)
				if !ok {
					return nil, errType(msgType, v)
				}
				return &pb.HelloAck{
					ServerTime: toProtoTime(m.ServerTime), AgentId: m.AgentID,
					PendingTasks: tasksToProto(m.PendingTasks),
				}, nil
			}, func(pm proto.Message) (any, error) {
				m, ok := pm.(*pb.HelloAck)
				if !ok {
					return nil, errType(msgType, pm)
				}
				return HelloAck{
					ServerTime: fromProtoTime(m.ServerTime), AgentID: m.AgentId,
					PendingTasks: tasksFromProto(m.PendingTasks),
				}, nil
			}, true
	case TypeHeartbeat:
		return func(v any) (proto.Message, error) {
				m, ok := v.(Heartbeat)
				if !ok {
					return nil, errType(msgType, v)
				}
				return &pb.Heartbeat{AgentId: m.AgentID, Timestamp: toProtoTime(m.Timestamp)}, nil
			}, func(pm proto.Message) (any, error) {
				m, ok := pm.(*pb.Heartbeat)
				if !ok {
					return nil, errType(msgType, pm)
				}
				return Heartbeat{AgentID: m.AgentId, Timestamp: fromProtoTime(m.Timestamp)}, nil
			}, true
	case TypeMetricsReport:
		return func(v any) (proto.Message, error) {
				m, ok := v.(MetricsReport)
				if !ok {
					return nil, errType(msgType, v)
				}
				return &pb.MetricsReport{
					AgentId: m.AgentID, Timestamp: toProtoTime(m.Timestamp),
					UptimeSecs: m.UptimeSecs, CpuCount: int32(m.CPUCount),
					Goroutines: int32(m.Goroutines), ProcessMemoryBytes: m.ProcessMemoryBytes,
					RootDiskTotalBytes: m.RootDiskTotalBytes, RootDiskFreeBytes: m.RootDiskFreeBytes,
				}, nil
			}, func(pm proto.Message) (any, error) {
				m, ok := pm.(*pb.MetricsReport)
				if !ok {
					return nil, errType(msgType, pm)
				}
				return MetricsReport{
					AgentID: m.AgentId, Timestamp: fromProtoTime(m.Timestamp),
					UptimeSecs: m.UptimeSecs, CPUCount: int(m.CpuCount),
					Goroutines: int(m.Goroutines), ProcessMemoryBytes: m.ProcessMemoryBytes,
					RootDiskTotalBytes: m.RootDiskTotalBytes, RootDiskFreeBytes: m.RootDiskFreeBytes,
				}, nil
			}, true
	case TypeTaskDispatch:
		return func(v any) (proto.Message, error) {
				m, ok := v.(Task)
				if !ok {
					return nil, errType(msgType, v)
				}
				return taskToProto(m), nil
			}, func(pm proto.Message) (any, error) {
				m, ok := pm.(*pb.Task)
				if !ok {
					return nil, errType(msgType, pm)
				}
				return taskFromProto(m), nil
			}, true
	case TypeTaskAck:
		return func(v any) (proto.Message, error) {
				m, ok := v.(TaskAck)
				if !ok {
					return nil, errType(msgType, v)
				}
				return &pb.TaskAck{TaskId: m.TaskID, AgentId: m.AgentID, ReceivedAt: toProtoTime(m.ReceivedAt)}, nil
			}, func(pm proto.Message) (any, error) {
				m, ok := pm.(*pb.TaskAck)
				if !ok {
					return nil, errType(msgType, pm)
				}
				return TaskAck{TaskID: m.TaskId, AgentID: m.AgentId, ReceivedAt: fromProtoTime(m.ReceivedAt)}, nil
			}, true
	case TypeTaskCancel:
		return func(v any) (proto.Message, error) {
				m, ok := v.(TaskCancel)
				if !ok {
					return nil, errType(msgType, v)
				}
				return &pb.TaskCancel{TaskId: m.TaskID, AgentId: m.AgentID, RequestedAt: toProtoTime(m.RequestedAt)}, nil
			}, func(pm proto.Message) (any, error) {
				m, ok := pm.(*pb.TaskCancel)
				if !ok {
					return nil, errType(msgType, pm)
				}
				return TaskCancel{TaskID: m.TaskId, AgentID: m.AgentId, RequestedAt: fromProtoTime(m.RequestedAt)}, nil
			}, true
	case TypeTaskResult:
		return func(v any) (proto.Message, error) {
				m, ok := v.(TaskResult)
				if !ok {
					return nil, errType(msgType, v)
				}
				return &pb.TaskResult{
					TaskId: m.TaskID, AgentId: m.AgentID, Status: m.Status,
					ExitCode: int32(m.ExitCode), Stdout: stringToReadOnlyBytes(m.Stdout), Stderr: stringToReadOnlyBytes(m.Stderr),
					DurationMs: m.DurationMS, CompletedAt: toProtoTime(m.CompletedAt),
				}, nil
			}, func(pm proto.Message) (any, error) {
				m, ok := pm.(*pb.TaskResult)
				if !ok {
					return nil, errType(msgType, pm)
				}
				return TaskResult{
					TaskID: m.TaskId, AgentID: m.AgentId, Status: m.Status,
					ExitCode: int(m.ExitCode), Stdout: string(m.Stdout), Stderr: string(m.Stderr),
					DurationMS: m.DurationMs, CompletedAt: fromProtoTime(m.CompletedAt),
				}, nil
			}, true
	case TypeFileTransferStart:
		return func(v any) (proto.Message, error) {
				m, ok := v.(FileTransferStart)
				if !ok {
					return nil, errType(msgType, v)
				}
				return &pb.FileTransferStart{
					TransferId: m.TransferID, AgentId: m.AgentID, Direction: m.Direction,
					LocalPath: m.LocalPath, RemotePath: m.RemotePath, Size: m.Size,
					Offset: m.Offset, ChunkSize: int32(m.ChunkSize), ChecksumSha256: m.ChecksumSHA256,
					RequestedAt: toProtoTime(m.RequestedAt),
				}, nil
			}, func(pm proto.Message) (any, error) {
				m, ok := pm.(*pb.FileTransferStart)
				if !ok {
					return nil, errType(msgType, pm)
				}
				return FileTransferStart{
					TransferID: m.TransferId, AgentID: m.AgentId, Direction: m.Direction,
					LocalPath: m.LocalPath, RemotePath: m.RemotePath, Size: m.Size,
					Offset: m.Offset, ChunkSize: int(m.ChunkSize), ChecksumSHA256: m.ChecksumSha256,
					RequestedAt: fromProtoTime(m.RequestedAt),
				}, nil
			}, true
	case TypeFileTransferChunk:
		return func(v any) (proto.Message, error) {
				m, ok := v.(FileTransferChunk)
				if !ok {
					return nil, errType(msgType, v)
				}
				return &pb.FileTransferChunk{TransferId: m.TransferID, Seq: int32(m.Seq), Data: m.Data}, nil
			}, func(pm proto.Message) (any, error) {
				m, ok := pm.(*pb.FileTransferChunk)
				if !ok {
					return nil, errType(msgType, pm)
				}
				return FileTransferChunk{TransferID: m.TransferId, Seq: int(m.Seq), Data: m.Data}, nil
			}, true
	case TypeFileTransferResume:
		return func(v any) (proto.Message, error) {
				m, ok := v.(FileTransferResume)
				if !ok {
					return nil, errType(msgType, v)
				}
				return &pb.FileTransferResume{TransferId: m.TransferID, AgentId: m.AgentID, Offset: m.Offset}, nil
			}, func(pm proto.Message) (any, error) {
				m, ok := pm.(*pb.FileTransferResume)
				if !ok {
					return nil, errType(msgType, pm)
				}
				return FileTransferResume{TransferID: m.TransferId, AgentID: m.AgentId, Offset: m.Offset}, nil
			}, true
	case TypeFileTransferCancel:
		return func(v any) (proto.Message, error) {
				m, ok := v.(FileTransferCancel)
				if !ok {
					return nil, errType(msgType, v)
				}
				return &pb.FileTransferCancel{TransferId: m.TransferID, AgentId: m.AgentID, RequestedAt: toProtoTime(m.RequestedAt)}, nil
			}, func(pm proto.Message) (any, error) {
				m, ok := pm.(*pb.FileTransferCancel)
				if !ok {
					return nil, errType(msgType, pm)
				}
				return FileTransferCancel{TransferID: m.TransferId, AgentID: m.AgentId, RequestedAt: fromProtoTime(m.RequestedAt)}, nil
			}, true
	case TypeFileTransferDone:
		return func(v any) (proto.Message, error) {
				m, ok := v.(FileTransferDone)
				if !ok {
					return nil, errType(msgType, v)
				}
				return &pb.FileTransferDone{
					TransferId: m.TransferID, AgentId: m.AgentID, Direction: m.Direction,
					Status: m.Status, Message: m.Message, Size: m.Size,
					ChecksumSha256: m.ChecksumSHA256, CompletedAt: toProtoTime(m.CompletedAt),
				}, nil
			}, func(pm proto.Message) (any, error) {
				m, ok := pm.(*pb.FileTransferDone)
				if !ok {
					return nil, errType(msgType, pm)
				}
				return FileTransferDone{
					TransferID: m.TransferId, AgentID: m.AgentId, Direction: m.Direction,
					Status: m.Status, Message: m.Message, Size: m.Size,
					ChecksumSHA256: m.ChecksumSha256, CompletedAt: fromProtoTime(m.CompletedAt),
				}, nil
			}, true
	case TypeError:
		return func(v any) (proto.Message, error) {
				m, ok := v.(ErrorMessage)
				if !ok {
					return nil, errType(msgType, v)
				}
				return &pb.ErrorMessage{Code: m.Code, Message: m.Message}, nil
			}, func(pm proto.Message) (any, error) {
				m, ok := pm.(*pb.ErrorMessage)
				if !ok {
					return nil, errType(msgType, pm)
				}
				return ErrorMessage{Code: m.Code, Message: m.Message}, nil
			}, true
	default:
		return nil, nil, false
	}
}

// errType reports a payload whose Go type does not match the envelope's
// message type. It is the checked replacement for the unchecked type
// assertions this codec used to rely on: the invariant "the caller passes the
// payload type matching msgType" is real but implicit, and a failed assertion
// would take down the whole process instead of failing one message.
func errType(msgType string, got any) error {
	return fmt.Errorf("wire: payload for %q is %T", msgType, got)
}

func newProtoMessage(msgType string) (proto.Message, bool) {
	switch msgType {
	case TypeHello:
		return &pb.AgentHello{}, true
	case TypeHelloAck:
		return &pb.HelloAck{}, true
	case TypeHeartbeat:
		return &pb.Heartbeat{}, true
	case TypeMetricsReport:
		return &pb.MetricsReport{}, true
	case TypeTaskDispatch:
		return &pb.Task{}, true
	case TypeTaskAck:
		return &pb.TaskAck{}, true
	case TypeTaskCancel:
		return &pb.TaskCancel{}, true
	case TypeTaskResult:
		return &pb.TaskResult{}, true
	case TypeFileTransferStart:
		return &pb.FileTransferStart{}, true
	case TypeFileTransferChunk:
		return &pb.FileTransferChunk{}, true
	case TypeFileTransferResume:
		return &pb.FileTransferResume{}, true
	case TypeFileTransferCancel:
		return &pb.FileTransferCancel{}, true
	case TypeFileTransferDone:
		return &pb.FileTransferDone{}, true
	case TypeError:
		return &pb.ErrorMessage{}, true
	default:
		return nil, false
	}
}

// AppendBinaryEnvelope appends the protobuf WireEnvelope encoding of
// (msgType, payload) to dst and returns the extended slice. Writing the outer
// WireEnvelope header directly with protowire and marshaling the inner message
// in-place avoids allocating an intermediate marshaled body buffer.
func AppendBinaryEnvelope(dst []byte, msgType string, payload any) ([]byte, error) {
	to, _, ok := codecFor(msgType)
	if !ok {
		return nil, fmt.Errorf("wire: no proto codec for %q", msgType)
	}
	pm, err := to(payload)
	if err != nil {
		return nil, err
	}
	bodySize := proto.Size(pm)

	// pb.WireEnvelope { string type = 1; bytes payload = 2; }
	totalSize := 0
	if len(msgType) > 0 {
		totalSize += protowire.SizeTag(1) + protowire.SizeBytes(len(msgType))
	}
	if bodySize > 0 {
		totalSize += protowire.SizeTag(2) + protowire.SizeBytes(bodySize)
	}

	if cap(dst)-len(dst) < totalSize {
		grown := make([]byte, len(dst), len(dst)+totalSize)
		copy(grown, dst)
		dst = grown
	}

	if len(msgType) > 0 {
		dst = protowire.AppendTag(dst, 1, protowire.BytesType)
		dst = protowire.AppendString(dst, msgType)
	}
	if bodySize > 0 {
		dst = protowire.AppendTag(dst, 2, protowire.BytesType)
		dst = protowire.AppendVarint(dst, uint64(bodySize))
		payloadStart := len(dst)
		dst, err = proto.MarshalOptions{}.MarshalAppend(dst, pm)
		if err != nil {
			return nil, err
		}
		if len(dst)-payloadStart != bodySize {
			return nil, fmt.Errorf("wire: %s body size mismatch: marshaled %d, expected %d", msgType, len(dst)-payloadStart, bodySize)
		}
	}
	return dst, nil
}

// MarshalBinaryEnvelope encodes a domain payload into a protobuf WireEnvelope.
func MarshalBinaryEnvelope(msgType string, payload any) ([]byte, error) {
	return AppendBinaryEnvelope(nil, msgType, payload)
}

// parseWireEnvelope decodes pb.WireEnvelope without copying its payload bytes,
// returning payload as a sub-slice of raw.
func parseWireEnvelope(raw []byte) (string, []byte, error) {
	var msgType string
	var payload []byte
	b := raw
	for len(b) > 0 {
		num, wtyp, n := protowire.ConsumeTag(b)
		if n < 0 {
			return "", nil, protowire.ParseError(n)
		}
		b = b[n:]
		switch {
		case num == 1 && wtyp == protowire.BytesType:
			v, n := protowire.ConsumeString(b)
			if n < 0 {
				return "", nil, protowire.ParseError(n)
			}
			if !utf8.ValidString(v) {
				return "", nil, fmt.Errorf("wire: invalid UTF-8 in envelope type")
			}
			msgType = v
			b = b[n:]
		case num == 2 && wtyp == protowire.BytesType:
			v, n := protowire.ConsumeBytes(b)
			if n < 0 {
				return "", nil, protowire.ParseError(n)
			}
			payload = v
			b = b[n:]
		default:
			n := protowire.ConsumeFieldValue(num, wtyp, b)
			if n < 0 {
				return "", nil, protowire.ParseError(n)
			}
			b = b[n:]
		}
	}
	return msgType, payload, nil
}

// unmarshalChunkBorrowed decodes pb.FileTransferChunk with Data aliasing
// payload (zero-copy). Callers must consume or copy Data before reusing raw.
func unmarshalChunkBorrowed(payload []byte) (FileTransferChunk, error) {
	var out FileTransferChunk
	b := payload
	for len(b) > 0 {
		num, wtyp, n := protowire.ConsumeTag(b)
		if n < 0 {
			return FileTransferChunk{}, protowire.ParseError(n)
		}
		b = b[n:]
		switch {
		case num == 1 && wtyp == protowire.BytesType:
			v, n := protowire.ConsumeString(b)
			if n < 0 {
				return FileTransferChunk{}, protowire.ParseError(n)
			}
			if !utf8.ValidString(v) {
				return FileTransferChunk{}, fmt.Errorf("wire: invalid UTF-8 in transfer_id")
			}
			out.TransferID = v
			b = b[n:]
		case num == 2 && wtyp == protowire.VarintType:
			v, n := protowire.ConsumeVarint(b)
			if n < 0 {
				return FileTransferChunk{}, protowire.ParseError(n)
			}
			out.Seq = int(int32(v))
			b = b[n:]
		case num == 3 && wtyp == protowire.BytesType:
			v, n := protowire.ConsumeBytes(b)
			if n < 0 {
				return FileTransferChunk{}, protowire.ParseError(n)
			}
			out.Data = v
			b = b[n:]
		default:
			n := protowire.ConsumeFieldValue(num, wtyp, b)
			if n < 0 {
				return FileTransferChunk{}, protowire.ParseError(n)
			}
			b = b[n:]
		}
	}
	return out, nil
}

// UnmarshalBinaryEnvelope decodes a protobuf WireEnvelope into the domain
// payload for its type. Returned payloads own their backing memory and are
// safe to retain even if raw is later reused.
func UnmarshalBinaryEnvelope(raw []byte) (string, any, error) {
	return unmarshalBinaryEnvelope(raw, false)
}

// UnmarshalBinaryEnvelopeBorrowed behaves like UnmarshalBinaryEnvelope except
// that FileTransferChunk.Data may alias raw to avoid a full-chunk copy on the
// hot file-transfer path. Callers must consume or copy Data before mutating or
// reusing raw.
func UnmarshalBinaryEnvelopeBorrowed(raw []byte) (string, any, error) {
	return unmarshalBinaryEnvelope(raw, true)
}

func unmarshalBinaryEnvelope(raw []byte, borrowChunk bool) (string, any, error) {
	msgType, payload, err := parseWireEnvelope(raw)
	if err != nil {
		return "", nil, err
	}
	if borrowChunk && msgType == TypeFileTransferChunk {
		chunk, err := unmarshalChunkBorrowed(payload)
		if err != nil {
			return msgType, nil, err
		}
		return msgType, chunk, nil
	}
	pm, ok := newProtoMessage(msgType)
	if !ok {
		return msgType, nil, fmt.Errorf("wire: unknown type %q", msgType)
	}
	if err := (proto.UnmarshalOptions{DiscardUnknown: true}).Unmarshal(payload, pm); err != nil {
		return msgType, nil, err
	}
	_, from, ok := codecFor(msgType)
	if !ok {
		return msgType, nil, fmt.Errorf("wire: no proto decoder for %q", msgType)
	}
	decoded, err := from(pm)
	if err != nil {
		return msgType, nil, err
	}
	return msgType, decoded, nil
}
