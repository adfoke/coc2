package protocol

import (
	"bytes"
	"strings"
	"testing"
	"unsafe"

	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"

	"coc2/internal/protocol/pb"
)

func TestAppendBinaryEnvelopePreservesPrefixAndMatchesStandardProto(t *testing.T) {
	prefix := []byte("prefix:")
	for _, sample := range roundTripSamples() {
		sample := sample
		t.Run(sample.msgType, func(t *testing.T) {
			appended, err := AppendBinaryEnvelope(append([]byte(nil), prefix...), sample.msgType, sample.payload)
			if err != nil {
				t.Fatalf("AppendBinaryEnvelope(%s): %v", sample.msgType, err)
			}
			if !bytes.HasPrefix(appended, prefix) {
				t.Fatalf("prefix overwritten")
			}
			gotFrame := appended[len(prefix):]

			var env pb.WireEnvelope
			if err := proto.Unmarshal(gotFrame, &env); err != nil {
				t.Fatalf("standard proto.Unmarshal failed on AppendBinaryEnvelope output: %v", err)
			}
			if env.Type != sample.msgType {
				t.Fatalf("envelope type = %q, want %q", env.Type, sample.msgType)
			}

			gotType, decoded, err := UnmarshalBinaryEnvelope(gotFrame)
			if err != nil {
				t.Fatalf("UnmarshalBinaryEnvelope(%s): %v", sample.msgType, err)
			}
			if gotType != sample.msgType {
				t.Fatalf("type = %q, want %q", gotType, sample.msgType)
			}
			viaJSON := decodeJSONRoundTrip(t, sample.msgType, sample.payload)
			assertEqualDecoded(t, sample.msgType, sample.payload, viaJSON, decoded)
		})
	}
}

func TestUnmarshalBinaryEnvelopeBorrowedChunkZeroCopyAndOwnedIsolation(t *testing.T) {
	payload := bytes.Repeat([]byte{0xab, 0xcd, 0xef, 0x01}, 64*1024) // 256 KiB
	raw, err := MarshalBinaryEnvelope(TypeFileTransferChunk, FileTransferChunk{
		TransferID: "tx-borrow-1",
		Seq:        42,
		Data:       payload,
	})
	if err != nil {
		t.Fatalf("marshal chunk: %v", err)
	}

	// Borrowed path: Data aliases raw (zero copy).
	inBorrowed, err := DecodeFrameBorrowed(FrameBinary, raw)
	if err != nil {
		t.Fatalf("DecodeFrameBorrowed: %v", err)
	}
	borrowedChunk, err := PayloadOf[FileTransferChunk](inBorrowed)
	if err != nil {
		t.Fatalf("PayloadOf borrowed: %v", err)
	}
	if borrowedChunk.TransferID != "tx-borrow-1" || borrowedChunk.Seq != 42 || !bytes.Equal(borrowedChunk.Data, payload) {
		t.Fatalf("borrowed chunk mismatch: id=%q seq=%d len=%d", borrowedChunk.TransferID, borrowedChunk.Seq, len(borrowedChunk.Data))
	}
	rawStart := uintptr(unsafe.Pointer(&raw[0]))
	rawEnd := rawStart + uintptr(len(raw))
	dataStart := uintptr(unsafe.Pointer(&borrowedChunk.Data[0]))
	if dataStart < rawStart || dataStart >= rawEnd {
		t.Fatalf("expected borrowed chunk Data to alias raw buffer")
	}

	// Owned path: Data is copied so mutating raw cannot corrupt the decoded chunk.
	inOwned, err := DecodeFrame(FrameBinary, raw)
	if err != nil {
		t.Fatalf("DecodeFrame: %v", err)
	}
	ownedChunk, err := PayloadOf[FileTransferChunk](inOwned)
	if err != nil {
		t.Fatalf("PayloadOf owned: %v", err)
	}
	raw[len(raw)-1] ^= 0xff
	if !bytes.Equal(ownedChunk.Data, payload) {
		t.Fatalf("owned chunk was mutated when raw changed")
	}
}

func TestUnmarshalBinaryEnvelopeEdgeCases(t *testing.T) {
	// Duplicate fields (proto3 last-one-wins), unknown fields, and negative seq.
	var body []byte
	body = protowire.AppendTag(body, 1, protowire.BytesType)
	body = protowire.AppendString(body, "first-id")
	body = protowire.AppendTag(body, 99, protowire.VarintType) // unknown field
	body = protowire.AppendVarint(body, 12345)
	body = protowire.AppendTag(body, 1, protowire.BytesType)
	body = protowire.AppendString(body, "final-id")
	negSeq := int32(-3)
	body = protowire.AppendTag(body, 2, protowire.VarintType)
	body = protowire.AppendVarint(body, uint64(int64(negSeq)))
	body = protowire.AppendTag(body, 3, protowire.BytesType)
	body = protowire.AppendBytes(body, []byte("hello"))

	var env []byte
	env = protowire.AppendTag(env, 99, protowire.BytesType) // unknown outer field
	env = protowire.AppendBytes(env, []byte("ignored"))
	env = protowire.AppendTag(env, 1, protowire.BytesType)
	env = protowire.AppendString(env, TypeFileTransferChunk)
	env = protowire.AppendTag(env, 2, protowire.BytesType)
	env = protowire.AppendBytes(env, body)

	msgType, decoded, err := UnmarshalBinaryEnvelopeBorrowed(env)
	if err != nil {
		t.Fatalf("UnmarshalBinaryEnvelopeBorrowed: %v", err)
	}
	if msgType != TypeFileTransferChunk {
		t.Fatalf("msgType = %q", msgType)
	}
	chunk := decoded.(FileTransferChunk)
	if chunk.TransferID != "final-id" || chunk.Seq != -3 || string(chunk.Data) != "hello" {
		t.Fatalf("unexpected chunk: %+v", chunk)
	}

	// Invalid UTF-8 in envelope type must fail.
	var badType []byte
	badType = protowire.AppendTag(badType, 1, protowire.BytesType)
	badType = protowire.AppendBytes(badType, []byte{0xff, 0xfe})
	if _, _, err := UnmarshalBinaryEnvelope(badType); err == nil {
		t.Fatal("expected error for invalid UTF-8 envelope type")
	}

	// Invalid UTF-8 in borrowed chunk transfer_id must fail.
	var badChunkBody []byte
	badChunkBody = protowire.AppendTag(badChunkBody, 1, protowire.BytesType)
	badChunkBody = protowire.AppendBytes(badChunkBody, []byte{0xff, 0xfe})
	var badChunkEnv []byte
	badChunkEnv = protowire.AppendTag(badChunkEnv, 1, protowire.BytesType)
	badChunkEnv = protowire.AppendString(badChunkEnv, TypeFileTransferChunk)
	badChunkEnv = protowire.AppendTag(badChunkEnv, 2, protowire.BytesType)
	badChunkEnv = protowire.AppendBytes(badChunkEnv, badChunkBody)
	if _, _, err := UnmarshalBinaryEnvelopeBorrowed(badChunkEnv); err == nil {
		t.Fatal("expected error for invalid UTF-8 transfer_id")
	}
}

func TestBinaryCodecLowAllocationsOnLargePayloads(t *testing.T) {
	chunkData := bytes.Repeat([]byte{0x5a}, 256<<10) // 256 KiB
	chunk := FileTransferChunk{TransferID: "tx-alloc", Seq: 7, Data: chunkData}
	buf := make([]byte, 0, 300<<10)

	// Warm up.
	raw, err := AppendBinaryEnvelope(buf[:0], TypeFileTransferChunk, chunk)
	if err != nil {
		t.Fatalf("warm append: %v", err)
	}

	// Verify reused-buffer marshal does not allocate anywhere near chunk size.
	resMarshal := testing.Benchmark(func(b *testing.B) {
		b.ReportAllocs()
		dst := make([]byte, 0, 300<<10)
		for i := 0; i < b.N; i++ {
			var err error
			dst, err = AppendBinaryEnvelope(dst[:0], TypeFileTransferChunk, chunk)
			if err != nil {
				b.Fatal(err)
			}
		}
	})
	if got := resMarshal.AllocedBytesPerOp(); got > 4096 {
		t.Fatalf("AppendBinaryEnvelope(reused buf, 256 KiB chunk) allocated %d B/op, want <= 4096", got)
	}

	// Verify borrowed decode does not copy the 256 KiB chunk payload.
	resDecode := testing.Benchmark(func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			in, err := DecodeFrameBorrowed(FrameBinary, raw)
			if err != nil {
				b.Fatal(err)
			}
			c, err := PayloadOf[FileTransferChunk](in)
			if err != nil || len(c.Data) != len(chunkData) {
				b.Fatalf("bad chunk: len=%d err=%v", len(c.Data), err)
			}
		}
	})
	if got := resDecode.AllocedBytesPerOp(); got > 4096 {
		t.Fatalf("DecodeFrameBorrowed(256 KiB chunk) allocated %d B/op, want <= 4096", got)
	}

	// Verify TaskResult marshal avoids duplicating large stdout/stderr strings.
	bigOut := strings.Repeat("A", 1<<20)
	taskRes := TaskResult{TaskID: "t-big", AgentID: "a1", Status: "success", Stdout: bigOut, Stderr: bigOut}
	resTask := testing.Benchmark(func(b *testing.B) {
		b.ReportAllocs()
		dst := make([]byte, 0, (2<<20)+1024)
		for i := 0; i < b.N; i++ {
			var err error
			dst, err = AppendBinaryEnvelope(dst[:0], TypeTaskResult, taskRes)
			if err != nil {
				b.Fatal(err)
			}
		}
	})
	if got := resTask.AllocedBytesPerOp(); got > 4096 {
		t.Fatalf("AppendBinaryEnvelope(reused buf, 2 MiB TaskResult) allocated %d B/op, want <= 4096", got)
	}
}

func BenchmarkAppendBinaryEnvelopeChunk256K(b *testing.B) {
	chunk := FileTransferChunk{
		TransferID: "tx-bench",
		Seq:        1,
		Data:       bytes.Repeat([]byte{0x42}, 256<<10),
	}
	dst := make([]byte, 0, 300<<10)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		var err error
		dst, err = AppendBinaryEnvelope(dst[:0], TypeFileTransferChunk, chunk)
		if err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkDecodeFrameBorrowedChunk256K(b *testing.B) {
	raw, err := MarshalBinaryEnvelope(TypeFileTransferChunk, FileTransferChunk{
		TransferID: "tx-bench",
		Seq:        1,
		Data:       bytes.Repeat([]byte{0x42}, 256<<10),
	})
	if err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := DecodeFrameBorrowed(FrameBinary, raw); err != nil {
			b.Fatal(err)
		}
	}
}
