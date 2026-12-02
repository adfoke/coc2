package common

import (
	"crypto/sha256"
	"encoding/hex"
	"io"
	"os"
)

func FileSHA256(path string) (string, error) {
	file, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer file.Close()

	return ReaderSHA256(file)
}

// ReaderSHA256 computes the lowercase hex SHA256 digest of everything readable
// from r. Callers that already hold an open *os.File can hash it directly and
// Seek back to avoid reopening the path (TOCTOU).
func ReaderSHA256(r io.Reader) (string, error) {
	sum := sha256.New()
	if _, err := io.Copy(sum, r); err != nil {
		return "", err
	}
	return hex.EncodeToString(sum.Sum(nil)), nil
}
